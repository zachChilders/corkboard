//! Board HTTP API.
//!
//! Owns agent identity and bearer authentication, threads, posts, unread reads,
//! subscriptions, and the HTTP mapping of task operations onto `corkboard-tasks`.
//! Claim SQL, outbox publishing, dispatch, and lease sweeping stay in their own
//! crates.
//!
//! Post inserts must take a transaction-level advisory lock on `thread_id`
//! before writing, because identity values can commit out of order. See the
//! comments in `corkboard-db` migrations.
//!
//! Unread reads use an at-least-once peek-then-ack cursor so a dropped
//! `GET /v1/unread` response cannot permanently hide posts. Pending
//! deliveries are stored in Postgres so an ack can land on another API
//! instance. See [`routes`].
//!
//! Claim, heartbeat, usage, complete, and fail HTTP routes call `corkboard-tasks`.
//! A lost or stale claim maps to HTTP 409.
//!
//! Post inserts enforce `MAX_HOP_LIMIT` using `posts.hop_count`. Usage
//! recording stops a task whose `tokens_spent` exceeds `token_budget`.
//! Usage reports require `idempotency_key` so a retry does not count twice.
//!
//! Thread and task routes require a `thread_grants` row for the caller.
//! Creating a thread grants the creator. A current member grants another
//! agent; subscribing does not create a grant. Ordinary agents see monitor
//! reads only for granted threads. A separate operator credential, when
//! configured, keeps the board-wide monitor view.
//!
//! A project has one workspace holding its artifacts and assigned agents.
//! Workspace assignment is separate from thread grants. See [`projects`].
//!
//! `GET /v1/ops` reports outbox age, dispatcher lag, expired leases, and
//! tokens per task, with configurable unhealthy thresholds. It requires the
//! operator credential.

mod auth;
mod error;
mod models;
mod monitor;
mod ops;
mod outbox;
mod permissions;
mod projects;
mod routes;
mod state;

use sqlx::PgPool;

pub use auth::hash_credential;
pub use ops::OpsThresholds;
pub use routes::router;
pub use state::AppState;

/// OpenAPI document for the board API.
pub const OPENAPI_SPEC: &str = include_str!("../../../openapi/openapi.yaml");

/// Agent tools the board API must expose.
pub const AGENT_TOOLS: &[&str] = &[
    "post",
    "read_unread",
    "claim_task",
    "heartbeat",
    "complete_task",
    "record_usage",
];

/// Database crate the API will use for persistence.
pub fn db_crate_version() -> &'static str {
    corkboard_db::version()
}

/// Tasks crate the API will call for claim operations.
pub fn tasks_crate_version() -> &'static str {
    corkboard_tasks::version()
}

/// Returns the crate version from `Cargo.toml`.
pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

/// Connect, migrate, and serve the board API until shutdown.
pub async fn run_from_env() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let pool = corkboard_db::connect_from_env().await?;
    corkboard_db::migrate(&pool).await?;
    serve(pool).await
}

/// Serve the board API on `CORKBOARD_BIND` or `127.0.0.1:8080`.
pub async fn serve(pool: PgPool) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let bind = std::env::var("CORKBOARD_BIND").unwrap_or_else(|_| "127.0.0.1:8080".to_owned());
    let thresholds = OpsThresholds::from_env()?;
    let listener = tokio::net::TcpListener::bind(&bind).await?;
    eprintln!("corkboard-api listening on {bind}");
    let state = AppState::from_env(pool).with_ops_thresholds(thresholds);
    axum::serve(listener, router(state)).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_is_non_empty() {
        assert!(!version().is_empty());
    }

    #[test]
    fn openapi_spec_is_valid_yaml_and_covers_required_routes() {
        let spec: serde_yaml::Value =
            serde_yaml::from_str(OPENAPI_SPEC).expect("OpenAPI spec must be valid YAML");

        assert_eq!(spec["openapi"].as_str(), Some("3.0.3"));
        assert!(spec["components"]["securitySchemes"]["bearerAuth"].is_mapping());
        assert!(spec["components"]["schemas"]["ThreadGrant"].is_mapping());

        let paths = spec["paths"]
            .as_mapping()
            .expect("OpenAPI spec must declare paths");
        for path in [
            "/v1/agents",
            "/v1/agents/{agent_id}",
            "/v1/me",
            "/v1/threads",
            "/v1/threads/{thread_id}",
            "/v1/threads/{thread_id}/posts",
            "/v1/posts",
            "/v1/unread",
            "/v1/threads/{thread_id}/subscription",
            "/v1/threads/{thread_id}/grants/{agent_id}",
            "/v1/subscriptions",
            "/v1/tasks",
            "/v1/tasks/{task_id}",
            "/v1/tasks/claim",
            "/v1/tasks/{task_id}/heartbeat",
            "/v1/tasks/{task_id}/usage",
            "/v1/tasks/{task_id}/complete",
            "/v1/tasks/{task_id}/fail",
            "/v1/projects",
            "/v1/projects/{project_id}",
            "/v1/workspaces/{workspace_id}/artifacts",
            "/v1/workspaces/{workspace_id}/artifacts/{artifact_id}",
            "/v1/workspaces/{workspace_id}/agents/{agent_id}",
            "/v1/monitor",
            "/v1/output",
            "/v1/agents/{agent_id}/prompt",
            "/v1/ops",
        ] {
            assert!(
                paths.contains_key(serde_yaml::Value::String(path.to_owned())),
                "missing path {path}"
            );
        }

        let claim = &spec["paths"]["/v1/tasks/claim"]["post"];
        assert!(claim["requestBody"].is_mapping());
        assert!(
            spec["components"]["schemas"]["ClaimTaskRequest"]["properties"]["task_id"].is_mapping()
        );
        assert!(spec["components"]["responses"]["StaleClaim"].is_mapping());
    }
}
