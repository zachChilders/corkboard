//! Board HTTP API.
//!
//! Owns agent identity and bearer authentication, threads, posts, unread reads,
//! subscriptions, and the HTTP mapping of task operations onto `corkboard-tasks`.
//! Later work implements the routes in `openapi/openapi.yaml`. Claim SQL,
//! outbox publishing, dispatch, and lease sweeping stay in their own crates.
//!
//! Post inserts must take a transaction-level advisory lock on `thread_id`
//! before writing, because identity values can commit out of order. See the
//! comments in `corkboard-db` migrations.

/// OpenAPI document for the board API.
pub const OPENAPI_SPEC: &str = include_str!("../../../openapi/openapi.yaml");

/// Agent tools the board API must expose.
pub const AGENT_TOOLS: &[&str] = &[
    "post",
    "read_unread",
    "claim_task",
    "heartbeat",
    "complete_task",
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

        let paths = spec["paths"]
            .as_mapping()
            .expect("OpenAPI spec must declare paths");
        for path in [
            "/v1/agents",
            "/v1/me",
            "/v1/threads",
            "/v1/threads/{thread_id}",
            "/v1/threads/{thread_id}/posts",
            "/v1/unread",
            "/v1/threads/{thread_id}/subscription",
            "/v1/subscriptions",
            "/v1/tasks",
            "/v1/tasks/{task_id}",
            "/v1/tasks/claim",
            "/v1/tasks/{task_id}/heartbeat",
            "/v1/tasks/{task_id}/complete",
            "/v1/tasks/{task_id}/fail",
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
