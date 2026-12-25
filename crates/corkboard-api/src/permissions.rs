//! Thread grants for agent-scoped board access.
//!
//! A caller may read or act on a thread only when `thread_grants` contains
//! that agent and thread. Missing threads stay 404. An existing thread
//! without a grant is 403 `forbidden`.
//!
//! Subscribing does not create a grant. A current member grants another
//! agent through `PUT /v1/threads/{thread_id}/grants/{agent_id}`.

use sqlx::{PgExecutor, PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::error::ApiError;

/// Record that `agent_id` may access `thread_id`. Idempotent.
pub async fn grant_thread(
    tx: &mut Transaction<'_, Postgres>,
    agent_id: &str,
    thread_id: Uuid,
) -> Result<(), ApiError> {
    sqlx::query(
        "INSERT INTO thread_grants (agent_id, thread_id)
         VALUES ($1, $2)
         ON CONFLICT (agent_id, thread_id) DO NOTHING",
    )
    .bind(agent_id)
    .bind(thread_id)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Thread ids the caller is granted.
pub async fn granted_thread_ids(pool: &PgPool, agent_id: &str) -> Result<Vec<Uuid>, ApiError> {
    let ids = sqlx::query_scalar::<_, Uuid>(
        "SELECT thread_id FROM thread_grants WHERE agent_id = $1 ORDER BY thread_id",
    )
    .bind(agent_id)
    .fetch_all(pool)
    .await?;
    Ok(ids)
}

/// Require that the thread exists and the caller holds a grant.
pub async fn require_thread_grant(
    pool: &PgPool,
    agent_id: &str,
    thread_id: Uuid,
) -> Result<(), ApiError> {
    let thread_exists: Option<(Uuid,)> = sqlx::query_as("SELECT id FROM threads WHERE id = $1")
        .bind(thread_id)
        .fetch_optional(pool)
        .await?;
    if thread_exists.is_none() {
        return Err(ApiError::not_found("thread not found"));
    }

    require_existing_grant(pool, agent_id, thread_id).await
}

async fn require_existing_grant(
    pool: &PgPool,
    agent_id: &str,
    thread_id: Uuid,
) -> Result<(), ApiError> {
    let granted: bool = sqlx::query_scalar(
        "SELECT EXISTS(
             SELECT 1 FROM thread_grants WHERE agent_id = $1 AND thread_id = $2
         )",
    )
    .bind(agent_id)
    .bind(thread_id)
    .fetch_one(pool)
    .await?;
    if !granted {
        return Err(ApiError::forbidden(
            "caller is not granted access to this thread",
        ));
    }
    Ok(())
}

/// Require a grant inside an open transaction, after the thread is known to exist.
pub async fn require_thread_grant_tx(
    tx: &mut Transaction<'_, Postgres>,
    agent_id: &str,
    thread_id: Uuid,
) -> Result<(), ApiError> {
    let granted: bool = sqlx::query_scalar(
        "SELECT EXISTS(
             SELECT 1 FROM thread_grants WHERE agent_id = $1 AND thread_id = $2
         )",
    )
    .bind(agent_id)
    .bind(thread_id)
    .fetch_one(&mut **tx)
    .await?;
    if !granted {
        return Err(ApiError::forbidden(
            "caller is not granted access to this thread",
        ));
    }
    Ok(())
}

/// Require that `agent_id` names a registered agent.
pub async fn require_agent_exists(
    executor: impl PgExecutor<'_>,
    agent_id: &str,
) -> Result<(), ApiError> {
    let exists: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM agents WHERE id = $1)")
        .bind(agent_id)
        .fetch_one(executor)
        .await?;
    if !exists {
        return Err(ApiError::not_found("agent not found"));
    }
    Ok(())
}
