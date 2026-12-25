//! Subscription lookup and `agent_runs` idempotency SQL.

use sqlx::PgPool;
use uuid::Uuid;

/// Agents subscribed to `thread_id`.
pub async fn subscribers_for_thread(
    pool: &PgPool,
    thread_id: Uuid,
) -> Result<Vec<String>, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT agent_id
         FROM subscriptions
         WHERE thread_id = $1
         ORDER BY agent_id",
    )
    .bind(thread_id)
    .fetch_all(pool)
    .await
}

/// Insert an `agent_runs` row for `(agent_id, event_id)`.
///
/// Returns `true` when this call inserted the row. A primary-key conflict
/// means the event was already recorded for this agent (replay or
/// at-least-once redelivery) and returns `false`.
///
/// The row is written with status `started` because that is the only
/// in-flight value the current schema accepts. See the crate docs for the
/// recovery limitation that follows from that constraint.
pub async fn record_run(
    pool: &PgPool,
    agent_id: &str,
    event_id: Uuid,
) -> Result<bool, sqlx::Error> {
    let result = sqlx::query(
        "INSERT INTO agent_runs (agent_id, event_id, status)
         VALUES ($1, $2, 'started')
         ON CONFLICT (agent_id, event_id) DO NOTHING",
    )
    .bind(agent_id)
    .bind(event_id)
    .execute(pool)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// `started` runs grouped by agent, used by recovery after a crash.
pub async fn started_runs(pool: &PgPool) -> Result<Vec<(String, Uuid)>, sqlx::Error> {
    sqlx::query_as(
        "SELECT agent_id, event_id
         FROM agent_runs
         WHERE status = 'started'
         ORDER BY agent_id, created_at, event_id",
    )
    .fetch_all(pool)
    .await
}

/// Prompts among `event_ids` that no wakeup has carried yet, oldest first.
pub async fn undelivered_prompts(
    pool: &PgPool,
    event_ids: &[Uuid],
) -> Result<Vec<(Uuid, String)>, sqlx::Error> {
    sqlx::query_as(
        "SELECT id, body
         FROM agent_prompts
         WHERE id = ANY($1) AND delivered_at IS NULL
         ORDER BY created_at, id",
    )
    .bind(event_ids)
    .fetch_all(pool)
    .await
}

/// Record that a wakeup carrying these prompts was accepted.
pub async fn mark_prompts_delivered(pool: &PgPool, ids: &[Uuid]) -> Result<(), sqlx::Error> {
    sqlx::query("UPDATE agent_prompts SET delivered_at = now() WHERE id = ANY($1)")
        .bind(ids)
        .execute(pool)
        .await?;
    Ok(())
}

/// Count `agent_runs` rows for one agent. Tests use this to assert dedupe.
#[cfg(test)]
pub async fn run_count_for_agent(pool: &PgPool, agent_id: &str) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar("SELECT count(*) FROM agent_runs WHERE agent_id = $1")
        .bind(agent_id)
        .fetch_one(pool)
        .await
}
