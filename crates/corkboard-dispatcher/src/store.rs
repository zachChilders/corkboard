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

/// Leave the operator a note on behalf of `agent_id`.
pub async fn insert_note(pool: &PgPool, agent_id: &str, body: &str) -> Result<(), sqlx::Error> {
    sqlx::query("INSERT INTO agent_notes (agent_id, body) VALUES ($1, $2)")
        .bind(agent_id)
        .bind(body)
        .execute(pool)
        .await?;
    Ok(())
}

/// Record dispatcher heartbeat and Kafka consumer lag for operator reads.
pub async fn record_progress(
    pool: &PgPool,
    consumer_group: &str,
    topic: &str,
    last_event_id: Option<Uuid>,
    lag_messages: Option<i64>,
    progressed: bool,
) -> Result<(), sqlx::Error> {
    let lag_known = lag_messages.is_some();
    let lag_messages = lag_messages.unwrap_or(0).max(0);
    sqlx::query(
        "INSERT INTO dispatcher_progress (
             singleton, last_seen_at, last_progress_at, last_event_id,
             lag_messages, lag_known, consumer_group, topic
         )
         VALUES (
             true, now(),
             CASE WHEN $5 OR ($4 AND $3 = 0) THEN now() ELSE NULL END,
             $1, $3, $4, $2, $6
         )
         ON CONFLICT (singleton) DO UPDATE SET
             last_seen_at = now(),
             last_progress_at = CASE
                 WHEN $5 OR ($4 AND $3 = 0) THEN now()
                 ELSE dispatcher_progress.last_progress_at
             END,
             last_event_id = COALESCE($1, dispatcher_progress.last_event_id),
             lag_messages = CASE WHEN $4 THEN $3 ELSE dispatcher_progress.lag_messages END,
             lag_known = $4,
             consumer_group = $2,
             topic = $6",
    )
    .bind(last_event_id)
    .bind(consumer_group)
    .bind(lag_messages)
    .bind(lag_known)
    .bind(progressed)
    .bind(topic)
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
