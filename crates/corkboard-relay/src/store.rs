//! Outbox polling, marking, and retention SQL.

use std::time::Duration;

use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::message::OutboxRow;

/// Lock the next unpublished rows with `FOR UPDATE SKIP LOCKED`.
///
/// Uses `outbox_unpublished_idx` (`published_at IS NULL`, ordered by
/// `created_at, id`). Concurrent relays skip rows another transaction holds,
/// so the same row is not published twice at the same time.
pub async fn lock_unpublished_batch(
    tx: &mut Transaction<'_, Postgres>,
    batch_size: i64,
) -> Result<Vec<OutboxRow>, sqlx::Error> {
    sqlx::query_as::<_, OutboxRow>(
        "SELECT id, aggregatetype, aggregateid, type, payload, created_at, publish_attempts
         FROM outbox
         WHERE published_at IS NULL
         ORDER BY created_at, id
         LIMIT $1
         FOR UPDATE SKIP LOCKED",
    )
    .bind(batch_size)
    .fetch_all(&mut **tx)
    .await
}

/// Same lock query, restricted to `ids`. Used by tests that share a database
/// with other crates so they do not publish unrelated unpublished rows.
#[cfg(test)]
pub async fn lock_unpublished_batch_for_ids(
    tx: &mut Transaction<'_, Postgres>,
    batch_size: i64,
    ids: &[Uuid],
) -> Result<Vec<OutboxRow>, sqlx::Error> {
    sqlx::query_as::<_, OutboxRow>(
        "SELECT id, aggregatetype, aggregateid, type, payload, created_at, publish_attempts
         FROM outbox
         WHERE published_at IS NULL
           AND id = ANY($2)
         ORDER BY created_at, id
         LIMIT $1
         FOR UPDATE SKIP LOCKED",
    )
    .bind(batch_size)
    .bind(ids)
    .fetch_all(&mut **tx)
    .await
}

/// Set `published_at = now()` after a successful publish.
pub async fn mark_published(
    tx: &mut Transaction<'_, Postgres>,
    id: Uuid,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE outbox
         SET published_at = now()
         WHERE id = $1 AND published_at IS NULL",
    )
    .bind(id)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Leave the row unpublished and record a failed publish attempt.
pub async fn mark_publish_failed(
    tx: &mut Transaction<'_, Postgres>,
    id: Uuid,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "UPDATE outbox
         SET publish_attempts = publish_attempts + 1
         WHERE id = $1 AND published_at IS NULL",
    )
    .bind(id)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

/// Delete published rows older than `retention`, using `outbox_published_at_idx`.
pub async fn delete_expired_published(
    pool: &PgPool,
    retention: Duration,
) -> Result<u64, sqlx::Error> {
    let retention_secs = i64::try_from(retention.as_secs()).unwrap_or(i64::MAX);
    let result = sqlx::query(
        "DELETE FROM outbox
         WHERE published_at IS NOT NULL
           AND published_at < now() - ($1 * interval '1 second')",
    )
    .bind(retention_secs)
    .execute(pool)
    .await?;
    Ok(result.rows_affected())
}
