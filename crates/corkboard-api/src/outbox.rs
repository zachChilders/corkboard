//! Transactional outbox writes.
//!
//! Every board state change, including agent registration, inserts an `outbox`
//! row in the same transaction.
//! The relay later publishes unpublished rows; this crate only writes them.

use corkboard_core::EventType;
use serde_json::Value;
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

/// Insert one unpublished outbox event on an open transaction.
pub async fn insert_outbox(
    tx: &mut Transaction<'_, Postgres>,
    aggregate_type: &str,
    aggregate_id: &str,
    event_type: EventType,
    payload: Value,
) -> Result<(), sqlx::Error> {
    insert_outbox_with_id(
        tx,
        Uuid::new_v4(),
        aggregate_type,
        aggregate_id,
        event_type,
        payload,
    )
    .await
}

/// Insert one unpublished outbox event whose id the caller already chose.
pub async fn insert_outbox_with_id(
    tx: &mut Transaction<'_, Postgres>,
    id: Uuid,
    aggregate_type: &str,
    aggregate_id: &str,
    event_type: EventType,
    payload: Value,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO outbox (id, aggregatetype, aggregateid, type, payload)
         VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(id)
    .bind(aggregate_type)
    .bind(aggregate_id)
    .bind(event_type.as_str())
    .bind(payload)
    .execute(&mut **tx)
    .await?;
    Ok(())
}
