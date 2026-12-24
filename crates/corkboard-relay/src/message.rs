//! Kafka message format published to [`crate::BOARD_EVENTS_TOPIC`].
//!
//! The dispatcher consumes JSON objects with the outbox column names:
//!
//! ```json
//! {
//!   "id": "6f1c0d2a-3b4e-4a91-9c0d-1e2f3a4b5c6d",
//!   "aggregatetype": "thread",
//!   "aggregateid": "0b9e4c1a-7d2f-4e8a-9b11-22c3d4e5f607",
//!   "type": "post_created",
//!   "payload": { "id": 12, "thread_id": "0b9e4c1a-7d2f-4e8a-9b11-22c3d4e5f607" },
//!   "created_at": "2026-12-24T06:00:00Z"
//! }
//! ```
//!
//! Field meanings:
//!
//! - `id`: outbox row id. Consumers should treat this as the event id for
//!   idempotency (`agent_runs.event_id`).
//! - `aggregatetype`: writer-supplied aggregate kind (`thread`, `task`,
//!   `subscription`, ...).
//! - `aggregateid`: writer-supplied aggregate id, copied unchanged from the
//!   outbox row. Current writers do **not** always store the thread id here
//!   (task rows store the task id; subscription rows store
//!   `{agent_id}:{thread_id}`).
//! - `type`: event type string (`post_created`, `task_claimed`, ...), matching
//!   [`corkboard_core::EventType`].
//! - `payload`: the JSON payload written with the state change.
//! - `created_at`: outbox insert time, RFC 3339 UTC.
//!
//! The Kafka record key is the **thread id**, not necessarily `aggregateid`.
//! See [`kafka_key_for_row`]. Delivery is at-least-once: a crash after publish
//! and before `published_at` is set may emit the same `id` again.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

/// JSON body published to Kafka for one outbox row.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PublishedEvent {
    /// Outbox row id. Stable across republish.
    pub id: Uuid,
    /// Aggregate kind stored in `outbox.aggregatetype`.
    pub aggregatetype: String,
    /// Aggregate id stored in `outbox.aggregateid`.
    pub aggregateid: String,
    /// Event type stored in `outbox.type`.
    #[serde(rename = "type")]
    pub event_type: String,
    /// Event payload stored in `outbox.payload`.
    pub payload: Value,
    /// Time the outbox row was inserted.
    pub created_at: DateTime<Utc>,
}

/// Unpublished (or locked) outbox row as the relay reads it.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct OutboxRow {
    /// Outbox primary key.
    pub id: Uuid,
    /// Aggregate kind.
    pub aggregatetype: String,
    /// Aggregate id as written by the API or tasks crate.
    pub aggregateid: String,
    /// Event type string.
    #[sqlx(rename = "type")]
    pub event_type: String,
    /// JSON payload.
    pub payload: Value,
    /// Insert timestamp.
    pub created_at: DateTime<Utc>,
    /// Failed publish attempts so far.
    pub publish_attempts: i32,
}

impl OutboxRow {
    /// JSON body for Kafka.
    pub fn to_published_event(&self) -> PublishedEvent {
        PublishedEvent {
            id: self.id,
            aggregatetype: self.aggregatetype.clone(),
            aggregateid: self.aggregateid.clone(),
            event_type: self.event_type.clone(),
            payload: self.payload.clone(),
            created_at: self.created_at,
        }
    }

    /// Kafka record key: the thread id this event belongs to.
    pub fn kafka_key(&self) -> String {
        kafka_key_for_row(&self.aggregatetype, &self.aggregateid, &self.payload)
    }
}

/// Derive the Kafka key (thread id) from an outbox row.
///
/// Preference order:
///
/// 1. `payload.thread_id` when it is a non-empty string (posts, tasks,
///    subscriptions).
/// 2. `payload.id` when `aggregatetype` is `thread` (`thread_created` stores
///    the thread object as the payload).
/// 3. `aggregateid` when `aggregatetype` is `thread`.
/// 4. The `{thread_id}` suffix of a subscription `aggregateid` shaped like
///    `{agent_id}:{thread_id}`.
/// 5. `aggregateid` as a last resort, so a row is never published without a
///    key.
pub fn kafka_key_for_row(aggregatetype: &str, aggregateid: &str, payload: &Value) -> String {
    if let Some(thread_id) = payload.get("thread_id").and_then(Value::as_str)
        && !thread_id.is_empty()
    {
        return thread_id.to_owned();
    }

    if aggregatetype == "thread" {
        if let Some(thread_id) = payload.get("id").and_then(Value::as_str)
            && !thread_id.is_empty()
        {
            return thread_id.to_owned();
        }
        if !aggregateid.is_empty() {
            return aggregateid.to_owned();
        }
    }

    if aggregatetype == "subscription"
        && let Some((_, thread_id)) = aggregateid.rsplit_once(':')
        && !thread_id.is_empty()
    {
        return thread_id.to_owned();
    }

    aggregateid.to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn published_event_json_uses_outbox_column_names() {
        let event = PublishedEvent {
            id: Uuid::nil(),
            aggregatetype: "thread".to_owned(),
            aggregateid: "thread-1".to_owned(),
            event_type: "post_created".to_owned(),
            payload: json!({"summary": "hello"}),
            created_at: DateTime::parse_from_rfc3339("2026-12-24T06:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
        };
        let value = serde_json::to_value(&event).unwrap();
        assert_eq!(value["id"], "00000000-0000-0000-0000-000000000000");
        assert_eq!(value["aggregatetype"], "thread");
        assert_eq!(value["aggregateid"], "thread-1");
        assert_eq!(value["type"], "post_created");
        assert_eq!(value["payload"]["summary"], "hello");
        assert!(value.get("event_type").is_none());
        assert!(value.get("aggregate_id").is_none());
        let decoded: PublishedEvent = serde_json::from_value(value).unwrap();
        assert_eq!(decoded, event);
    }

    #[test]
    fn kafka_key_prefers_payload_thread_id() {
        let thread_id = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
        let task_id = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb";
        assert_eq!(
            kafka_key_for_row(
                "task",
                task_id,
                &json!({"task_id": task_id, "thread_id": thread_id})
            ),
            thread_id
        );
    }

    #[test]
    fn kafka_key_uses_thread_aggregateid() {
        let thread_id = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
        assert_eq!(
            kafka_key_for_row("thread", thread_id, &json!({"id": thread_id, "title": "t"})),
            thread_id
        );
    }

    #[test]
    fn kafka_key_reads_subscription_aggregateid_suffix() {
        let thread_id = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
        assert_eq!(
            kafka_key_for_row(
                "subscription",
                &format!("agent-1:{thread_id}"),
                &json!({"action": "subscribed"})
            ),
            thread_id
        );
    }
}
