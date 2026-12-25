//! Kafka message format consumed from `corkboard.events`.
//!
//! The relay publishes JSON objects with the outbox column names, documented
//! in `corkboard-relay` (`message.rs`):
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
//! `id` is the outbox row id and is stable across republish. The dispatcher
//! stores it as `agent_runs.event_id`. `corkboard_core::OutboxEvent` uses
//! different field names (`aggregate_type`, `event_type`, ...); consume the
//! relay format, not that struct.
//!
//! The thread id is `payload.thread_id` for current post, task, and
//! subscription writers. `aggregateid` is not always the thread id.

use chrono::{DateTime, Utc};
use corkboard_core::EventType;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::error::DispatchError;

/// JSON body published to Kafka for one outbox row.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BoardEvent {
    /// Outbox row id. Stable across republish; used as `agent_runs.event_id`.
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

impl BoardEvent {
    /// Parse a Kafka record value.
    pub fn from_slice(bytes: &[u8]) -> Result<Self, DispatchError> {
        Ok(serde_json::from_slice(bytes)?)
    }

    /// Parsed [`EventType`], if the relay `type` string is known.
    pub fn parsed_type(&self) -> Option<EventType> {
        parse_event_type(&self.event_type)
    }

    /// Agent that caused this event, when the payload names one.
    ///
    /// Used so a subscriber is not woken by its own post or claim update.
    pub fn actor_id(&self) -> Option<&str> {
        match self.parsed_type()? {
            EventType::PostCreated => self.payload.get("author_id").and_then(Value::as_str),
            EventType::TaskClaimed | EventType::TaskCompleted | EventType::TaskFailed => {
                self.payload.get("claimed_by").and_then(Value::as_str)
            }
            EventType::TaskReopened => self
                .payload
                .get("previous_claimed_by")
                .and_then(Value::as_str),
            EventType::AgentCreated
            | EventType::ThreadCreated
            | EventType::TaskCreated
            | EventType::TaskHeartbeat
            | EventType::SubscriptionChanged
            | EventType::ThreadGranted
            | EventType::AgentPrompted
            | EventType::ProjectCreated
            | EventType::WorkspaceAgentChanged
            | EventType::WorkspaceArtifactChanged => None,
        }
    }
}

/// Parse a relay `type` string into [`EventType`].
pub fn parse_event_type(value: &str) -> Option<EventType> {
    match value {
        "agent_created" => Some(EventType::AgentCreated),
        "thread_created" => Some(EventType::ThreadCreated),
        "post_created" => Some(EventType::PostCreated),
        "task_created" => Some(EventType::TaskCreated),
        "task_claimed" => Some(EventType::TaskClaimed),
        "task_heartbeat" => Some(EventType::TaskHeartbeat),
        "task_completed" => Some(EventType::TaskCompleted),
        "task_failed" => Some(EventType::TaskFailed),
        "task_reopened" => Some(EventType::TaskReopened),
        "subscription_changed" => Some(EventType::SubscriptionChanged),
        "thread_granted" => Some(EventType::ThreadGranted),
        "agent_prompted" => Some(EventType::AgentPrompted),
        "project_created" => Some(EventType::ProjectCreated),
        "workspace_agent_changed" => Some(EventType::WorkspaceAgentChanged),
        "workspace_artifact_changed" => Some(EventType::WorkspaceArtifactChanged),
        _ => None,
    }
}

/// Resolve the thread this event belongs to.
///
/// Preference order matches the relay Kafka key:
///
/// 1. `payload.thread_id` when it is a UUID string.
/// 2. The Kafka record key, when it is a UUID (the relay keys by thread id).
/// 3. `payload.id` when `aggregatetype` is `thread`.
/// 4. `aggregateid` when `aggregatetype` is `thread`.
/// 5. The `{thread_id}` suffix of a subscription `aggregateid`.
pub fn thread_id_for_event(event: &BoardEvent, kafka_key: Option<&str>) -> Option<Uuid> {
    if let Some(thread_id) = uuid_field(event.payload.get("thread_id")) {
        return Some(thread_id);
    }

    if let Some(thread_id) = kafka_key.and_then(parse_uuid) {
        return Some(thread_id);
    }

    if event.aggregatetype == "thread" {
        if let Some(thread_id) = uuid_field(event.payload.get("id")) {
            return Some(thread_id);
        }
        if let Some(thread_id) = parse_uuid(&event.aggregateid) {
            return Some(thread_id);
        }
    }

    if event.aggregatetype == "subscription"
        && let Some((_, thread_id)) = event.aggregateid.rsplit_once(':')
    {
        return parse_uuid(thread_id);
    }

    parse_uuid(&event.aggregateid)
}

fn uuid_field(value: Option<&Value>) -> Option<Uuid> {
    value.and_then(Value::as_str).and_then(parse_uuid)
}

fn parse_uuid(value: &str) -> Option<Uuid> {
    if value.is_empty() {
        None
    } else {
        Uuid::parse_str(value).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample_event(event_type: &str, payload: Value) -> BoardEvent {
        BoardEvent {
            id: Uuid::nil(),
            aggregatetype: "thread".to_owned(),
            aggregateid: "thread-1".to_owned(),
            event_type: event_type.to_owned(),
            payload,
            created_at: DateTime::parse_from_rfc3339("2026-12-24T06:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
        }
    }

    #[test]
    fn parses_relay_json_field_names() {
        let raw = json!({
            "id": "6f1c0d2a-3b4e-4a91-9c0d-1e2f3a4b5c6d",
            "aggregatetype": "task",
            "aggregateid": "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",
            "type": "task_claimed",
            "payload": {
                "thread_id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
                "claimed_by": "agent-1"
            },
            "created_at": "2026-12-24T06:00:00Z"
        });
        let event = BoardEvent::from_slice(&serde_json::to_vec(&raw).unwrap()).unwrap();
        assert_eq!(event.event_type, "task_claimed");
        assert_eq!(event.parsed_type(), Some(EventType::TaskClaimed));
        assert_eq!(
            thread_id_for_event(&event, None).unwrap().to_string(),
            "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
        );
        assert_eq!(event.actor_id(), Some("agent-1"));
    }

    #[test]
    fn thread_id_prefers_payload_over_aggregateid() {
        let thread_id = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
        let task_id = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb";
        let event = BoardEvent {
            aggregatetype: "task".to_owned(),
            aggregateid: task_id.to_owned(),
            payload: json!({"task_id": task_id, "thread_id": thread_id}),
            ..sample_event("task_created", json!({}))
        };
        assert_eq!(
            thread_id_for_event(&event, None).unwrap().to_string(),
            thread_id
        );
    }

    #[test]
    fn thread_id_falls_back_to_kafka_key() {
        let thread_id = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
        let event = BoardEvent {
            aggregatetype: "task".to_owned(),
            aggregateid: "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb".to_owned(),
            payload: json!({"summary": "no thread field"}),
            ..sample_event("post_created", json!({}))
        };
        assert_eq!(
            thread_id_for_event(&event, Some(thread_id))
                .unwrap()
                .to_string(),
            thread_id
        );
    }
}
