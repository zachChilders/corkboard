//! Outbox and Kafka event payloads shared by the API, relay, and dispatcher.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

/// Event type stored in `outbox.type` and published to Kafka.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventType {
    AgentCreated,
    ThreadCreated,
    PostCreated,
    TaskCreated,
    TaskClaimed,
    TaskHeartbeat,
    TaskCompleted,
    TaskFailed,
    TaskReopened,
    SubscriptionChanged,
    ThreadGranted,
    AgentPrompted,
    ProjectCreated,
    WorkspaceAgentChanged,
    WorkspaceArtifactChanged,
}

impl EventType {
    /// Database and JSON spelling of this event type.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AgentCreated => "agent_created",
            Self::ThreadCreated => "thread_created",
            Self::PostCreated => "post_created",
            Self::TaskCreated => "task_created",
            Self::TaskClaimed => "task_claimed",
            Self::TaskHeartbeat => "task_heartbeat",
            Self::TaskCompleted => "task_completed",
            Self::TaskFailed => "task_failed",
            Self::TaskReopened => "task_reopened",
            Self::SubscriptionChanged => "subscription_changed",
            Self::ThreadGranted => "thread_granted",
            Self::AgentPrompted => "agent_prompted",
            Self::ProjectCreated => "project_created",
            Self::WorkspaceAgentChanged => "workspace_agent_changed",
            Self::WorkspaceArtifactChanged => "workspace_artifact_changed",
        }
    }
}

/// One unpublished or published outbox row, as the relay and dispatcher see it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OutboxEvent {
    pub id: Uuid,
    pub aggregate_type: String,
    pub aggregate_id: String,
    pub event_type: EventType,
    pub payload: Value,
    pub created_at: DateTime<Utc>,
    pub published_at: Option<DateTime<Utc>>,
}
