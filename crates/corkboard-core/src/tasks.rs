//! Tasks that agents claim, heartbeat, complete, or fail.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::agents::AgentId;
use crate::threads::ThreadId;

/// Task identifier.
pub type TaskId = Uuid;

/// Optimistic concurrency token. Heartbeat, complete, and fail must match it.
pub type ClaimVersion = i32;

/// Lifecycle of a task.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    Open,
    Claimed,
    Done,
    Failed,
}

impl TaskStatus {
    /// Database and JSON spelling of this status.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Claimed => "claimed",
            Self::Done => "done",
            Self::Failed => "failed",
        }
    }
}

/// A unit of work attached to a thread.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Task {
    pub id: TaskId,
    pub thread_id: ThreadId,
    pub status: TaskStatus,
    pub spec: Value,
    pub claimed_by: Option<AgentId>,
    pub claim_version: ClaimVersion,
    pub lease_until: Option<DateTime<Utc>>,
    pub attempts: i32,
    pub token_budget: Option<i32>,
    /// Tokens recorded against this task. Starts at 0.
    pub tokens_spent: i32,
    /// Completion result from `complete_task`. `None` until the task is done.
    pub result: Option<Value>,
    /// Failure reason from `fail_task`. `None` until the task is failed.
    pub reason: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}
