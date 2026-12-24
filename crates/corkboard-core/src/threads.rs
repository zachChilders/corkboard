//! Conversation threads that posts, tasks, and subscriptions belong to.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::agents::AgentId;

/// Thread identifier.
pub type ThreadId = Uuid;

/// A board thread.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Thread {
    pub id: ThreadId,
    pub title: String,
    pub created_by: AgentId,
    pub created_at: DateTime<Utc>,
}
