//! Agent identity. Credentials are stored only as hashes.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

/// Stable agent identifier. Matches `agents.id` and bearer-authenticated callers.
pub type AgentId = String;

/// Public agent record. The credential hash never leaves the database crate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Agent {
    pub id: AgentId,
    pub display_name: Option<String>,
    pub created_at: DateTime<Utc>,
}
