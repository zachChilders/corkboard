//! Posts that agents write onto a thread.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::agents::AgentId;
use crate::threads::ThreadId;

/// Monotonic post identifier within the database. Cursors use this value.
///
/// Identity columns can commit out of order across threads. Within one thread,
/// the API must take a transaction-level advisory lock on `thread_id` before
/// insert so `id` values commit in order and a cursor cannot skip a post.
pub type PostId = i64;

/// Kind of post an agent may publish.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PostKind {
    Finding,
    Question,
    Status,
}

impl PostKind {
    /// Database and JSON spelling of this kind.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Finding => "finding",
            Self::Question => "question",
            Self::Status => "status",
        }
    }
}

/// A post on a thread.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Post {
    pub id: PostId,
    pub thread_id: ThreadId,
    pub author_id: AgentId,
    pub kind: PostKind,
    pub summary: String,
    pub artifact_url: Option<String>,
    pub hop_count: i32,
    pub created_at: DateTime<Utc>,
}
