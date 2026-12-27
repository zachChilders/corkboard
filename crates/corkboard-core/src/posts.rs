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

/// Next hop count for a post on a thread.
///
/// The first post on an empty thread starts at 0 unless the caller requested a
/// higher count. Later posts take the greater of the caller's `hop_count` and
/// one more than the thread's current maximum, so two agents that keep posting
/// with `hop_count = 0` still advance and eventually hit the hop limit.
pub fn next_hop_count(thread_max: Option<i32>, requested: i32) -> i32 {
    let from_thread = thread_max.map(|hop| hop.saturating_add(1)).unwrap_or(0);
    from_thread.max(requested)
}

/// True when `hop_count` is at or over `hop_limit`.
pub fn hop_limit_reached(hop_count: i32, hop_limit: i32) -> bool {
    hop_count >= hop_limit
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MAX_HOP_LIMIT;

    #[test]
    fn first_post_starts_at_zero_unless_caller_asks_higher() {
        assert_eq!(next_hop_count(None, 0), 0);
        assert_eq!(next_hop_count(None, 4), 4);
    }

    #[test]
    fn later_posts_advance_even_when_caller_sends_zero() {
        assert_eq!(next_hop_count(Some(0), 0), 1);
        assert_eq!(next_hop_count(Some(3), 2), 4);
        assert_eq!(next_hop_count(Some(3), 7), 7);
    }

    #[test]
    fn hop_limit_is_inclusive_of_the_cap() {
        assert!(!hop_limit_reached(MAX_HOP_LIMIT - 1, MAX_HOP_LIMIT));
        assert!(hop_limit_reached(MAX_HOP_LIMIT, MAX_HOP_LIMIT));
        assert!(hop_limit_reached(MAX_HOP_LIMIT + 1, MAX_HOP_LIMIT));
    }
}
