//! Task claims, heartbeats, completion, and failure.
//!
//! Owns `claim_task`, `heartbeat`, `complete_task`, and `fail_task`. The board
//! API calls into this crate rather than issuing claim SQL itself.
//!
//! `claim_task` can target a specific task id or pick the next open task,
//! optionally filtered by thread. Both paths use `SELECT ... FOR UPDATE SKIP
//! LOCKED`. Heartbeat, complete, and fail must match `id`, `status = 'claimed'`,
//! `claimed_by`, and `claim_version`. A mismatch is a stale or lost claim and
//! maps to HTTP 409.
//!
//! The sweeper crate reopens expired leases; this crate owns the claim-version
//! checks those updates must preserve.

use corkboard_core::{ClaimVersion, DEFAULT_LEASE_SECS, MAX_CLAIM_ATTEMPTS, TaskId, ThreadId};

/// How `claim_task` selects work.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaimTarget {
    /// Claim one specific open task.
    Task(TaskId),
    /// Claim the next open task, optionally limited to one thread.
    Next { thread_id: Option<ThreadId> },
}

/// Inputs for a heartbeat, complete, or fail call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaimGuard {
    pub task_id: TaskId,
    pub claim_version: ClaimVersion,
}

/// Default lease used when the caller does not request one.
pub fn default_lease_secs() -> i64 {
    DEFAULT_LEASE_SECS
}

/// Retry cap enforced by the sweeper after expired claims.
pub fn max_claim_attempts() -> i32 {
    MAX_CLAIM_ATTEMPTS
}

/// Database crate the tasks slice will query.
pub fn db_crate_version() -> &'static str {
    corkboard_db::version()
}

/// Returns the crate version from `Cargo.toml`.
pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_core_contract() {
        assert_eq!(default_lease_secs(), 60);
        assert_eq!(max_claim_attempts(), 3);
    }
}
