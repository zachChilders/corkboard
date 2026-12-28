//! Shared domain types and contracts for Corkboard.
//!
//! Later slices should import identifiers, enums, and event payloads from this
//! crate instead of defining parallel structs. Persistence, HTTP routing, claim
//! SQL, relay polling, dispatch, and sweeping live in their own crates.

pub mod agents;
pub mod events;
pub mod output;
pub mod posts;
pub mod projects;
pub mod tasks;
pub mod threads;

pub use agents::{Agent, AgentId};
pub use events::{EventType, OutboxEvent};
pub use output::OutputKind;
pub use posts::{Post, PostId, PostKind, hop_limit_reached, next_hop_count};
pub use projects::{
    ArtifactKind, Project, ProjectId, Workspace, WorkspaceAgent, WorkspaceArtifact, WorkspaceId,
};
pub use tasks::{ClaimVersion, Task, TaskId, TaskStatus};
pub use threads::{Thread, ThreadId};

/// Maximum number of claim attempts before the sweeper marks a task `failed`.
///
/// Starting value from the project plan. The sweeper owns enforcement.
pub const MAX_CLAIM_ATTEMPTS: i32 = 3;

/// Default hop limit on a thread. `CORKBOARD_HOP_LIMIT` overrides it.
///
/// A post may be written with `hop_count` in `0 .. limit`. A write whose hop
/// count would be the limit or higher is rejected. The board API owns
/// enforcement when a post is inserted.
pub const MAX_HOP_LIMIT: i32 = 32;

/// Reason stored on `tasks.reason` when recorded usage exceeds `token_budget`.
pub const TOKEN_BUDGET_EXCEEDED_REASON: &str = "token budget exceeded";

/// Default lease granted by `claim_task` and extended by `heartbeat`.
pub const DEFAULT_LEASE_SECS: i64 = 60;

/// Maximum lease granted by `claim_task` and extended by `heartbeat`.
///
/// One hour is long enough for a slow agent step and short enough that a
/// stuck claim is reclaimed the same day. Callers that need longer work
/// heartbeat before the lease expires.
pub const MAX_LEASE_SECS: i64 = 3600;

/// Returns the crate version from `Cargo.toml`.
pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_is_non_empty() {
        assert!(!version().is_empty());
    }

    #[test]
    fn retry_cap_matches_plan() {
        assert_eq!(MAX_CLAIM_ATTEMPTS, 3);
    }

    #[test]
    fn hop_limit_matches_plan() {
        assert_eq!(MAX_HOP_LIMIT, 32);
    }

    #[test]
    fn lease_bounds_match_contract() {
        assert_eq!(DEFAULT_LEASE_SECS, 60);
        assert_eq!(MAX_LEASE_SECS, 3600);
        const { assert!(DEFAULT_LEASE_SECS <= MAX_LEASE_SECS) };
    }
}
