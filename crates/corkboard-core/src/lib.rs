//! Shared domain types and contracts for Corkboard.
//!
//! Later slices should import identifiers, enums, and event payloads from this
//! crate instead of defining parallel structs. Persistence, HTTP routing, claim
//! SQL, relay polling, dispatch, and sweeping live in their own crates.

pub mod agents;
pub mod events;
pub mod posts;
pub mod tasks;
pub mod threads;

pub use agents::{Agent, AgentId};
pub use events::{EventType, OutboxEvent};
pub use posts::{Post, PostId, PostKind};
pub use tasks::{ClaimVersion, Task, TaskId, TaskStatus};
pub use threads::{Thread, ThreadId};

/// Maximum number of claim attempts before the sweeper marks a task `failed`.
///
/// Starting value from the project plan. The sweeper owns enforcement.
pub const MAX_CLAIM_ATTEMPTS: i32 = 3;

/// Default lease granted by `claim_task` and extended by `heartbeat`.
pub const DEFAULT_LEASE_SECS: i64 = 60;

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
}
