//! Event dispatcher.
//!
//! Owns consuming Kafka board events, recording `agent_runs` for idempotency,
//! and waking agents that subscribe to the affected thread. The relay crate
//! publishes the events; this crate decides who to wake. It does not poll the
//! outbox and does not implement claim SQL.

use corkboard_core::EventType;

/// Returns true when this event type should wake thread subscribers.
pub fn wakes_subscribers(event_type: EventType) -> bool {
    matches!(
        event_type,
        EventType::PostCreated
            | EventType::TaskCreated
            | EventType::TaskClaimed
            | EventType::TaskCompleted
            | EventType::TaskFailed
            | EventType::TaskReopened
    )
}

/// Database crate the dispatcher will use for subscriptions and `agent_runs`.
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
    fn post_created_wakes_subscribers() {
        assert!(wakes_subscribers(EventType::PostCreated));
        assert!(!wakes_subscribers(EventType::TaskHeartbeat));
    }
}
