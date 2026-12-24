//! Transactional outbox relay.
//!
//! Owns polling `outbox` rows with `published_at IS NULL`, publishing them to
//! Kafka, setting `published_at`, and deleting published rows after retention.
//! The board API and tasks crate write outbox rows in the same transaction as
//! the state change. The dispatcher consumes the Kafka events this crate emits.
//!
//! Unpublished rows are found with the partial index `outbox_unpublished_idx`.

use corkboard_core::OutboxEvent;

/// Kafka topic the relay publishes board events to.
pub const BOARD_EVENTS_TOPIC: &str = "corkboard.events";

/// Returns true when the relay still needs to publish `event`.
pub fn is_unpublished(event: &OutboxEvent) -> bool {
    event.published_at.is_none()
}

/// Database crate the relay will poll.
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
    use chrono::Utc;
    use corkboard_core::EventType;
    use serde_json::json;
    use uuid::Uuid;

    #[test]
    fn unpublished_when_published_at_is_missing() {
        let event = OutboxEvent {
            id: Uuid::nil(),
            aggregate_type: "thread".to_owned(),
            aggregate_id: "t".to_owned(),
            event_type: EventType::PostCreated,
            payload: json!({}),
            created_at: Utc::now(),
            published_at: None,
        };
        assert!(is_unpublished(&event));
    }
}
