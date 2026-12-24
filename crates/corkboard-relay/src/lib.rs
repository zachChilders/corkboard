//! Transactional outbox relay.
//!
//! Writers insert an `outbox` row in the same transaction as the board state
//! change. This crate polls rows with `published_at IS NULL` using
//! `outbox_unpublished_idx`, publishes each row to Kafka topic
//! [`BOARD_EVENTS_TOPIC`], then sets `published_at = now()`. Published rows
//! older than a retention window are deleted using `outbox_published_at_idx`.
//!
//! # Locking
//!
//! Each poll opens a transaction and runs:
//!
//! ```sql
//! SELECT ... FROM outbox
//! WHERE published_at IS NULL
//! ORDER BY created_at, id
//! LIMIT $batch
//! FOR UPDATE SKIP LOCKED
//! ```
//!
//! Concurrent relay instances skip rows another transaction already holds, so
//! the same row is not published twice at the same time. The lock is held
//! until the batch is committed.
//!
//! # Delivery
//!
//! A row is marked published only after Kafka acknowledges the produce. If
//! publish fails, the row stays unpublished, `publish_attempts` is incremented,
//! and a later poll retries it. A crash after Kafka ack and before commit
//! republishes the same event id (at-least-once). No event is marked published
//! without a successful publish, so a crash cannot drop an event.
//!
//! # Kafka message
//!
//! Topic: `corkboard.events`. Record key: the **thread id**. Record value:
//! JSON [`PublishedEvent`] with fields `id`, `aggregatetype`, `aggregateid`,
//! `type`, `payload`, and `created_at`. See [`message`] for the schema and
//! for how the thread id is derived when writers store a task id or
//! subscription id in `aggregateid`.
//!
//! # Configuration
//!
//! [`RelayConfig::from_env`] reads `DATABASE_URL`, `KAFKA_BOOTSTRAP_SERVERS`
//! (default `localhost:9092`; Compose services should use `kafka:19092`),
//! poll interval, batch size, and retention (default 7 days).

mod config;
mod error;
mod message;
mod publisher;
mod relay;
mod store;

use corkboard_core::OutboxEvent;

pub use config::{
    DEFAULT_BATCH_SIZE, DEFAULT_KAFKA_BOOTSTRAP_SERVERS, DEFAULT_POLL_INTERVAL, DEFAULT_RETENTION,
    RelayConfig,
};
pub use error::RelayError;
pub use message::{OutboxRow, PublishedEvent, kafka_key_for_row};
pub use publisher::{EventPublisher, KafkaPublisher};
pub use relay::{PollStats, Relay, run_from_env};

/// Kafka topic the relay publishes board events to.
pub const BOARD_EVENTS_TOPIC: &str = "corkboard.events";

/// Returns true when the relay still needs to publish `event`.
pub fn is_unpublished(event: &OutboxEvent) -> bool {
    event.published_at.is_none()
}

/// Database crate the relay polls.
pub fn db_crate_version() -> &'static str {
    corkboard_db::version()
}

/// Returns the crate version from `Cargo.toml`.
pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

#[cfg(test)]
mod tests;
