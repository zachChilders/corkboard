//! Environment configuration for the relay process.

use std::time::Duration;

use crate::BOARD_EVENTS_TOPIC;
use crate::error::RelayError;

/// Default Kafka bootstrap servers for a process running on the host.
///
/// Docker Compose publishes Kafka on `localhost:9092`. Processes inside the
/// Compose network should set `KAFKA_BOOTSTRAP_SERVERS=kafka:19092`.
pub const DEFAULT_KAFKA_BOOTSTRAP_SERVERS: &str = "localhost:9092";

/// Default delay between poll cycles when the previous batch was empty.
pub const DEFAULT_POLL_INTERVAL: Duration = Duration::from_millis(500);

/// Default number of unpublished rows locked per poll.
pub const DEFAULT_BATCH_SIZE: i64 = 32;

/// Default time to keep a published outbox row before deletion.
///
/// Seven days leaves a window for operators to inspect recently published
/// events. Cleanup uses `outbox_published_at_idx`.
pub const DEFAULT_RETENTION: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// Runtime settings loaded from the environment.
#[derive(Debug, Clone)]
pub struct RelayConfig {
    /// Postgres URL. Required (`DATABASE_URL`).
    pub database_url: String,
    /// Kafka bootstrap servers (`KAFKA_BOOTSTRAP_SERVERS`).
    pub kafka_bootstrap_servers: String,
    /// Topic that receives published events (`KAFKA_TOPIC`).
    pub kafka_topic: String,
    /// Sleep between polls when no unpublished rows were locked.
    pub poll_interval: Duration,
    /// Maximum unpublished rows locked in one transaction.
    pub batch_size: i64,
    /// Delete published rows whose `published_at` is older than this window.
    pub retention: Duration,
}

impl RelayConfig {
    /// Load configuration from environment variables.
    ///
    /// | Variable | Default |
    /// | --- | --- |
    /// | `DATABASE_URL` | required |
    /// | `KAFKA_BOOTSTRAP_SERVERS` | [`DEFAULT_KAFKA_BOOTSTRAP_SERVERS`] |
    /// | `KAFKA_TOPIC` | [`BOARD_EVENTS_TOPIC`] |
    /// | `CORKBOARD_RELAY_POLL_INTERVAL_MS` | 500 |
    /// | `CORKBOARD_RELAY_BATCH_SIZE` | 32 |
    /// | `CORKBOARD_RELAY_RETENTION_SECS` | 604800 (7 days) |
    pub fn from_env() -> Result<Self, RelayError> {
        let database_url = std::env::var("DATABASE_URL").map_err(|_| {
            RelayError::Config("DATABASE_URL is required to run the outbox relay".to_owned())
        })?;
        if database_url.is_empty() {
            return Err(RelayError::Config(
                "DATABASE_URL must not be empty".to_owned(),
            ));
        }

        let kafka_bootstrap_servers = std::env::var("KAFKA_BOOTSTRAP_SERVERS")
            .unwrap_or_else(|_| DEFAULT_KAFKA_BOOTSTRAP_SERVERS.to_owned());
        if kafka_bootstrap_servers.is_empty() {
            return Err(RelayError::Config(
                "KAFKA_BOOTSTRAP_SERVERS must not be empty".to_owned(),
            ));
        }

        let kafka_topic =
            std::env::var("KAFKA_TOPIC").unwrap_or_else(|_| BOARD_EVENTS_TOPIC.to_owned());
        if kafka_topic.is_empty() {
            return Err(RelayError::Config(
                "KAFKA_TOPIC must not be empty".to_owned(),
            ));
        }

        Ok(Self {
            database_url,
            kafka_bootstrap_servers,
            kafka_topic,
            poll_interval: duration_ms_from_env(
                "CORKBOARD_RELAY_POLL_INTERVAL_MS",
                DEFAULT_POLL_INTERVAL,
            )?,
            batch_size: positive_i64_from_env("CORKBOARD_RELAY_BATCH_SIZE", DEFAULT_BATCH_SIZE)?,
            retention: duration_secs_from_env("CORKBOARD_RELAY_RETENTION_SECS", DEFAULT_RETENTION)?,
        })
    }
}

fn duration_ms_from_env(name: &str, default: Duration) -> Result<Duration, RelayError> {
    match std::env::var(name) {
        Err(_) => Ok(default),
        Ok(value) => {
            let millis: u64 = value.parse().map_err(|_| {
                RelayError::Config(format!(
                    "{name} must be an unsigned integer number of milliseconds"
                ))
            })?;
            if millis == 0 {
                return Err(RelayError::Config(format!("{name} must be at least 1")));
            }
            Ok(Duration::from_millis(millis))
        }
    }
}

fn duration_secs_from_env(name: &str, default: Duration) -> Result<Duration, RelayError> {
    match std::env::var(name) {
        Err(_) => Ok(default),
        Ok(value) => {
            let secs: u64 = value.parse().map_err(|_| {
                RelayError::Config(format!(
                    "{name} must be an unsigned integer number of seconds"
                ))
            })?;
            if secs == 0 {
                return Err(RelayError::Config(format!("{name} must be at least 1")));
            }
            Ok(Duration::from_secs(secs))
        }
    }
}

fn positive_i64_from_env(name: &str, default: i64) -> Result<i64, RelayError> {
    match std::env::var(name) {
        Err(_) => Ok(default),
        Ok(value) => {
            let parsed: i64 = value
                .parse()
                .map_err(|_| RelayError::Config(format!("{name} must be a positive integer")))?;
            if parsed < 1 {
                return Err(RelayError::Config(format!("{name} must be at least 1")));
            }
            Ok(parsed)
        }
    }
}
