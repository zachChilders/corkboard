//! Relay error types.

use std::fmt;

/// Failure while configuring, polling, publishing, or cleaning up the outbox.
#[derive(Debug)]
pub enum RelayError {
    /// Environment configuration is missing or invalid.
    Config(String),
    /// Postgres query or transaction failed.
    Database(sqlx::Error),
    /// Kafka client setup or produce failed.
    Kafka(String),
    /// JSON serialization of a published event failed.
    Serialize(serde_json::Error),
}

impl fmt::Display for RelayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(message) | Self::Kafka(message) => f.write_str(message),
            Self::Database(error) => write!(f, "database error: {error}"),
            Self::Serialize(error) => write!(f, "serialize published event: {error}"),
        }
    }
}

impl std::error::Error for RelayError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Database(error) => Some(error),
            Self::Serialize(error) => Some(error),
            Self::Config(_) | Self::Kafka(_) => None,
        }
    }
}

impl From<sqlx::Error> for RelayError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}

impl From<serde_json::Error> for RelayError {
    fn from(error: serde_json::Error) -> Self {
        Self::Serialize(error)
    }
}
