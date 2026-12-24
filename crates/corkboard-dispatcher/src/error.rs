//! Dispatcher error types.

use std::fmt;

/// Failure while configuring, consuming, recording, or waking.
#[derive(Debug)]
pub enum DispatchError {
    /// Environment configuration is missing or invalid.
    Config(String),
    /// Postgres query or transaction failed.
    Database(sqlx::Error),
    /// Kafka client setup, consume, or offset commit failed.
    Kafka(String),
    /// JSON parse or webhook body serialization failed.
    Serialize(serde_json::Error),
    /// Wake adapter failed to start a run.
    Wake(String),
}

impl fmt::Display for DispatchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(message) | Self::Kafka(message) | Self::Wake(message) => {
                f.write_str(message)
            }
            Self::Database(error) => write!(f, "database error: {error}"),
            Self::Serialize(error) => write!(f, "serialize dispatcher JSON: {error}"),
        }
    }
}

impl std::error::Error for DispatchError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Database(error) => Some(error),
            Self::Serialize(error) => Some(error),
            Self::Config(_) | Self::Kafka(_) | Self::Wake(_) => None,
        }
    }
}

impl From<sqlx::Error> for DispatchError {
    fn from(error: sqlx::Error) -> Self {
        Self::Database(error)
    }
}

impl From<serde_json::Error> for DispatchError {
    fn from(error: serde_json::Error) -> Self {
        Self::Serialize(error)
    }
}
