//! Errors returned by the expired-claim sweeper.

use std::fmt;
use std::time::Duration;

/// Failure from a sweep pass or from starting the periodic sweeper.
#[derive(Debug)]
pub enum SweepError {
    /// Environment configuration is missing or invalid.
    Config(String),
    /// Sweep interval was outside the 10 to 30 second window.
    InvalidInterval { interval: Duration },
    /// Postgres or sqlx failure.
    Database(sqlx::Error),
}

impl fmt::Display for SweepError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(message) => f.write_str(message),
            Self::InvalidInterval { interval } => write!(
                f,
                "sweep interval must be between 10 and 30 seconds, got {}s",
                interval.as_secs()
            ),
            Self::Database(err) => write!(f, "database error: {err}"),
        }
    }
}

impl std::error::Error for SweepError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Database(err) => Some(err),
            Self::Config(_) | Self::InvalidInterval { .. } => None,
        }
    }
}

impl From<sqlx::Error> for SweepError {
    fn from(err: sqlx::Error) -> Self {
        Self::Database(err)
    }
}
