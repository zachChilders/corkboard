//! Errors from configuring or running the corkboard server.

use std::fmt;

use crate::config::ConfigError;

/// Failure while parsing configuration or running a selected process.
#[derive(Debug)]
pub enum ServerError {
    /// Mode or enable-flag parsing failed.
    Config(ConfigError),
    /// `DATABASE_URL` is missing or empty.
    MissingDatabaseUrl,
    /// Postgres connection failed.
    Database(String),
    /// Migrations failed.
    Migrate(String),
    /// Board API failed.
    Api(String),
    /// Outbox relay failed.
    Relay(corkboard_relay::RelayError),
    /// Dispatcher failed.
    Dispatch(corkboard_dispatcher::DispatchError),
    /// Sweeper failed.
    Sweep(corkboard_sweeper::SweepError),
    /// A background task panicked or was cancelled.
    Join(String),
}

impl fmt::Display for ServerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(error) => write!(f, "{error}"),
            Self::MissingDatabaseUrl => f.write_str("DATABASE_URL is required to run corkboard"),
            Self::Database(error) => write!(f, "database error: {error}"),
            Self::Migrate(error) => write!(f, "apply migrations: {error}"),
            Self::Api(error) => write!(f, "board API: {error}"),
            Self::Relay(error) => write!(f, "relay: {error}"),
            Self::Dispatch(error) => write!(f, "dispatcher: {error}"),
            Self::Sweep(error) => write!(f, "sweeper: {error}"),
            Self::Join(error) => write!(f, "process task: {error}"),
        }
    }
}

impl std::error::Error for ServerError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Config(error) => Some(error),
            Self::Relay(error) => Some(error),
            Self::Dispatch(error) => Some(error),
            Self::Sweep(error) => Some(error),
            Self::MissingDatabaseUrl
            | Self::Database(_)
            | Self::Migrate(_)
            | Self::Api(_)
            | Self::Join(_) => None,
        }
    }
}

impl From<ConfigError> for ServerError {
    fn from(error: ConfigError) -> Self {
        Self::Config(error)
    }
}

impl From<corkboard_relay::RelayError> for ServerError {
    fn from(error: corkboard_relay::RelayError) -> Self {
        Self::Relay(error)
    }
}

impl From<corkboard_dispatcher::DispatchError> for ServerError {
    fn from(error: corkboard_dispatcher::DispatchError) -> Self {
        Self::Dispatch(error)
    }
}

impl From<corkboard_sweeper::SweepError> for ServerError {
    fn from(error: corkboard_sweeper::SweepError) -> Self {
        Self::Sweep(error)
    }
}
