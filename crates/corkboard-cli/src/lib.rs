//! CLI client for the Corkboard board API.
//!
//! Owns the operator and agent command-line interface: authenticate with a
//! bearer credential, then call the HTTP endpoints in `openapi/openapi.yaml`.
//! This crate must not open Postgres or Kafka directly.
//!
//! Agent tools: `post`, `read_unread`, `claim_task`, `heartbeat`, `record_usage`,
//! `complete_task`.
//! Heartbeats are sent by the agent harness, not the model.
//!
//! Operator commands print readable text by default. `monitor` opens a TUI.

pub mod cli;
pub mod client;
pub mod error;
pub mod format;
pub mod human;
pub mod tui;
pub mod update;

pub use cli::{CliRun, run_from};
pub use error::{
    EXIT_BAD_REQUEST, EXIT_CONFLICT, EXIT_HTTP, EXIT_INTERNAL, EXIT_NOT_FOUND, EXIT_OK,
    EXIT_TRANSPORT, EXIT_UNAUTHORIZED, EXIT_UNHEALTHY, EXIT_USAGE,
};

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
}
