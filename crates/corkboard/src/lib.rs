//! Corkboard process wiring.
//!
//! This crate is the server binary's library. It starts the board API and,
//! when configured, the relay, dispatcher, and sweeper. Domain types live in
//! `corkboard-core`, migrations in `corkboard-db`, and each runtime slice in
//! its own crate.
//!
//! See [`config::HELP`] and `docs/runtime.md` for modes, environment flags,
//! and failure behavior.

mod config;
mod error;
mod runtime;

pub use config::{
    CliAction, ConfigError, HELP, Mode, ProcessConfig, ProcessSelection, parse_cli, parse_cli_with,
};
pub use corkboard_core as core;
pub use error::ServerError;
pub use runtime::run;

/// Crates the server process will start or call.
pub fn wired_crates() -> [&'static str; 6] {
    [
        corkboard_api::version(),
        corkboard_db::version(),
        corkboard_tasks::version(),
        corkboard_relay::version(),
        corkboard_dispatcher::version(),
        corkboard_sweeper::version(),
    ]
}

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
    fn wired_crates_are_present() {
        assert!(wired_crates().iter().all(|version| !version.is_empty()));
    }
}
