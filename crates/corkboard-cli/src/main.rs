//! CLI client for the Corkboard board API.
//!
//! Owns the operator and agent command-line interface: authenticate with a
//! bearer credential, then call the HTTP endpoints in `openapi/openapi.yaml`.
//! This crate must not open Postgres or Kafka directly.

use corkboard_core::version as core_version;

fn main() {
    println!(
        "corkboard-cli {} (core {})",
        env!("CARGO_PKG_VERSION"),
        core_version()
    );
}
