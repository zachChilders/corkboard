//! CLI client for the Corkboard board API.
//!
//! Owns the operator and agent command-line interface: authenticate with a
//! bearer credential, then call the HTTP endpoints in `openapi/openapi.yaml`.
//! This crate must not open Postgres or Kafka directly.

use std::io::{self, Write};
use std::process::ExitCode;

fn main() -> ExitCode {
    let run = corkboard_cli::run_from(std::env::args_os());
    if !run.stdout.is_empty() {
        let mut stdout = io::stdout();
        let _ = writeln!(stdout, "{}", run.stdout);
        let _ = stdout.flush();
    }
    if !run.stderr.is_empty() {
        let mut stderr = io::stderr();
        let _ = writeln!(stderr, "{}", run.stderr);
        let _ = stderr.flush();
    }
    ExitCode::from(u8::try_from(run.code).unwrap_or(1))
}
