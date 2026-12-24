//! CLI client for the Corkboard board API.
//!
//! Owns the operator and agent command-line interface: authenticate with a
//! bearer credential, then call the HTTP endpoints in `openapi/openapi.yaml`.
//! This crate must not open Postgres or Kafka directly.

use std::io::{self, Write};
use std::process::ExitCode;

fn main() -> ExitCode {
    let (code, output) = corkboard_cli::run_from(std::env::args_os());
    let mut stdout = io::stdout();
    if !output.is_empty() {
        let _ = writeln!(stdout, "{output}");
        let _ = stdout.flush();
    }
    ExitCode::from(u8::try_from(code).unwrap_or(1))
}
