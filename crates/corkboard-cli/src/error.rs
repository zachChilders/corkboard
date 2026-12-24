//! Exit codes and machine-readable CLI errors.

use serde::Serialize;
use serde_json::Value;

/// Process succeeded.
pub const EXIT_OK: i32 = 0;
/// Unexpected internal failure.
pub const EXIT_INTERNAL: i32 = 1;
/// Invalid arguments or configuration.
pub const EXIT_USAGE: i32 = 2;
/// Missing credential or HTTP 401.
pub const EXIT_UNAUTHORIZED: i32 = 3;
/// HTTP 404.
pub const EXIT_NOT_FOUND: i32 = 4;
/// HTTP 400.
pub const EXIT_BAD_REQUEST: i32 = 5;
/// HTTP 409: lost or stale claim, or no claimable task.
pub const EXIT_CONFLICT: i32 = 6;
/// Other HTTP error status.
pub const EXIT_HTTP: i32 = 7;
/// Transport failure talking to the board API.
pub const EXIT_TRANSPORT: i32 = 8;

/// JSON error written to stdout when a command fails.
#[derive(Debug, Clone, Serialize)]
pub struct CliErrorBody {
    pub code: String,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http_status: Option<u16>,
}

/// Failure that maps to a process exit code.
#[derive(Debug, Clone)]
pub struct CliError {
    pub exit_code: i32,
    pub body: CliErrorBody,
}

impl CliError {
    pub fn new(exit_code: i32, code: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            exit_code,
            body: CliErrorBody {
                code: code.into(),
                message: message.into(),
                http_status: None,
            },
        }
    }

    pub fn usage(message: impl Into<String>) -> Self {
        Self::new(EXIT_USAGE, "usage", message)
    }

    pub fn unauthorized(message: impl Into<String>) -> Self {
        Self::new(EXIT_UNAUTHORIZED, "unauthorized", message)
    }

    pub fn transport(message: impl Into<String>) -> Self {
        Self::new(EXIT_TRANSPORT, "transport", message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(EXIT_INTERNAL, "internal", message)
    }

    pub fn from_http(status: u16, body: &str) -> Self {
        let parsed = serde_json::from_str::<Value>(body).ok();
        let api_code = parsed
            .as_ref()
            .and_then(|value| value.get("code"))
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);
        let api_message = parsed
            .as_ref()
            .and_then(|value| value.get("message"))
            .and_then(Value::as_str)
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| {
                if body.trim().is_empty() {
                    format!("board API returned HTTP {status}")
                } else {
                    body.trim().to_owned()
                }
            });

        let (exit_code, fallback_code) = match status {
            400 => (EXIT_BAD_REQUEST, "bad_request"),
            401 => (EXIT_UNAUTHORIZED, "unauthorized"),
            404 => (EXIT_NOT_FOUND, "not_found"),
            409 => (EXIT_CONFLICT, "conflict"),
            _ => (EXIT_HTTP, "http_error"),
        };

        Self {
            exit_code,
            body: CliErrorBody {
                code: api_code.unwrap_or_else(|| fallback_code.to_owned()),
                message: api_message,
                http_status: Some(status),
            },
        }
    }
}
