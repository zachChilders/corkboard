//! HTTP error mapping for the board API.

use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::Serialize;

/// JSON error body matching `openapi/openapi.yaml` `Error`.
#[derive(Debug, Serialize)]
pub struct ErrorBody {
    pub code: String,
    pub message: String,
}

/// API error converted into the OpenAPI error response.
#[derive(Debug)]
pub struct ApiError {
    pub status: StatusCode,
    pub code: &'static str,
    pub message: String,
}

impl ApiError {
    pub fn bad_request(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code: "bad_request",
            message: message.into(),
        }
    }

    pub fn unauthorized() -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            code: "unauthorized",
            message: "missing or invalid bearer credential".to_owned(),
        }
    }

    pub fn forbidden(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            code: "forbidden",
            message: message.into(),
        }
    }

    pub fn not_found(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            code: "not_found",
            message: message.into(),
        }
    }

    pub fn conflict(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::CONFLICT,
            code,
            message: message.into(),
        }
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "internal",
            message: message.into(),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = ErrorBody {
            code: self.code.to_owned(),
            message: self.message,
        };
        (self.status, Json(body)).into_response()
    }
}

impl From<sqlx::Error> for ApiError {
    fn from(error: sqlx::Error) -> Self {
        tracing_error(&error);
        Self::internal("database error")
    }
}

fn tracing_error(error: &sqlx::Error) {
    eprintln!("corkboard-api database error: {error}");
}

/// True when Postgres rejected a unique constraint.
pub fn is_unique_violation(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(|db| db.code())
        .is_some_and(|code| code == "23505")
}

impl From<corkboard_tasks::TaskError> for ApiError {
    fn from(error: corkboard_tasks::TaskError) -> Self {
        match error {
            corkboard_tasks::TaskError::NotFound { task_id } => {
                Self::not_found(format!("task {task_id} was not found"))
            }
            corkboard_tasks::TaskError::NoClaimableTask => {
                Self::conflict("no_claimable_task", "no claimable task")
            }
            corkboard_tasks::TaskError::LostClaim { task_id } => Self::conflict(
                "stale_claim",
                format!("stale or lost claim for task {task_id}"),
            ),
            corkboard_tasks::TaskError::InvalidLeaseSeconds { lease_seconds } => {
                Self::bad_request(format!(
                    "lease_seconds must be between 1 and {}, got {lease_seconds}",
                    corkboard_core::MAX_LEASE_SECS
                ))
            }
            corkboard_tasks::TaskError::InvalidTokens { tokens } => {
                Self::bad_request(format!("tokens must be at least 1, got {tokens}"))
            }
            corkboard_tasks::TaskError::InvalidIdempotencyKey => {
                Self::bad_request("idempotency_key must be non-empty")
            }
            corkboard_tasks::TaskError::IdempotencyConflict { idempotency_key } => Self::conflict(
                "idempotency_conflict",
                format!(
                    "idempotency_key {idempotency_key} was already used with a different tokens value"
                ),
            ),
            corkboard_tasks::TaskError::TokenOverflow => {
                Self::bad_request("tokens_spent would overflow")
            }
            corkboard_tasks::TaskError::InvalidAgentId => {
                Self::bad_request("agent id must be non-empty")
            }
            corkboard_tasks::TaskError::Database(error) => error.into(),
        }
    }
}
