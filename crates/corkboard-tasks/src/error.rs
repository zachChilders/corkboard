//! Errors returned by claim, heartbeat, complete, and fail.

use std::fmt;

use corkboard_core::TaskId;

/// Failure from a task claim or lease operation.
///
/// [`TaskError::LostClaim`] is the distinct stale/lost-claim error the HTTP API
/// maps to 409. [`TaskError::NoClaimableTask`] is the claim-path conflict when
/// no open task can be taken.
#[derive(Debug)]
pub enum TaskError {
    /// The targeted task does not exist.
    NotFound { task_id: TaskId },
    /// No open task matched the claim request, or the targeted task is not open.
    NoClaimableTask,
    /// Heartbeat, complete, or fail updated zero rows. The caller lost the claim.
    LostClaim { task_id: TaskId },
    /// `lease_seconds` was outside `1 ..= MAX_LEASE_SECS`.
    InvalidLeaseSeconds { lease_seconds: i64 },
    /// `tokens` was present and less than 1.
    InvalidTokens { tokens: i32 },
    /// `idempotency_key` was empty.
    InvalidIdempotencyKey,
    /// The same `idempotency_key` was reused with a different token count.
    IdempotencyConflict { idempotency_key: String },
    /// Adding `tokens` would overflow `tokens_spent`.
    TokenOverflow,
    /// The agent id was empty.
    InvalidAgentId,
    /// Postgres or sqlx failure.
    Database(sqlx::Error),
}

impl TaskError {
    /// True when the caller lost a claim and the API should return HTTP 409.
    pub fn is_lost_claim(&self) -> bool {
        matches!(self, Self::LostClaim { .. })
    }
}

impl fmt::Display for TaskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound { task_id } => write!(f, "task {task_id} was not found"),
            Self::NoClaimableTask => write!(f, "no claimable task"),
            Self::LostClaim { task_id } => {
                write!(f, "stale or lost claim for task {task_id}")
            }
            Self::InvalidLeaseSeconds { lease_seconds } => {
                write!(
                    f,
                    "lease_seconds must be between 1 and {}, got {lease_seconds}",
                    corkboard_core::MAX_LEASE_SECS
                )
            }
            Self::InvalidTokens { tokens } => {
                write!(f, "tokens must be at least 1, got {tokens}")
            }
            Self::InvalidIdempotencyKey => write!(f, "idempotency_key must be non-empty"),
            Self::IdempotencyConflict { idempotency_key } => {
                write!(
                    f,
                    "idempotency_key {idempotency_key} was already used with a different tokens value"
                )
            }
            Self::TokenOverflow => write!(f, "tokens_spent would overflow"),
            Self::InvalidAgentId => write!(f, "agent id must be non-empty"),
            Self::Database(err) => write!(f, "database error: {err}"),
        }
    }
}

impl std::error::Error for TaskError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Database(err) => Some(err),
            _ => None,
        }
    }
}

impl From<sqlx::Error> for TaskError {
    fn from(err: sqlx::Error) -> Self {
        Self::Database(err)
    }
}
