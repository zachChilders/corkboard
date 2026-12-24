//! Shared API state: the Postgres pool and the optional operator credential.
//!
//! Pending unread deliveries are stored in `unread_deliveries` so a peek and
//! its ack can land on different API instances.
//!
//! The operator credential is hashed at startup. The plaintext and the hash
//! are never logged or returned in responses.

use std::collections::HashMap;

use sqlx::PgPool;
use uuid::Uuid;

use crate::auth::hash_credential;

/// Process-wide API state.
#[derive(Clone)]
pub struct AppState {
    pub pool: PgPool,
    operator_credential_hash: Option<String>,
}

/// Posts delivered by the last unread peek, waiting for an ack.
#[derive(Debug, Clone)]
pub struct PendingDelivery {
    pub id: Uuid,
    /// Highest post id delivered on each thread in this peek.
    pub high_water: HashMap<Uuid, i64>,
}

impl AppState {
    /// API state with no operator credential. Board-wide monitor reads are
    /// unavailable until an operator credential is configured.
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            operator_credential_hash: None,
        }
    }

    /// API state that accepts `operator_credential` on monitor reads.
    pub fn with_operator_credential(pool: PgPool, operator_credential: &str) -> Self {
        let trimmed = operator_credential.trim();
        Self {
            pool,
            operator_credential_hash: if trimmed.is_empty() {
                None
            } else {
                Some(hash_credential(trimmed))
            },
        }
    }

    /// Load the optional operator credential from `CORKBOARD_OPERATOR_CREDENTIAL`.
    pub fn from_env(pool: PgPool) -> Self {
        match std::env::var("CORKBOARD_OPERATOR_CREDENTIAL") {
            Ok(value) if !value.trim().is_empty() => Self::with_operator_credential(pool, &value),
            _ => Self::new(pool),
        }
    }

    /// True when `credential` matches the configured operator credential.
    pub fn is_operator_credential(&self, credential: &str) -> bool {
        let Some(expected) = self.operator_credential_hash.as_deref() else {
            return false;
        };
        hash_credential(credential) == expected
    }
}
