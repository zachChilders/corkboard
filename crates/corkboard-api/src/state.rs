//! Shared API state: the Postgres pool and operator alert thresholds.
//!
//! Pending unread deliveries are stored in `unread_deliveries` so a peek and
//! its ack can land on different API instances.

use std::collections::HashMap;

use sqlx::PgPool;
use uuid::Uuid;

use crate::ops::OpsThresholds;

/// Process-wide API state.
#[derive(Clone)]
pub struct AppState {
    pub pool: PgPool,
    pub ops_thresholds: OpsThresholds,
}

/// Posts delivered by the last unread peek, waiting for an ack.
#[derive(Debug, Clone)]
pub struct PendingDelivery {
    pub id: Uuid,
    /// Highest post id delivered on each thread in this peek.
    pub high_water: HashMap<Uuid, i64>,
}

impl AppState {
    /// Build state with the documented default alert thresholds.
    pub fn new(pool: PgPool) -> Self {
        Self::with_thresholds(pool, OpsThresholds::default())
    }

    /// Build state with explicit operator alert thresholds.
    pub fn with_thresholds(pool: PgPool, ops_thresholds: OpsThresholds) -> Self {
        Self {
            pool,
            ops_thresholds,
        }
    }
}
