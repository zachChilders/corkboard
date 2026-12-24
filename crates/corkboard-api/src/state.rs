//! Shared API state: the Postgres pool.
//!
//! Pending unread deliveries are stored in `unread_deliveries` so a peek and
//! its ack can land on different API instances.

use std::collections::HashMap;

use sqlx::PgPool;
use uuid::Uuid;

/// Process-wide API state.
#[derive(Clone)]
pub struct AppState {
    pub pool: PgPool,
}

/// Posts delivered by the last unread peek, waiting for an ack.
#[derive(Debug, Clone)]
pub struct PendingDelivery {
    pub id: Uuid,
    /// Highest post id delivered on each thread in this peek.
    pub high_water: HashMap<Uuid, i64>,
}

impl AppState {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}
