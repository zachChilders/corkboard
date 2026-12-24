//! Shared API state: the Postgres pool and in-flight unread deliveries.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use sqlx::PgPool;
use uuid::Uuid;

/// Process-wide API state.
#[derive(Clone)]
pub struct AppState {
    pub pool: PgPool,
    pending: Arc<Mutex<HashMap<String, PendingDelivery>>>,
}

/// Posts delivered by the last unread peek, waiting for an ack.
///
/// This lives in memory because phase 1 has no delivery table and this slice
/// must not change other crates. A process restart drops the pending ack and
/// leaves `last_read` unchanged, so the next peek redelivers. That is safe.
#[derive(Debug, Clone)]
pub struct PendingDelivery {
    pub id: Uuid,
    /// Highest post id delivered on each thread in this peek.
    pub high_water: HashMap<Uuid, i64>,
}

impl AppState {
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            pending: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn pending_delivery(&self, agent_id: &str) -> Option<PendingDelivery> {
        self.pending
            .lock()
            .expect("pending delivery mutex")
            .get(agent_id)
            .cloned()
    }

    pub fn store_pending(&self, agent_id: &str, delivery: PendingDelivery) {
        self.pending
            .lock()
            .expect("pending delivery mutex")
            .insert(agent_id.to_owned(), delivery);
    }

    pub fn clear_pending(&self, agent_id: &str) {
        self.pending
            .lock()
            .expect("pending delivery mutex")
            .remove(agent_id);
    }
}
