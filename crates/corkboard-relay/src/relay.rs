//! Poll loop: lock unpublished rows, publish, mark, and clean up.

use std::time::Duration;

use sqlx::PgPool;
#[cfg(test)]
use uuid::Uuid;

use crate::config::RelayConfig;
use crate::error::RelayError;
use crate::publisher::EventPublisher;
#[cfg(test)]
use crate::store::lock_unpublished_batch_for_ids;
use crate::store::{
    delete_expired_published, lock_unpublished_batch, mark_publish_failed, mark_published,
};

/// Outcome of one poll-and-publish cycle.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PollStats {
    /// Rows locked in this cycle.
    pub locked: usize,
    /// Rows published and marked `published_at`.
    pub published: usize,
    /// Rows whose publish failed and stayed unpublished.
    pub failed: usize,
}

/// Polling relay bound to a pool and a publisher.
pub struct Relay<P> {
    pool: PgPool,
    publisher: P,
    batch_size: i64,
    retention: Duration,
    poll_interval: Duration,
    /// When set, only these outbox ids are locked. Tests use this so they do
    /// not publish rows written by other crates against the shared database.
    #[cfg(test)]
    only_ids: Option<Vec<Uuid>>,
}

impl<P: EventPublisher> Relay<P> {
    /// Build a relay from process configuration.
    pub fn new(pool: PgPool, publisher: P, config: &RelayConfig) -> Self {
        Self {
            pool,
            publisher,
            batch_size: config.batch_size,
            retention: config.retention,
            poll_interval: config.poll_interval,
            #[cfg(test)]
            only_ids: None,
        }
    }

    /// Build a relay with explicit batch, retention, and poll settings.
    pub fn with_settings(
        pool: PgPool,
        publisher: P,
        batch_size: i64,
        retention: Duration,
        poll_interval: Duration,
    ) -> Self {
        Self {
            pool,
            publisher,
            batch_size,
            retention,
            poll_interval,
            #[cfg(test)]
            only_ids: None,
        }
    }

    /// Restrict polling to `ids`. Intended for tests on a shared database.
    #[cfg(test)]
    pub(crate) fn restrict_to_ids(mut self, ids: Vec<Uuid>) -> Self {
        self.only_ids = Some(ids);
        self
    }

    /// Lock a batch, publish each row, and mark successes.
    ///
    /// The `SELECT ... FOR UPDATE SKIP LOCKED` transaction stays open until
    /// every locked row has been published or recorded as failed. A crash
    /// before commit republishes later (at-least-once). A row is marked
    /// published only after [`EventPublisher::publish`] succeeds.
    pub async fn poll_once(&self) -> Result<PollStats, RelayError> {
        let mut tx = self.pool.begin().await?;
        let rows = {
            #[cfg(test)]
            {
                match &self.only_ids {
                    Some(ids) => {
                        lock_unpublished_batch_for_ids(&mut tx, self.batch_size, ids).await?
                    }
                    None => lock_unpublished_batch(&mut tx, self.batch_size).await?,
                }
            }
            #[cfg(not(test))]
            {
                lock_unpublished_batch(&mut tx, self.batch_size).await?
            }
        };

        let mut stats = PollStats {
            locked: rows.len(),
            published: 0,
            failed: 0,
        };

        for row in rows {
            let event = row.to_published_event();
            let key = row.kafka_key();
            match self.publisher.publish(&key, &event).await {
                Ok(()) => {
                    mark_published(&mut tx, row.id).await?;
                    stats.published += 1;
                }
                Err(_) => {
                    mark_publish_failed(&mut tx, row.id).await?;
                    stats.failed += 1;
                }
            }
        }

        tx.commit().await?;
        Ok(stats)
    }

    /// Delete published rows older than the configured retention window.
    pub async fn cleanup_once(&self) -> Result<u64, RelayError> {
        Ok(delete_expired_published(&self.pool, self.retention).await?)
    }

    /// Poll, clean up, and sleep until the process is stopped.
    pub async fn run(&self) -> Result<(), RelayError> {
        loop {
            match self.poll_once().await {
                Ok(stats) => {
                    if stats.failed > 0 {
                        eprintln!(
                            "corkboard-relay: published {} row(s), {} publish failure(s)",
                            stats.published, stats.failed
                        );
                    }
                }
                Err(error) => {
                    eprintln!("corkboard-relay: poll failed: {error}");
                }
            }

            if let Err(error) = self.cleanup_once().await {
                eprintln!("corkboard-relay: cleanup failed: {error}");
            }

            tokio::select! {
                _ = tokio::time::sleep(self.poll_interval) => {}
                _ = tokio::signal::ctrl_c() => {
                    eprintln!("corkboard-relay: shutting down");
                    return Ok(());
                }
            }
        }
    }
}

/// Connect, migrate, and run the relay until Ctrl-C.
pub async fn run_from_env() -> Result<(), RelayError> {
    let config = RelayConfig::from_env()?;
    let pool = corkboard_db::connect(&config.database_url)
        .await
        .map_err(RelayError::Database)?;
    corkboard_db::migrate(&pool)
        .await
        .map_err(|error| RelayError::Config(format!("apply migrations: {error}")))?;
    let publisher = crate::publisher::KafkaPublisher::connect(
        &config.kafka_bootstrap_servers,
        &config.kafka_topic,
    )
    .await?;
    eprintln!(
        "corkboard-relay publishing to {} via {}",
        config.kafka_topic, config.kafka_bootstrap_servers
    );
    Relay::new(pool, publisher, &config).run().await
}
