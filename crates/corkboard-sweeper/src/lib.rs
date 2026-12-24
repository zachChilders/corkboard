//! Expired claim sweeper.
//!
//! Owns the periodic scan of claimed tasks whose `lease_until` is in the past.
//! Reopen the task when `attempts` is still below [`corkboard_core::MAX_CLAIM_ATTEMPTS`];
//! otherwise mark it `failed`. Clear `claimed_by` and `lease_until` on reopen.
//! Claims already increment `attempts`, so this crate never increments that
//! column. Each reopen or fail writes the matching outbox row in the same
//! transaction as the task state change.
//!
//! Heartbeat and complete stay in `corkboard-tasks`; this crate only expires
//! leases those calls failed to extend.
//!
//! Hop limit and token budget are outside this crate: hop enforcement belongs
//! on post writes, and token spend is not recorded on the task row.

mod error;
mod store;

use std::time::Duration;

use corkboard_core::MAX_CLAIM_ATTEMPTS;
use sqlx::PgPool;

pub use error::SweepError;

/// Shortest allowed interval between sweep passes.
pub const MIN_SWEEP_INTERVAL: Duration = Duration::from_secs(10);

/// Longest allowed interval between sweep passes.
pub const MAX_SWEEP_INTERVAL: Duration = Duration::from_secs(30);

/// Default interval between sweep passes. Inside the 10 to 30 second window.
pub const DEFAULT_SWEEP_INTERVAL: Duration = Duration::from_secs(15);

/// Result of one claimed task whose lease had expired.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SweepOutcome {
    /// The task was returned to `open` so another agent can claim it.
    Reopened,
    /// The task had already used the retry cap and was marked `failed`.
    Failed,
}

/// Counts from one [`sweep_expired`] pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SweepReport {
    /// Tasks returned to `open`.
    pub reopened: u64,
    /// Tasks marked `failed` because `attempts` had reached the retry cap.
    pub failed: u64,
}

/// Returns true when an expired claim should fail instead of reopening.
pub fn should_fail(attempts: i32) -> bool {
    attempts >= MAX_CLAIM_ATTEMPTS
}

/// Retry cap enforced after expired claims.
pub fn retry_cap() -> i32 {
    MAX_CLAIM_ATTEMPTS
}

/// Default interval used by [`run`].
pub fn default_sweep_interval() -> Duration {
    DEFAULT_SWEEP_INTERVAL
}

/// Reopen or fail every claimed task whose `lease_until` is in the past.
///
/// Each task is handled in its own transaction: the status change and the
/// matching `task_reopened` or `task_failed` outbox row commit together.
/// `attempts` is left unchanged.
pub async fn sweep_expired(pool: &PgPool) -> Result<SweepReport, SweepError> {
    store::sweep_expired(pool).await
}

/// Run [`sweep_expired`] every [`DEFAULT_SWEEP_INTERVAL`] until the task is cancelled.
pub async fn run(pool: PgPool) -> Result<(), SweepError> {
    run_with_interval(pool, DEFAULT_SWEEP_INTERVAL).await
}

/// Run [`sweep_expired`] on `interval`. `interval` must be between 10 and 30 seconds.
pub async fn run_with_interval(pool: PgPool, interval: Duration) -> Result<(), SweepError> {
    if interval < MIN_SWEEP_INTERVAL || interval > MAX_SWEEP_INTERVAL {
        return Err(SweepError::InvalidInterval { interval });
    }

    let mut ticker = tokio::time::interval(interval);
    loop {
        ticker.tick().await;
        if let Err(err) = sweep_expired(&pool).await {
            eprintln!("corkboard-sweeper: {err}");
        }
    }
}

/// Database crate the sweeper scans.
pub fn db_crate_version() -> &'static str {
    corkboard_db::version()
}

/// Returns the crate version from `Cargo.toml`.
pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

#[cfg(test)]
mod tests;
