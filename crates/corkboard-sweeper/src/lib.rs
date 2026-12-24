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
//!
//! # Process
//!
//! [`run_from_env`] connects, migrates, and calls [`sweep_expired`] on
//! [`SweeperConfig::interval`] until Ctrl-C. The first pass runs immediately,
//! then the loop waits for the configured interval. A failed pass is logged
//! and the loop continues. [`run_until`] is the same loop with an explicit
//! shutdown future so tests can stop it cleanly.

mod config;
mod error;
mod store;

use std::future::Future;
use std::time::Duration;

use corkboard_core::MAX_CLAIM_ATTEMPTS;
use sqlx::PgPool;

pub use config::{
    SWEEP_INTERVAL_ENV, SweeperConfig, interval_from_env, interval_from_vars, validate_interval,
};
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

/// Run [`sweep_expired`] every [`DEFAULT_SWEEP_INTERVAL`] until Ctrl-C.
pub async fn run(pool: PgPool) -> Result<(), SweepError> {
    run_with_interval(pool, DEFAULT_SWEEP_INTERVAL).await
}

/// Run [`sweep_expired`] on `interval` until Ctrl-C.
///
/// `interval` must be between 10 and 30 seconds.
pub async fn run_with_interval(pool: PgPool, interval: Duration) -> Result<(), SweepError> {
    run_until(pool, interval, shutdown_signal()).await
}

/// Run [`sweep_expired`] on `interval` until `shutdown` completes.
///
/// The first sweep runs immediately. Later sweeps wait `interval`. A failed
/// sweep is logged and the loop continues. Completing `shutdown` returns
/// `Ok(())` without starting another pass.
pub async fn run_until<F>(pool: PgPool, interval: Duration, shutdown: F) -> Result<(), SweepError>
where
    F: Future<Output = ()> + Send,
{
    validate_interval(interval)?;
    run_loop(
        interval,
        || {
            let pool = pool.clone();
            async move { sweep_expired(&pool).await }
        },
        shutdown,
    )
    .await
}

/// Connect, migrate, and sweep until Ctrl-C.
pub async fn run_from_env() -> Result<(), SweepError> {
    let config = SweeperConfig::from_env()?;
    let pool = corkboard_db::connect(&config.database_url).await?;
    corkboard_db::migrate(&pool)
        .await
        .map_err(|error| SweepError::Config(format!("apply migrations: {error}")))?;
    eprintln!(
        "corkboard-sweeper sweeping every {}s",
        config.interval.as_secs()
    );
    run_with_interval(pool, config.interval).await
}

async fn run_loop<S, Fut, F>(
    interval: Duration,
    mut sweep: S,
    shutdown: F,
) -> Result<(), SweepError>
where
    S: FnMut() -> Fut,
    Fut: Future<Output = Result<SweepReport, SweepError>>,
    F: Future<Output = ()> + Send,
{
    let mut ticker = tokio::time::interval(interval);
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            _ = &mut shutdown => {
                eprintln!("corkboard-sweeper: shutting down");
                return Ok(());
            }
            _ = ticker.tick() => {
                if let Err(err) = sweep().await {
                    eprintln!("corkboard-sweeper: {err}");
                }
            }
        }
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("install SIGTERM handler");
        tokio::select! {
            _ = ctrl_c => {}
            _ = terminate.recv() => {}
        }
    }

    #[cfg(not(unix))]
    {
        ctrl_c.await;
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
