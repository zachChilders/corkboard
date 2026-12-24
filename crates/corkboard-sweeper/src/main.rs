//! Runnable expired-claim sweeper process.
//!
//! Configure with `DATABASE_URL` and `CORKBOARD_SWEEP_INTERVAL_SECS`.
//! See [`corkboard_sweeper::SweeperConfig`].

#[tokio::main]
async fn main() {
    if let Err(error) = corkboard_sweeper::run_from_env().await {
        eprintln!("corkboard-sweeper: {error}");
        std::process::exit(1);
    }
}
