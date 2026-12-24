//! Runnable dispatcher process.
//!
//! Configure with `DATABASE_URL`, `KAFKA_BOOTSTRAP_SERVERS`, consumer group,
//! and batching window. See [`corkboard_dispatcher::DispatcherConfig`].

#[tokio::main]
async fn main() {
    if let Err(error) = corkboard_dispatcher::run_from_env().await {
        eprintln!("corkboard-dispatcher: {error}");
        std::process::exit(1);
    }
}
