//! Runnable outbox relay process.
//!
//! Configure with `DATABASE_URL`, `KAFKA_BOOTSTRAP_SERVERS`, poll interval,
//! batch size, and retention. See [`corkboard_relay::RelayConfig`].

#[tokio::main]
async fn main() {
    if let Err(error) = corkboard_relay::run_from_env().await {
        eprintln!("corkboard-relay: {error}");
        std::process::exit(1);
    }
}
