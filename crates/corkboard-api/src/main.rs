//! Board API process. The `corkboard` server binary is wired separately.

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    corkboard_api::run_from_env().await
}
