//! Postgres connection setup and sqlx migrations.
//!
//! This crate owns the schema. Other crates open a pool through [`connect`] and
//! must not ship their own migrations. Query logic for posts, claims, and the
//! outbox belongs in the slice that implements that behavior.

use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;

/// Default local URL matching Docker Compose (`sslmode=disable` for sqlx).
pub const DEFAULT_DATABASE_URL: &str =
    "postgres://corkboard:corkboard@127.0.0.1:5432/corkboard?sslmode=disable";

/// Connect a pool using `DATABASE_URL`, or [`DEFAULT_DATABASE_URL`] when unset.
pub async fn connect_from_env() -> Result<PgPool, sqlx::Error> {
    let url = std::env::var("DATABASE_URL").unwrap_or_else(|_| DEFAULT_DATABASE_URL.to_owned());
    connect(&url).await
}

/// Connect a pool to `database_url`.
pub async fn connect(database_url: &str) -> Result<PgPool, sqlx::Error> {
    PgPoolOptions::new()
        .max_connections(5)
        .connect(database_url)
        .await
}

/// Apply embedded migrations from `crates/corkboard-db/migrations`.
pub async fn migrate(pool: &PgPool) -> Result<(), sqlx::migrate::MigrateError> {
    sqlx::migrate!("./migrations").run(pool).await
}

/// Returns the crate version from `Cargo.toml`.
pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

#[cfg(test)]
mod tests;
