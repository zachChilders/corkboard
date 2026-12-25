//! Postgres connection setup and sqlx migrations.
//!
//! This crate owns the schema. Other crates open a pool through [`connect`] and
//! must not ship their own migrations. Query logic for posts, claims, and the
//! outbox belongs in the slice that implements that behavior.

use sqlx::postgres::PgPoolOptions;
use sqlx::{PgConnection, PgPool};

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

/// Append one transcript entry for `agent_id`.
///
/// `conn` must be inside a transaction. The advisory lock is held until it
/// ends, so `agent_output.id` values commit in order and a reader's cursor
/// cannot skip an entry.
pub async fn append_agent_output(
    conn: &mut PgConnection,
    agent_id: &str,
    kind: &str,
    body: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('agent_output', 0))")
        .execute(&mut *conn)
        .await?;
    sqlx::query("INSERT INTO agent_output (agent_id, kind, body) VALUES ($1, $2, $3)")
        .bind(agent_id)
        .bind(kind)
        .bind(body)
        .execute(&mut *conn)
        .await?;
    Ok(())
}

/// Returns the crate version from `Cargo.toml`.
pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

/// `DATABASE_URL` for tests.
///
/// Returns `None` when the variable is unset outside CI, so local runs can
/// skip database cases. When `CI` is set, a missing `DATABASE_URL` panics so
/// CI cannot pass by skipping those tests.
pub fn database_url_for_tests() -> Option<String> {
    match std::env::var("DATABASE_URL") {
        Ok(url) if !url.trim().is_empty() => Some(url),
        _ => {
            if ci_is_set() {
                panic!("DATABASE_URL must be set when CI is set");
            }
            None
        }
    }
}

fn ci_is_set() -> bool {
    std::env::var("CI").ok().is_some_and(|value| {
        let value = value.trim();
        !value.is_empty() && value != "0" && !value.eq_ignore_ascii_case("false")
    })
}

#[cfg(test)]
mod tests;
