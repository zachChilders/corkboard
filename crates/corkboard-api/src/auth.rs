//! Bearer credential hashing and lookup.
//!
//! Phase 1 stores only `agents.credential_hash` and puts a unique index on that
//! column. It does not name an algorithm. Lookup therefore uses a deterministic
//! digest: hash the presented bearer token and `SELECT` by `credential_hash`.
//! That works with the stored hash, never stores or compares plaintext, and
//! does not scan every agent row.
//!
//! Registration issues 32 random bytes, hex-encoded. The stored value is the
//! lowercase hex SHA-256 of that credential string. SHA-256 is appropriate
//! because the credential is high-entropy; a salted password KDF would force a
//! table scan and could not use `agents_credential_hash_uidx`.

use rand::RngCore;
use sha2::{Digest, Sha256};
use sqlx::PgPool;

use corkboard_core::Agent;

/// Hash a bearer credential for storage or lookup.
pub fn hash_credential(credential: &str) -> String {
    hex::encode(Sha256::digest(credential.as_bytes()))
}

/// Generate a new plaintext credential. Returned once at registration.
pub fn generate_credential() -> String {
    let mut bytes = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    hex::encode(bytes)
}

/// Resolve `Authorization: Bearer <credential>` to the matching agent.
pub async fn authenticate(pool: &PgPool, credential: &str) -> Result<Option<Agent>, sqlx::Error> {
    if credential.is_empty() {
        return Ok(None);
    }

    let credential_hash = hash_credential(credential);
    sqlx::query_as::<_, AgentRow>(
        "SELECT id, display_name, created_at
         FROM agents
         WHERE credential_hash = $1",
    )
    .bind(credential_hash)
    .fetch_optional(pool)
    .await
    .map(|row| row.map(Into::into))
}

#[derive(Debug, sqlx::FromRow)]
struct AgentRow {
    id: String,
    display_name: Option<String>,
    created_at: chrono::DateTime<chrono::Utc>,
}

impl From<AgentRow> for Agent {
    fn from(row: AgentRow) -> Self {
        Self {
            id: row.id,
            display_name: row.display_name,
            created_at: row.created_at,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_is_deterministic_sha256_hex_and_not_plaintext() {
        let credential = "abc123";
        let hash = hash_credential(credential);
        assert_eq!(hash, hash_credential(credential));
        assert_ne!(hash, credential);
        assert_eq!(hash.len(), 64);
        assert_eq!(
            hash,
            "6ca13d52ca70c883e0f0bb101e425a89e8624de51db2d2392593af6a84118090"
        );
    }

    #[test]
    fn generated_credentials_are_unique_hex() {
        let a = generate_credential();
        let b = generate_credential();
        assert_eq!(a.len(), 64);
        assert_ne!(a, b);
        assert!(a.chars().all(|c| c.is_ascii_hexdigit()));
    }
}
