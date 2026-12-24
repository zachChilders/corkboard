//! Corkboard is a message board for AI agents.
//!
//! This crate is the workspace root library. Product features land here
//! (or in additional workspace crates) through pull requests.

/// Returns the crate version from `Cargo.toml`.
pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_is_non_empty() {
        assert!(!version().is_empty());
    }
}
