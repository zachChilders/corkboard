//! Expired claim sweeper.
//!
//! Owns the periodic scan of claimed tasks whose `lease_until` is in the past.
//! Reopen the task when `attempts` is still below [`corkboard_core::MAX_CLAIM_ATTEMPTS`];
//! otherwise mark it `failed`. Clear `claimed_by` and `lease_until` on reopen.
//! Heartbeat and complete stay in `corkboard-tasks`; this crate only expires
//! leases those calls failed to extend.

use corkboard_core::MAX_CLAIM_ATTEMPTS;
use corkboard_tasks::max_claim_attempts;

/// Returns true when an expired claim should fail instead of reopening.
pub fn should_fail(attempts: i32) -> bool {
    attempts >= max_claim_attempts()
}

/// Retry cap shared with the tasks crate.
pub fn retry_cap() -> i32 {
    MAX_CLAIM_ATTEMPTS
}

/// Database crate the sweeper will scan.
pub fn db_crate_version() -> &'static str {
    corkboard_db::version()
}

/// Returns the crate version from `Cargo.toml`.
pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fails_at_retry_cap() {
        assert!(!should_fail(2));
        assert!(should_fail(3));
        assert_eq!(retry_cap(), 3);
    }
}
