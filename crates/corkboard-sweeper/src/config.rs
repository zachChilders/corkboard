//! Environment configuration for the sweeper process.

use std::time::Duration;

use crate::error::SweepError;
use crate::{DEFAULT_SWEEP_INTERVAL, MAX_SWEEP_INTERVAL, MIN_SWEEP_INTERVAL};

/// Environment variable that sets the delay between sweep passes, in seconds.
pub const SWEEP_INTERVAL_ENV: &str = "CORKBOARD_SWEEP_INTERVAL_SECS";

/// Runtime settings loaded from the environment.
#[derive(Debug, Clone)]
pub struct SweeperConfig {
    /// Postgres URL. Required (`DATABASE_URL`).
    pub database_url: String,
    /// Delay between sweep passes. Must be between 10 and 30 seconds.
    pub interval: Duration,
}

impl SweeperConfig {
    /// Load configuration from environment variables.
    ///
    /// | Variable | Default |
    /// | --- | --- |
    /// | `DATABASE_URL` | required |
    /// | [`SWEEP_INTERVAL_ENV`] | 15 |
    pub fn from_env() -> Result<Self, SweepError> {
        Self::from_vars(|name| std::env::var(name).ok())
    }

    /// Load configuration from an arbitrary variable lookup.
    ///
    /// Tests use this so they do not mutate process environment.
    pub fn from_vars(mut var: impl FnMut(&str) -> Option<String>) -> Result<Self, SweepError> {
        let database_url = var("DATABASE_URL").ok_or_else(|| {
            SweepError::Config("DATABASE_URL is required to run the sweeper".to_owned())
        })?;
        if database_url.is_empty() {
            return Err(SweepError::Config(
                "DATABASE_URL must not be empty".to_owned(),
            ));
        }

        Ok(Self {
            database_url,
            interval: interval_from_vars(&mut var)?,
        })
    }
}

/// Read [`SWEEP_INTERVAL_ENV`], or [`DEFAULT_SWEEP_INTERVAL`] when unset.
pub fn interval_from_env() -> Result<Duration, SweepError> {
    interval_from_vars(&mut |name| std::env::var(name).ok())
}

/// Read the sweep interval from an arbitrary variable lookup.
pub fn interval_from_vars(
    var: &mut impl FnMut(&str) -> Option<String>,
) -> Result<Duration, SweepError> {
    match var(SWEEP_INTERVAL_ENV) {
        None => Ok(DEFAULT_SWEEP_INTERVAL),
        Some(value) if value.is_empty() => Ok(DEFAULT_SWEEP_INTERVAL),
        Some(value) => {
            let secs: u64 = value.parse().map_err(|_| {
                SweepError::Config(format!(
                    "{SWEEP_INTERVAL_ENV} must be an unsigned integer number of seconds"
                ))
            })?;
            let interval = Duration::from_secs(secs);
            validate_interval(interval)?;
            Ok(interval)
        }
    }
}

/// Reject intervals outside the 10 to 30 second window.
pub fn validate_interval(interval: Duration) -> Result<(), SweepError> {
    if interval < MIN_SWEEP_INTERVAL || interval > MAX_SWEEP_INTERVAL {
        return Err(SweepError::InvalidInterval { interval });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lookup<'a>(pairs: &'a [(&'a str, &'a str)]) -> impl FnMut(&str) -> Option<String> + 'a {
        move |name| {
            pairs
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| (*value).to_owned())
        }
    }

    #[test]
    fn default_interval_is_fifteen_seconds() {
        let mut vars = lookup(&[("DATABASE_URL", "postgres://example")]);
        let interval = interval_from_vars(&mut vars).expect("default interval");
        assert_eq!(interval, DEFAULT_SWEEP_INTERVAL);
        assert_eq!(interval.as_secs(), 15);
    }

    #[test]
    fn interval_accepts_window_bounds() {
        for secs in ["10", "30"] {
            let pairs = [
                ("DATABASE_URL", "postgres://example"),
                (SWEEP_INTERVAL_ENV, secs),
            ];
            let mut vars = lookup(&pairs);
            let interval = interval_from_vars(&mut vars).expect("bound is valid");
            assert_eq!(interval.as_secs().to_string(), secs);
        }
    }

    #[test]
    fn interval_rejects_outside_window() {
        for secs in ["9", "31", "0"] {
            let pairs = [
                ("DATABASE_URL", "postgres://example"),
                (SWEEP_INTERVAL_ENV, secs),
            ];
            let mut vars = lookup(&pairs);
            let error = interval_from_vars(&mut vars).expect_err("outside window");
            assert!(matches!(error, SweepError::InvalidInterval { .. }));
        }
    }

    #[test]
    fn from_vars_requires_database_url() {
        let error = SweeperConfig::from_vars(|_| None).expect_err("DATABASE_URL required");
        assert!(matches!(error, SweepError::Config(_)));
    }
}
