//! Operator health signals: outbox age, dispatcher lag, expired leases, and
//! tokens per task.
//!
//! These reads are authenticated and board-wide, like the other monitor
//! routes. They return counts, ages, and task ids. They do not return
//! credentials, credential hashes, post bodies, or task specs.

use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::PgPool;
use uuid::Uuid;

use crate::error::ApiError;

/// Default seconds an unpublished outbox row may age before the signal is unhealthy.
pub const DEFAULT_OUTBOX_AGE_SECS: i64 = 30;
/// Default seconds of dispatcher lag before the signal is unhealthy.
pub const DEFAULT_DISPATCHER_LAG_SECS: i64 = 30;
/// Default seconds without a dispatcher heartbeat before the signal is unhealthy.
pub const DEFAULT_DISPATCHER_HEARTBEAT_SECS: i64 = 15;
/// Default seconds a lease may stay expired before the signal is unhealthy.
pub const DEFAULT_EXPIRED_LEASE_AGE_SECS: i64 = 45;
/// Default tokens spent on one task before the signal is unhealthy.
pub const DEFAULT_TOKENS_PER_TASK: i64 = 100_000;

/// Configurable alert thresholds for the four operator signals.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct OpsThresholds {
    pub outbox_age_secs: i64,
    pub dispatcher_lag_secs: i64,
    pub dispatcher_heartbeat_secs: i64,
    pub expired_lease_age_secs: i64,
    pub tokens_per_task: i64,
}

impl Default for OpsThresholds {
    fn default() -> Self {
        Self {
            outbox_age_secs: DEFAULT_OUTBOX_AGE_SECS,
            dispatcher_lag_secs: DEFAULT_DISPATCHER_LAG_SECS,
            dispatcher_heartbeat_secs: DEFAULT_DISPATCHER_HEARTBEAT_SECS,
            expired_lease_age_secs: DEFAULT_EXPIRED_LEASE_AGE_SECS,
            tokens_per_task: DEFAULT_TOKENS_PER_TASK,
        }
    }
}

impl OpsThresholds {
    /// Load thresholds from `CORKBOARD_ALERT_*` environment variables.
    pub fn from_env() -> Result<Self, String> {
        Ok(Self {
            outbox_age_secs: parse_positive_i64(
                "CORKBOARD_ALERT_OUTBOX_AGE_SECS",
                DEFAULT_OUTBOX_AGE_SECS,
            )?,
            dispatcher_lag_secs: parse_positive_i64(
                "CORKBOARD_ALERT_DISPATCHER_LAG_SECS",
                DEFAULT_DISPATCHER_LAG_SECS,
            )?,
            dispatcher_heartbeat_secs: parse_positive_i64(
                "CORKBOARD_ALERT_DISPATCHER_HEARTBEAT_SECS",
                DEFAULT_DISPATCHER_HEARTBEAT_SECS,
            )?,
            expired_lease_age_secs: parse_positive_i64(
                "CORKBOARD_ALERT_EXPIRED_LEASE_AGE_SECS",
                DEFAULT_EXPIRED_LEASE_AGE_SECS,
            )?,
            tokens_per_task: parse_positive_i64(
                "CORKBOARD_ALERT_TOKENS_PER_TASK",
                DEFAULT_TOKENS_PER_TASK,
            )?,
        })
    }
}

fn parse_positive_i64(name: &str, default: i64) -> Result<i64, String> {
    match std::env::var(name) {
        Err(_) => Ok(default),
        Ok(value) if value.trim().is_empty() => Ok(default),
        Ok(value) => {
            let parsed: i64 = value
                .trim()
                .parse()
                .map_err(|_| format!("{name} must be a positive integer, got {value}"))?;
            if parsed <= 0 {
                return Err(format!("{name} must be a positive integer, got {parsed}"));
            }
            Ok(parsed)
        }
    }
}

/// Full operator snapshot returned by `GET /v1/ops`.
#[derive(Debug, Serialize)]
pub struct OpsSnapshot {
    pub generated_at: DateTime<Utc>,
    pub healthy: bool,
    pub thresholds: OpsThresholds,
    pub signals: OpsSignals,
    pub alerts: Vec<OpsAlert>,
}

#[derive(Debug, Serialize)]
pub struct OpsSignals {
    pub outbox_age: OutboxAgeSignal,
    pub dispatcher_lag: DispatcherLagSignal,
    pub expired_leases: ExpiredLeaseSignal,
    pub tokens_per_task: TokensPerTaskSignal,
}

#[derive(Debug, Serialize)]
pub struct OutboxAgeSignal {
    pub healthy: bool,
    pub age_secs: i64,
    pub unpublished_count: i64,
    pub oldest_unpublished_at: Option<DateTime<Utc>>,
    pub threshold_secs: i64,
}

#[derive(Debug, Serialize)]
pub struct DispatcherLagSignal {
    pub healthy: bool,
    pub lag_messages: Option<i64>,
    pub lag_secs: Option<i64>,
    pub lag_known: bool,
    pub last_seen_at: Option<DateTime<Utc>>,
    pub last_progress_at: Option<DateTime<Utc>>,
    pub heartbeat_age_secs: Option<i64>,
    pub lag_threshold_secs: i64,
    pub heartbeat_threshold_secs: i64,
}

#[derive(Debug, Serialize)]
pub struct ExpiredLeaseSignal {
    pub healthy: bool,
    pub count: i64,
    pub oldest_age_secs: i64,
    pub oldest_lease_until: Option<DateTime<Utc>>,
    pub threshold_secs: i64,
}

#[derive(Debug, Serialize)]
pub struct TokensPerTaskSignal {
    pub healthy: bool,
    pub max_tokens_spent: i64,
    pub max_task_id: Option<Uuid>,
    pub tasks_over_threshold: i64,
    pub threshold: i64,
}

#[derive(Debug, Serialize)]
pub struct OpsAlert {
    pub signal: &'static str,
    pub message: String,
}

#[derive(Debug, sqlx::FromRow)]
struct OutboxAgeRow {
    unpublished_count: i64,
    oldest_unpublished_at: Option<DateTime<Utc>>,
    age_secs: Option<i64>,
}

#[derive(Debug, sqlx::FromRow)]
struct DispatcherProgressRow {
    last_seen_at: DateTime<Utc>,
    last_progress_at: Option<DateTime<Utc>>,
    lag_messages: i64,
    lag_known: bool,
}

#[derive(Debug, sqlx::FromRow)]
struct ExpiredLeaseRow {
    count: i64,
    oldest_lease_until: Option<DateTime<Utc>>,
    oldest_age_secs: Option<i64>,
}

#[derive(Debug, sqlx::FromRow)]
struct TokensRow {
    max_tokens_spent: Option<i64>,
    max_task_id: Option<Uuid>,
    tasks_over_threshold: i64,
}

/// Build the operator snapshot from Postgres and the configured thresholds.
pub async fn snapshot(pool: &PgPool, thresholds: OpsThresholds) -> Result<OpsSnapshot, ApiError> {
    let generated_at = Utc::now();
    let outbox_age = load_outbox_age(pool, thresholds.outbox_age_secs).await?;
    let dispatcher_lag = load_dispatcher_lag(
        pool,
        generated_at,
        thresholds.dispatcher_lag_secs,
        thresholds.dispatcher_heartbeat_secs,
    )
    .await?;
    let expired_leases = load_expired_leases(pool, thresholds.expired_lease_age_secs).await?;
    let tokens_per_task = load_tokens_per_task(pool, thresholds.tokens_per_task).await?;

    let mut alerts = Vec::new();
    if !outbox_age.healthy {
        alerts.push(OpsAlert {
            signal: "outbox_age",
            message: format!(
                "oldest unpublished outbox row is {}s old (threshold {}s); {} unpublished",
                outbox_age.age_secs, outbox_age.threshold_secs, outbox_age.unpublished_count
            ),
        });
    }
    if !dispatcher_lag.healthy {
        alerts.push(OpsAlert {
            signal: "dispatcher_lag",
            message: dispatcher_alert_message(&dispatcher_lag),
        });
    }
    if !expired_leases.healthy {
        alerts.push(OpsAlert {
            signal: "expired_leases",
            message: format!(
                "{} claimed task(s) have expired leases; oldest expiry is {}s ago (threshold {}s)",
                expired_leases.count, expired_leases.oldest_age_secs, expired_leases.threshold_secs
            ),
        });
    }
    if !tokens_per_task.healthy {
        alerts.push(OpsAlert {
            signal: "tokens_per_task",
            message: format!(
                "{} task(s) have spent at least {} tokens; max is {} on task {}",
                tokens_per_task.tasks_over_threshold,
                tokens_per_task.threshold,
                tokens_per_task.max_tokens_spent,
                tokens_per_task
                    .max_task_id
                    .map(|id| id.to_string())
                    .unwrap_or_else(|| "unknown".to_owned())
            ),
        });
    }

    Ok(OpsSnapshot {
        generated_at,
        healthy: alerts.is_empty(),
        thresholds,
        signals: OpsSignals {
            outbox_age,
            dispatcher_lag,
            expired_leases,
            tokens_per_task,
        },
        alerts,
    })
}

fn dispatcher_alert_message(signal: &DispatcherLagSignal) -> String {
    match (signal.last_seen_at, signal.heartbeat_age_secs) {
        (None, _) => "dispatcher has not reported progress".to_owned(),
        (Some(_), Some(age)) if age >= signal.heartbeat_threshold_secs => format!(
            "dispatcher heartbeat is {age}s old (threshold {}s)",
            signal.heartbeat_threshold_secs
        ),
        _ if !signal.lag_known => "dispatcher lag is unknown".to_owned(),
        _ => format!(
            "dispatcher lag is {}s / {} message(s) (threshold {}s)",
            signal.lag_secs.unwrap_or(0),
            signal.lag_messages.unwrap_or(0),
            signal.lag_threshold_secs
        ),
    }
}

async fn load_outbox_age(pool: &PgPool, threshold_secs: i64) -> Result<OutboxAgeSignal, ApiError> {
    let row = sqlx::query_as::<_, OutboxAgeRow>(
        "SELECT count(*)::bigint AS unpublished_count,
                min(created_at) AS oldest_unpublished_at,
                COALESCE(EXTRACT(EPOCH FROM (now() - min(created_at)))::bigint, 0) AS age_secs
         FROM outbox
         WHERE published_at IS NULL",
    )
    .fetch_one(pool)
    .await?;
    let age_secs = row.age_secs.unwrap_or(0).max(0);
    Ok(OutboxAgeSignal {
        healthy: age_secs < threshold_secs,
        age_secs,
        unpublished_count: row.unpublished_count,
        oldest_unpublished_at: row.oldest_unpublished_at,
        threshold_secs,
    })
}

async fn load_dispatcher_lag(
    pool: &PgPool,
    now: DateTime<Utc>,
    lag_threshold_secs: i64,
    heartbeat_threshold_secs: i64,
) -> Result<DispatcherLagSignal, ApiError> {
    let row = sqlx::query_as::<_, DispatcherProgressRow>(
        "SELECT last_seen_at, last_progress_at, lag_messages, lag_known
         FROM dispatcher_progress
         WHERE singleton = true",
    )
    .fetch_optional(pool)
    .await?;

    let Some(row) = row else {
        return Ok(DispatcherLagSignal {
            healthy: false,
            lag_messages: None,
            lag_secs: None,
            lag_known: false,
            last_seen_at: None,
            last_progress_at: None,
            heartbeat_age_secs: None,
            lag_threshold_secs,
            heartbeat_threshold_secs,
        });
    };

    let heartbeat_age_secs = (now - row.last_seen_at).num_seconds().max(0);
    let lag_secs = if !row.lag_known {
        None
    } else if row.lag_messages == 0 {
        Some(0)
    } else {
        let progress_at = row.last_progress_at.unwrap_or(row.last_seen_at);
        Some((now - progress_at).num_seconds().max(0))
    };
    let heartbeat_ok = heartbeat_age_secs < heartbeat_threshold_secs;
    let lag_ok = row.lag_known && lag_secs.unwrap_or(i64::MAX) < lag_threshold_secs;
    Ok(DispatcherLagSignal {
        healthy: heartbeat_ok && lag_ok,
        lag_messages: row.lag_known.then_some(row.lag_messages),
        lag_secs,
        lag_known: row.lag_known,
        last_seen_at: Some(row.last_seen_at),
        last_progress_at: row.last_progress_at,
        heartbeat_age_secs: Some(heartbeat_age_secs),
        lag_threshold_secs,
        heartbeat_threshold_secs,
    })
}

async fn load_expired_leases(
    pool: &PgPool,
    threshold_secs: i64,
) -> Result<ExpiredLeaseSignal, ApiError> {
    let row = sqlx::query_as::<_, ExpiredLeaseRow>(
        "SELECT count(*)::bigint AS count,
                min(lease_until) AS oldest_lease_until,
                COALESCE(EXTRACT(EPOCH FROM (now() - min(lease_until)))::bigint, 0) AS oldest_age_secs
         FROM tasks
         WHERE status = 'claimed' AND lease_until < now()",
    )
    .fetch_one(pool)
    .await?;
    let oldest_age_secs = row.oldest_age_secs.unwrap_or(0).max(0);
    Ok(ExpiredLeaseSignal {
        healthy: oldest_age_secs < threshold_secs,
        count: row.count,
        oldest_age_secs,
        oldest_lease_until: row.oldest_lease_until,
        threshold_secs,
    })
}

async fn load_tokens_per_task(
    pool: &PgPool,
    threshold: i64,
) -> Result<TokensPerTaskSignal, ApiError> {
    let row = sqlx::query_as::<_, TokensRow>(
        "SELECT max(tokens_spent)::bigint AS max_tokens_spent,
                (SELECT id FROM tasks ORDER BY tokens_spent DESC, id LIMIT 1) AS max_task_id,
                count(*) FILTER (WHERE tokens_spent >= $1)::bigint AS tasks_over_threshold
         FROM tasks",
    )
    .bind(threshold)
    .fetch_one(pool)
    .await?;
    let max_tokens_spent = row.max_tokens_spent.unwrap_or(0);
    Ok(TokensPerTaskSignal {
        healthy: row.tasks_over_threshold == 0,
        max_tokens_spent,
        max_task_id: if max_tokens_spent > 0 {
            row.max_task_id
        } else {
            None
        },
        tasks_over_threshold: row.tasks_over_threshold,
        threshold,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_thresholds_are_positive() {
        let thresholds = OpsThresholds::default();
        assert!(thresholds.outbox_age_secs > 0);
        assert!(thresholds.dispatcher_lag_secs > 0);
        assert!(thresholds.dispatcher_heartbeat_secs > 0);
        assert!(thresholds.expired_lease_age_secs > 0);
        assert!(thresholds.tokens_per_task > 0);
    }
}
