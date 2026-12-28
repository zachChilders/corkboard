//! Task claims, heartbeats, completion, and failure.
//!
//! Owns `claim_task`, `heartbeat`, `record_usage`, `complete_task`, and
//! `fail_task`. The board API calls into this crate rather than issuing claim
//! SQL itself.
//!
//! `claim_task` can target a specific task id or pick the next open task,
//! optionally filtered by thread. Both paths use `SELECT ... FOR UPDATE SKIP
//! LOCKED`. Heartbeat, complete, and fail must match `id`, `status = 'claimed'`,
//! `claimed_by`, and `claim_version`. A mismatch is a stale or lost claim and
//! maps to HTTP 409.
//!
//! The sweeper crate reopens expired leases; this crate owns the claim-version
//! checks those updates must preserve.
//!
//! Complete `result` and fail `reason` are stored on the task row and on the
//! matching outbox event payload, in the same transaction as the state change.

mod error;
mod store;

use corkboard_core::{
    ClaimVersion, DEFAULT_LEASE_SECS, MAX_CLAIM_ATTEMPTS, Task, TaskId, ThreadId,
};
use serde::Serialize;
use serde_json::Value;
use sqlx::PgPool;

pub use error::TaskError;

/// How `claim_task` selects work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClaimTarget {
    /// Claim one specific open task.
    Task(TaskId),
    /// Claim the next open task, optionally limited to one thread.
    Next { thread_id: Option<ThreadId> },
}

impl ClaimTarget {
    /// Claim the next open task on any thread.
    pub fn next() -> Self {
        Self::Next { thread_id: None }
    }

    /// Claim the next open task on one thread.
    pub fn next_on_thread(thread_id: ThreadId) -> Self {
        Self::Next {
            thread_id: Some(thread_id),
        }
    }
}

/// Inputs for a heartbeat, usage, complete, or fail call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClaimGuard {
    pub task_id: TaskId,
    pub claim_version: ClaimVersion,
}

/// Claim a specific open task, or the next open task.
///
/// A successful claim sets `status = 'claimed'`, records `claimed_by`,
/// increments `claim_version` and `attempts`, and sets `lease_until`. The
/// matching `task_claimed` outbox row is written in the same transaction.
pub async fn claim_task(
    pool: &PgPool,
    agent_id: &str,
    target: ClaimTarget,
    lease_seconds: Option<i64>,
) -> Result<Task, TaskError> {
    store::claim_task(pool, agent_id, target, lease_seconds, None).await
}

/// Claim a task, considering only `allowed_threads`.
///
/// The board API uses this so an unfiltered `claim_task` cannot pick work
/// from a thread the caller is not granted. An empty slice claims nothing.
pub async fn claim_task_in_threads(
    pool: &PgPool,
    agent_id: &str,
    target: ClaimTarget,
    lease_seconds: Option<i64>,
    allowed_threads: &[ThreadId],
) -> Result<Task, TaskError> {
    store::claim_task(pool, agent_id, target, lease_seconds, Some(allowed_threads)).await
}

/// Extend the lease on a claimed task.
///
/// The update matches `id`, `status = 'claimed'`, `claimed_by`, and
/// `claim_version`. Zero updated rows is [`TaskError::LostClaim`].
pub async fn heartbeat(
    pool: &PgPool,
    agent_id: &str,
    guard: ClaimGuard,
    lease_seconds: Option<i64>,
) -> Result<Task, TaskError> {
    store::heartbeat(pool, agent_id, guard, lease_seconds).await
}

/// Extend every claim `agent_id` holds to at least the default lease from now.
///
/// For a harness that knows the agent is still running but not which tasks it
/// claimed. Longer leases are left alone. Unlike [`heartbeat`], this writes no
/// outbox row. Returns the number of claims held.
pub async fn renew_claims(pool: &PgPool, agent_id: &str) -> Result<u64, TaskError> {
    store::renew_claims(pool, agent_id).await
}

/// A claim an agent still holds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, sqlx::FromRow)]
pub struct HeldClaim {
    pub task_id: TaskId,
    /// Needed to complete or fail the task.
    pub claim_version: ClaimVersion,
}

/// Work left for one agent.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct UnfinishedWork {
    /// Open tasks on threads the agent is granted, oldest first.
    pub open: Vec<TaskId>,
    /// Tasks the agent has claimed and not finished.
    pub claimed: Vec<HeldClaim>,
}

impl UnfinishedWork {
    /// True when the agent has nothing to claim or finish.
    pub fn is_empty(&self) -> bool {
        self.open.is_empty() && self.claimed.is_empty()
    }
}

/// Tasks `agent_id` could claim or has yet to finish.
pub async fn unfinished_work(pool: &PgPool, agent_id: &str) -> Result<UnfinishedWork, TaskError> {
    store::unfinished_work(pool, agent_id).await
}

/// Record tokens spent on a claimed task.
///
/// The update matches `id`, `status = 'claimed'`, `claimed_by`, and
/// `claim_version`. `tokens` is added to `tokens_spent`. When `token_budget`
/// is set and the new total exceeds it, the task is marked `failed` with
/// reason [`corkboard_core::TOKEN_BUDGET_EXCEEDED_REASON`]. A null budget
/// records usage and leaves the claim in place. Zero updated rows is
/// [`TaskError::LostClaim`].
///
/// `idempotency_key` makes a retried report safe: the same key and token
/// count returns the current task without adding tokens again. Reusing the
/// key with a different count is [`TaskError::IdempotencyConflict`].
pub async fn record_usage(
    pool: &PgPool,
    agent_id: &str,
    guard: ClaimGuard,
    tokens: i32,
    idempotency_key: &str,
) -> Result<Task, TaskError> {
    store::record_usage(pool, agent_id, guard, tokens, idempotency_key).await
}

/// Mark a claimed task done.
///
/// `result` is stored on the task row and on the `task_completed` outbox
/// payload. Zero updated rows is [`TaskError::LostClaim`] and writes neither.
pub async fn complete_task(
    pool: &PgPool,
    agent_id: &str,
    guard: ClaimGuard,
    result: Option<Value>,
) -> Result<Task, TaskError> {
    store::complete_task(pool, agent_id, guard, result).await
}

/// Mark a claimed task failed.
///
/// `reason` is stored on the task row and on the `task_failed` outbox payload.
/// Zero updated rows is [`TaskError::LostClaim`] and writes neither.
pub async fn fail_task(
    pool: &PgPool,
    agent_id: &str,
    guard: ClaimGuard,
    reason: Option<String>,
) -> Result<Task, TaskError> {
    store::fail_task(pool, agent_id, guard, reason).await
}

/// Default lease used when the caller does not request one.
pub fn default_lease_secs() -> i64 {
    DEFAULT_LEASE_SECS
}

/// Retry cap enforced by the sweeper after expired claims.
pub fn max_claim_attempts() -> i32 {
    MAX_CLAIM_ATTEMPTS
}

/// Database crate the tasks slice will query.
pub fn db_crate_version() -> &'static str {
    corkboard_db::version()
}

/// Returns the crate version from `Cargo.toml`.
pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

#[cfg(test)]
mod tests;
