//! Postgres implementation of claim, heartbeat, usage, complete, and fail.

use chrono::{DateTime, Utc};
use corkboard_core::{
    AgentId, ClaimVersion, DEFAULT_LEASE_SECS, EventType, MAX_LEASE_SECS,
    TOKEN_BUDGET_EXCEEDED_REASON, Task, TaskId, TaskStatus, ThreadId,
};
use serde_json::{Value, json};
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::error::TaskError;
use crate::{ClaimGuard, ClaimTarget, HeldClaim, UnfinishedWork};

const TASK_COLUMNS: &str = "id, thread_id, status, spec, claimed_by, claim_version, \
     lease_until, attempts, token_budget, tokens_spent, result, reason, created_at, updated_at";

#[derive(Debug, sqlx::FromRow)]
struct TaskRow {
    id: TaskId,
    thread_id: ThreadId,
    status: String,
    spec: Value,
    claimed_by: Option<AgentId>,
    claim_version: ClaimVersion,
    lease_until: Option<DateTime<Utc>>,
    attempts: i32,
    token_budget: Option<i32>,
    tokens_spent: i32,
    result: Option<Value>,
    reason: Option<String>,
    created_at: DateTime<Utc>,
    updated_at: DateTime<Utc>,
}

impl TaskRow {
    fn into_task(self) -> Result<Task, TaskError> {
        let status = match self.status.as_str() {
            "open" => TaskStatus::Open,
            "claimed" => TaskStatus::Claimed,
            "done" => TaskStatus::Done,
            "failed" => TaskStatus::Failed,
            other => {
                return Err(TaskError::Database(sqlx::Error::Decode(
                    format!("unknown task status {other}").into(),
                )));
            }
        };
        Ok(Task {
            id: self.id,
            thread_id: self.thread_id,
            status,
            spec: self.spec,
            claimed_by: self.claimed_by,
            claim_version: self.claim_version,
            lease_until: self.lease_until,
            attempts: self.attempts,
            token_budget: self.token_budget,
            tokens_spent: self.tokens_spent,
            result: self.result,
            reason: self.reason,
            created_at: self.created_at,
            updated_at: self.updated_at,
        })
    }
}

pub(crate) async fn claim_task(
    pool: &PgPool,
    agent_id: &str,
    target: ClaimTarget,
    lease_seconds: Option<i64>,
    allowed_threads: Option<&[ThreadId]>,
) -> Result<Task, TaskError> {
    let agent_id = require_agent_id(agent_id)?;
    let lease_seconds = resolve_lease_seconds(lease_seconds)?;

    let mut tx = pool.begin().await?;
    let locked_id = lock_claimable_task(&mut tx, target, allowed_threads).await?;
    let Some(task_id) = locked_id else {
        return Err(claim_miss(&mut tx, target).await?);
    };

    let row = sqlx::query_as::<_, TaskRow>(&format!(
        "UPDATE tasks
         SET status = 'claimed',
             claimed_by = $2,
             claim_version = claim_version + 1,
             lease_until = now() + ($3 * interval '1 second'),
             attempts = attempts + 1,
             updated_at = now()
         WHERE id = $1 AND status = 'open'
         RETURNING {TASK_COLUMNS}"
    ))
    .bind(task_id)
    .bind(agent_id)
    .bind(lease_seconds)
    .fetch_optional(&mut *tx)
    .await?;

    let Some(row) = row else {
        return Err(claim_miss(&mut tx, target).await?);
    };
    let task = row.into_task()?;
    insert_outbox(
        &mut tx,
        &task,
        EventType::TaskClaimed,
        json!({
            "task_id": task.id,
            "thread_id": task.thread_id,
            "claimed_by": task.claimed_by,
            "claim_version": task.claim_version,
            "lease_until": task.lease_until,
            "attempts": task.attempts,
            "status": task.status.as_str(),
        }),
    )
    .await?;
    tx.commit().await?;
    Ok(task)
}

pub(crate) async fn heartbeat(
    pool: &PgPool,
    agent_id: &str,
    guard: ClaimGuard,
    lease_seconds: Option<i64>,
) -> Result<Task, TaskError> {
    let agent_id = require_agent_id(agent_id)?;
    let lease_seconds = resolve_lease_seconds(lease_seconds)?;

    let mut tx = pool.begin().await?;
    let row = sqlx::query_as::<_, TaskRow>(&format!(
        "UPDATE tasks
         SET lease_until = now() + ($4 * interval '1 second'),
             updated_at = now()
         WHERE id = $1
           AND status = 'claimed'
           AND claimed_by = $2
           AND claim_version = $3
         RETURNING {TASK_COLUMNS}"
    ))
    .bind(guard.task_id)
    .bind(agent_id)
    .bind(guard.claim_version)
    .bind(lease_seconds)
    .fetch_optional(&mut *tx)
    .await?;

    finish_guarded_update(tx, guard.task_id, row, EventType::TaskHeartbeat, |task| {
        json!({
            "task_id": task.id,
            "thread_id": task.thread_id,
            "claimed_by": task.claimed_by,
            "claim_version": task.claim_version,
            "lease_until": task.lease_until,
            "status": task.status.as_str(),
        })
    })
    .await
}

pub(crate) async fn renew_claims(pool: &PgPool, agent_id: &str) -> Result<u64, TaskError> {
    let agent_id = require_agent_id(agent_id)?;
    let result = sqlx::query(
        "UPDATE tasks
         SET lease_until = GREATEST(lease_until, now() + ($2 * interval '1 second'))
         WHERE status = 'claimed' AND claimed_by = $1",
    )
    .bind(agent_id)
    .bind(DEFAULT_LEASE_SECS)
    .execute(pool)
    .await?;
    Ok(result.rows_affected())
}

pub(crate) async fn unfinished_work(
    pool: &PgPool,
    agent_id: &str,
) -> Result<UnfinishedWork, TaskError> {
    let agent_id = require_agent_id(agent_id)?;
    let open = sqlx::query_scalar(
        "SELECT t.id
         FROM tasks t
         JOIN thread_grants g ON g.thread_id = t.thread_id AND g.agent_id = $1
         WHERE t.status = 'open'
         ORDER BY t.created_at, t.id",
    )
    .bind(agent_id)
    .fetch_all(pool)
    .await?;
    let claimed = sqlx::query_as::<_, HeldClaim>(
        "SELECT id AS task_id, claim_version
         FROM tasks
         WHERE status = 'claimed' AND claimed_by = $1
         ORDER BY created_at, id",
    )
    .bind(agent_id)
    .fetch_all(pool)
    .await?;
    Ok(UnfinishedWork { open, claimed })
}

pub(crate) async fn record_usage(
    pool: &PgPool,
    agent_id: &str,
    guard: ClaimGuard,
    tokens: i32,
    idempotency_key: &str,
) -> Result<Task, TaskError> {
    let agent_id = require_agent_id(agent_id)?;
    if tokens < 1 {
        return Err(TaskError::InvalidTokens { tokens });
    }
    let idempotency_key = idempotency_key.trim();
    if idempotency_key.is_empty() {
        return Err(TaskError::InvalidIdempotencyKey);
    }

    let mut tx = pool.begin().await?;
    let locked = sqlx::query_as::<_, TaskRow>(&format!(
        "SELECT {TASK_COLUMNS}
         FROM tasks
         WHERE id = $1
         FOR UPDATE"
    ))
    .bind(guard.task_id)
    .fetch_optional(&mut *tx)
    .await?;

    let Some(current) = locked else {
        tx.rollback().await?;
        return Err(TaskError::NotFound {
            task_id: guard.task_id,
        });
    };

    let prior: Option<(i32,)> = sqlx::query_as(
        "SELECT tokens FROM task_usage_reports
         WHERE task_id = $1 AND idempotency_key = $2",
    )
    .bind(guard.task_id)
    .bind(idempotency_key)
    .fetch_optional(&mut *tx)
    .await?;
    if let Some((stored_tokens,)) = prior {
        tx.rollback().await?;
        if stored_tokens != tokens {
            return Err(TaskError::IdempotencyConflict {
                idempotency_key: idempotency_key.to_owned(),
            });
        }
        // Replay of a successful report. Return the current row even if the
        // original report later failed the claim (for example by exceeding
        // the token budget).
        return current.into_task();
    }

    if current.status != "claimed"
        || current.claimed_by.as_deref() != Some(agent_id)
        || current.claim_version != guard.claim_version
    {
        tx.rollback().await?;
        return Err(TaskError::LostClaim {
            task_id: guard.task_id,
        });
    }

    let Some(tokens_spent) = current.tokens_spent.checked_add(tokens) else {
        tx.rollback().await?;
        return Err(TaskError::TokenOverflow);
    };

    let exceeds_budget = current
        .token_budget
        .is_some_and(|budget| tokens_spent > budget);

    let row = if exceeds_budget {
        sqlx::query_as::<_, TaskRow>(&format!(
            "UPDATE tasks
             SET tokens_spent = $2,
                 status = 'failed',
                 reason = $3,
                 updated_at = now()
             WHERE id = $1
             RETURNING {TASK_COLUMNS}"
        ))
        .bind(guard.task_id)
        .bind(tokens_spent)
        .bind(TOKEN_BUDGET_EXCEEDED_REASON)
        .fetch_one(&mut *tx)
        .await?
    } else {
        sqlx::query_as::<_, TaskRow>(&format!(
            "UPDATE tasks
             SET tokens_spent = $2,
                 updated_at = now()
             WHERE id = $1
             RETURNING {TASK_COLUMNS}"
        ))
        .bind(guard.task_id)
        .bind(tokens_spent)
        .fetch_one(&mut *tx)
        .await?
    };

    sqlx::query(
        "INSERT INTO task_usage_reports (task_id, idempotency_key, tokens)
         VALUES ($1, $2, $3)",
    )
    .bind(guard.task_id)
    .bind(idempotency_key)
    .bind(tokens)
    .execute(&mut *tx)
    .await?;

    let task = row.into_task()?;
    if exceeds_budget {
        insert_outbox(
            &mut tx,
            &task,
            EventType::TaskFailed,
            json!({
                "task_id": task.id,
                "thread_id": task.thread_id,
                "claimed_by": task.claimed_by,
                "claim_version": task.claim_version,
                "status": task.status.as_str(),
                "reason": TOKEN_BUDGET_EXCEEDED_REASON,
                "token_budget": task.token_budget,
                "tokens_spent": task.tokens_spent,
            }),
        )
        .await?;
    }
    tx.commit().await?;
    Ok(task)
}

pub(crate) async fn complete_task(
    pool: &PgPool,
    agent_id: &str,
    guard: ClaimGuard,
    result: Option<Value>,
) -> Result<Task, TaskError> {
    finish_claim(pool, agent_id, guard, FinishClaim::complete(result)).await
}

pub(crate) async fn fail_task(
    pool: &PgPool,
    agent_id: &str,
    guard: ClaimGuard,
    reason: Option<String>,
) -> Result<Task, TaskError> {
    finish_claim(pool, agent_id, guard, FinishClaim::fail(reason)).await
}

struct FinishClaim {
    status: &'static str,
    event_type: EventType,
    result: Option<Value>,
    reason: Option<String>,
}

impl FinishClaim {
    fn complete(result: Option<Value>) -> Self {
        Self {
            status: "done",
            event_type: EventType::TaskCompleted,
            result,
            reason: None,
        }
    }

    fn fail(reason: Option<String>) -> Self {
        Self {
            status: "failed",
            event_type: EventType::TaskFailed,
            result: None,
            reason,
        }
    }
}

async fn finish_claim(
    pool: &PgPool,
    agent_id: &str,
    guard: ClaimGuard,
    finish: FinishClaim,
) -> Result<Task, TaskError> {
    let agent_id = require_agent_id(agent_id)?;
    let mut tx = pool.begin().await?;
    let row = sqlx::query_as::<_, TaskRow>(&format!(
        "UPDATE tasks
         SET status = $4,
             result = $5,
             reason = $6,
             updated_at = now()
         WHERE id = $1
           AND status = 'claimed'
           AND claimed_by = $2
           AND claim_version = $3
         RETURNING {TASK_COLUMNS}"
    ))
    .bind(guard.task_id)
    .bind(agent_id)
    .bind(guard.claim_version)
    .bind(finish.status)
    .bind(&finish.result)
    .bind(&finish.reason)
    .fetch_optional(&mut *tx)
    .await?;

    finish_guarded_update(tx, guard.task_id, row, finish.event_type, |task| {
        json!({
            "task_id": task.id,
            "thread_id": task.thread_id,
            "claimed_by": task.claimed_by,
            "claim_version": task.claim_version,
            "status": task.status.as_str(),
            "result": finish.result,
            "reason": finish.reason,
        })
    })
    .await
}

async fn finish_guarded_update(
    mut tx: Transaction<'_, Postgres>,
    task_id: TaskId,
    row: Option<TaskRow>,
    event_type: EventType,
    payload: impl FnOnce(&Task) -> Value,
) -> Result<Task, TaskError> {
    let Some(row) = row else {
        let exists = task_exists(&mut tx, task_id).await?;
        tx.rollback().await?;
        return if exists {
            Err(TaskError::LostClaim { task_id })
        } else {
            Err(TaskError::NotFound { task_id })
        };
    };
    let task = row.into_task()?;
    insert_outbox(&mut tx, &task, event_type, payload(&task)).await?;
    tx.commit().await?;
    Ok(task)
}

async fn lock_claimable_task(
    tx: &mut Transaction<'_, Postgres>,
    target: ClaimTarget,
    allowed_threads: Option<&[ThreadId]>,
) -> Result<Option<TaskId>, TaskError> {
    let allowed = allowed_threads.map(|threads| threads.to_vec());
    let locked = match target {
        ClaimTarget::Task(task_id) => {
            sqlx::query_scalar::<_, TaskId>(
                "SELECT id FROM tasks
                 WHERE id = $1 AND status = 'open'
                   AND ($2::uuid[] IS NULL OR thread_id = ANY($2))
                 FOR UPDATE SKIP LOCKED",
            )
            .bind(task_id)
            .bind(allowed.clone())
            .fetch_optional(&mut **tx)
            .await?
        }
        ClaimTarget::Next { thread_id } => {
            sqlx::query_scalar::<_, TaskId>(
                "SELECT id FROM tasks
                 WHERE status = 'open'
                   AND ($1::uuid IS NULL OR thread_id = $1)
                   AND ($2::uuid[] IS NULL OR thread_id = ANY($2))
                 ORDER BY created_at, id
                 FOR UPDATE SKIP LOCKED
                 LIMIT 1",
            )
            .bind(thread_id)
            .bind(allowed)
            .fetch_optional(&mut **tx)
            .await?
        }
    };
    Ok(locked)
}

async fn claim_miss(
    tx: &mut Transaction<'_, Postgres>,
    target: ClaimTarget,
) -> Result<TaskError, TaskError> {
    match target {
        ClaimTarget::Task(task_id) => {
            if task_exists(tx, task_id).await? {
                Ok(TaskError::NoClaimableTask)
            } else {
                Ok(TaskError::NotFound { task_id })
            }
        }
        ClaimTarget::Next { .. } => Ok(TaskError::NoClaimableTask),
    }
}

async fn task_exists(
    tx: &mut Transaction<'_, Postgres>,
    task_id: TaskId,
) -> Result<bool, TaskError> {
    let exists: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM tasks WHERE id = $1)")
        .bind(task_id)
        .fetch_one(&mut **tx)
        .await?;
    Ok(exists)
}

async fn insert_outbox(
    tx: &mut Transaction<'_, Postgres>,
    task: &Task,
    event_type: EventType,
    payload: Value,
) -> Result<(), TaskError> {
    sqlx::query(
        "INSERT INTO outbox (id, aggregatetype, aggregateid, type, payload)
         VALUES ($1, 'task', $2, $3, $4)",
    )
    .bind(Uuid::new_v4())
    .bind(task.id.to_string())
    .bind(event_type.as_str())
    .bind(payload)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

fn require_agent_id(agent_id: &str) -> Result<&str, TaskError> {
    if agent_id.is_empty() {
        Err(TaskError::InvalidAgentId)
    } else {
        Ok(agent_id)
    }
}

fn resolve_lease_seconds(lease_seconds: Option<i64>) -> Result<i64, TaskError> {
    let seconds = lease_seconds.unwrap_or(DEFAULT_LEASE_SECS);
    if !(1..=MAX_LEASE_SECS).contains(&seconds) {
        Err(TaskError::InvalidLeaseSeconds {
            lease_seconds: seconds,
        })
    } else {
        Ok(seconds)
    }
}
