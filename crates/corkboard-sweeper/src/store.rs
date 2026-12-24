//! Postgres scan that reopens or fails claimed tasks whose lease expired.

use corkboard_core::{AgentId, ClaimVersion, EventType, MAX_CLAIM_ATTEMPTS, TaskId, ThreadId};
use serde_json::json;
use sqlx::{PgPool, Postgres, Transaction};
use uuid::Uuid;

use crate::error::SweepError;
use crate::{SweepOutcome, SweepReport};

/// Reason stored on `tasks.reason` when the sweeper fails a task at the retry cap.
pub(crate) const RETRY_CAP_REASON: &str = "claim lease expired after reaching the retry cap";

#[derive(Debug, sqlx::FromRow)]
struct ExpiredClaim {
    id: TaskId,
    thread_id: ThreadId,
    claimed_by: Option<AgentId>,
    claim_version: ClaimVersion,
    attempts: i32,
}

enum SweepStep {
    Idle,
    Applied(SweepOutcome),
    Skipped,
}

pub(crate) async fn sweep_expired(pool: &PgPool) -> Result<SweepReport, SweepError> {
    let mut report = SweepReport::default();
    let mut skips = 0_u8;
    loop {
        match sweep_one(pool).await? {
            SweepStep::Applied(SweepOutcome::Reopened) => report.reopened += 1,
            SweepStep::Applied(SweepOutcome::Failed) => report.failed += 1,
            SweepStep::Skipped => {
                skips = skips.saturating_add(1);
                if skips > 32 {
                    return Ok(report);
                }
            }
            SweepStep::Idle => return Ok(report),
        }
    }
}

async fn sweep_one(pool: &PgPool) -> Result<SweepStep, SweepError> {
    let mut tx = pool.begin().await?;
    let Some(claim) = lock_expired_claim(&mut tx).await? else {
        tx.rollback().await?;
        return Ok(SweepStep::Idle);
    };

    let outcome = if claim.attempts >= MAX_CLAIM_ATTEMPTS {
        fail_expired_claim(&mut tx, &claim).await?
    } else {
        reopen_expired_claim(&mut tx, &claim).await?
    };

    match outcome {
        Some(outcome) => {
            tx.commit().await?;
            Ok(SweepStep::Applied(outcome))
        }
        None => {
            // The row was locked as expired, then no longer matched. Roll back
            // so a later pass can see the current state.
            tx.rollback().await?;
            Ok(SweepStep::Skipped)
        }
    }
}

async fn lock_expired_claim(
    tx: &mut Transaction<'_, Postgres>,
) -> Result<Option<ExpiredClaim>, SweepError> {
    let claim = sqlx::query_as::<_, ExpiredClaim>(
        "SELECT id, thread_id, claimed_by, claim_version, attempts
         FROM tasks
         WHERE status = 'claimed' AND lease_until < now()
         ORDER BY lease_until, id
         FOR UPDATE SKIP LOCKED
         LIMIT 1",
    )
    .fetch_optional(&mut **tx)
    .await?;
    Ok(claim)
}

async fn reopen_expired_claim(
    tx: &mut Transaction<'_, Postgres>,
    claim: &ExpiredClaim,
) -> Result<Option<SweepOutcome>, SweepError> {
    let updated = sqlx::query(
        "UPDATE tasks
         SET status = 'open',
             claimed_by = NULL,
             lease_until = NULL,
             updated_at = now()
         WHERE id = $1
           AND status = 'claimed'
           AND lease_until < now()",
    )
    .bind(claim.id)
    .execute(&mut **tx)
    .await?;

    if updated.rows_affected() == 0 {
        return Ok(None);
    }

    insert_outbox(
        tx,
        claim,
        EventType::TaskReopened,
        json!({
            "task_id": claim.id,
            "thread_id": claim.thread_id,
            "previous_claimed_by": claim.claimed_by,
            "claim_version": claim.claim_version,
            "attempts": claim.attempts,
            "status": "open",
        }),
    )
    .await?;
    Ok(Some(SweepOutcome::Reopened))
}

async fn fail_expired_claim(
    tx: &mut Transaction<'_, Postgres>,
    claim: &ExpiredClaim,
) -> Result<Option<SweepOutcome>, SweepError> {
    let updated = sqlx::query(
        "UPDATE tasks
         SET status = 'failed',
             reason = $2,
             updated_at = now()
         WHERE id = $1
           AND status = 'claimed'
           AND lease_until < now()",
    )
    .bind(claim.id)
    .bind(RETRY_CAP_REASON)
    .execute(&mut **tx)
    .await?;

    if updated.rows_affected() == 0 {
        return Ok(None);
    }

    insert_outbox(
        tx,
        claim,
        EventType::TaskFailed,
        json!({
            "task_id": claim.id,
            "thread_id": claim.thread_id,
            "claimed_by": claim.claimed_by,
            "claim_version": claim.claim_version,
            "attempts": claim.attempts,
            "status": "failed",
            "reason": RETRY_CAP_REASON,
        }),
    )
    .await?;
    Ok(Some(SweepOutcome::Failed))
}

async fn insert_outbox(
    tx: &mut Transaction<'_, Postgres>,
    claim: &ExpiredClaim,
    event_type: EventType,
    payload: serde_json::Value,
) -> Result<(), SweepError> {
    sqlx::query(
        "INSERT INTO outbox (id, aggregatetype, aggregateid, type, payload)
         VALUES ($1, 'task', $2, $3, $4)",
    )
    .bind(Uuid::new_v4())
    .bind(claim.id.to_string())
    .bind(event_type.as_str())
    .bind(payload)
    .execute(&mut **tx)
    .await?;
    Ok(())
}
