//! Claim, heartbeat, complete, and fail tests against Postgres.

use corkboard_core::{Task, TaskStatus};
use corkboard_db::{connect, database_url_for_tests, migrate};
use serde_json::{Value, json};
use sqlx::PgPool;
use uuid::Uuid;

use super::{
    ClaimGuard, ClaimTarget, TaskError, claim_task, complete_task, fail_task, heartbeat,
    record_usage,
};

#[derive(Debug)]
struct StoredTask {
    status: TaskStatus,
    claimed_by: Option<String>,
    claim_version: i32,
    attempts: i32,
    result: Option<Value>,
    reason: Option<String>,
}

async fn pool_from_env() -> Option<PgPool> {
    let url = database_url_for_tests()?;
    let pool = connect(&url).await.expect("connect to DATABASE_URL");
    migrate(&pool).await.expect("apply migrations");
    Some(pool)
}

fn unique_agent_id(prefix: &str) -> String {
    format!("{prefix}-{}", Uuid::new_v4())
}

async fn insert_agent(pool: &PgPool, id: &str) {
    sqlx::query("INSERT INTO agents (id, credential_hash) VALUES ($1, $2)")
        .bind(id)
        .bind(format!("hash-{id}"))
        .execute(pool)
        .await
        .expect("insert agent");
}

async fn insert_thread(pool: &PgPool, agent_id: &str) -> Uuid {
    let thread_id = Uuid::new_v4();
    sqlx::query("INSERT INTO threads (id, title, created_by) VALUES ($1, $2, $3)")
        .bind(thread_id)
        .bind("phase-2")
        .bind(agent_id)
        .execute(pool)
        .await
        .expect("insert thread");
    thread_id
}

async fn insert_open_task(pool: &PgPool, thread_id: Uuid) -> Uuid {
    let task_id = Uuid::new_v4();
    sqlx::query("INSERT INTO tasks (id, thread_id, spec) VALUES ($1, $2, $3)")
        .bind(task_id)
        .bind(thread_id)
        .bind(json!({"goal": "claim me"}))
        .execute(pool)
        .await
        .expect("insert open task");
    task_id
}

async fn load_task(pool: &PgPool, task_id: Uuid) -> StoredTask {
    let row: (
        String,
        Option<String>,
        i32,
        i32,
        Option<Value>,
        Option<String>,
    ) = sqlx::query_as(
        "SELECT status, claimed_by, claim_version, attempts, result, reason
         FROM tasks WHERE id = $1",
    )
    .bind(task_id)
    .fetch_one(pool)
    .await
    .expect("load task");

    StoredTask {
        status: match row.0.as_str() {
            "open" => TaskStatus::Open,
            "claimed" => TaskStatus::Claimed,
            "done" => TaskStatus::Done,
            "failed" => TaskStatus::Failed,
            other => panic!("unknown status {other}"),
        },
        claimed_by: row.1,
        claim_version: row.2,
        attempts: row.3,
        result: row.4,
        reason: row.5,
    }
}

async fn outbox_payloads(pool: &PgPool, task_id: Uuid, event_type: &str) -> Vec<Value> {
    sqlx::query_scalar(
        "SELECT payload FROM outbox
         WHERE aggregatetype = 'task' AND aggregateid = $1 AND type = $2
         ORDER BY created_at, id",
    )
    .bind(task_id.to_string())
    .bind(event_type)
    .fetch_all(pool)
    .await
    .expect("load outbox payloads")
}

/// Apply the sweeper reopen contract so a later claim can take the task again.
async fn reopen_expired_claim(pool: &PgPool, task_id: Uuid) {
    sqlx::query(
        "UPDATE tasks
         SET lease_until = now() - interval '1 second'
         WHERE id = $1 AND status = 'claimed'",
    )
    .bind(task_id)
    .execute(pool)
    .await
    .expect("expire lease");

    sqlx::query(
        "UPDATE tasks
         SET status = 'open',
             claimed_by = NULL,
             lease_until = NULL,
             updated_at = now()
         WHERE id = $1
           AND status = 'claimed'
           AND lease_until < now()",
    )
    .bind(task_id)
    .execute(pool)
    .await
    .expect("reopen expired claim");
}

fn guard(task: &Task) -> ClaimGuard {
    ClaimGuard {
        task_id: task.id,
        claim_version: task.claim_version,
    }
}

#[tokio::test]
async fn claim_increments_attempts_and_claim_version() {
    let Some(pool) = pool_from_env().await else {
        eprintln!("skipping claim_increments_attempts_and_claim_version: DATABASE_URL is not set");
        return;
    };

    let agent = unique_agent_id("agent-claim");
    insert_agent(&pool, &agent).await;
    let thread_id = insert_thread(&pool, &agent).await;
    let task_id = insert_open_task(&pool, thread_id).await;

    let claimed = claim_task(&pool, &agent, ClaimTarget::Task(task_id), None)
        .await
        .expect("claim specific task");

    assert_eq!(claimed.id, task_id);
    assert_eq!(claimed.status, TaskStatus::Claimed);
    assert_eq!(claimed.claimed_by.as_deref(), Some(agent.as_str()));
    assert_eq!(claimed.claim_version, 1);
    assert_eq!(claimed.attempts, 1);
    assert!(claimed.lease_until.is_some());

    let payloads = outbox_payloads(&pool, task_id, "task_claimed").await;
    assert_eq!(payloads.len(), 1);
    assert_eq!(payloads[0]["claim_version"], 1);
    assert_eq!(payloads[0]["attempts"], 1);
}

#[tokio::test]
async fn claim_specific_task_id_leaves_other_open_tasks() {
    let Some(pool) = pool_from_env().await else {
        eprintln!(
            "skipping claim_specific_task_id_leaves_other_open_tasks: DATABASE_URL is not set"
        );
        return;
    };

    let agent = unique_agent_id("agent-specific");
    insert_agent(&pool, &agent).await;
    let thread_id = insert_thread(&pool, &agent).await;
    let first = insert_open_task(&pool, thread_id).await;
    let second = insert_open_task(&pool, thread_id).await;

    let claimed = claim_task(&pool, &agent, ClaimTarget::Task(second), Some(30))
        .await
        .expect("claim targeted task");
    assert_eq!(claimed.id, second);

    let leftover = load_task(&pool, first).await;
    assert_eq!(leftover.status, TaskStatus::Open);
    assert_eq!(leftover.attempts, 0);
}

#[tokio::test]
async fn claim_next_respects_thread_filter() {
    let Some(pool) = pool_from_env().await else {
        eprintln!("skipping claim_next_respects_thread_filter: DATABASE_URL is not set");
        return;
    };

    let agent = unique_agent_id("agent-thread");
    insert_agent(&pool, &agent).await;
    let thread_a = insert_thread(&pool, &agent).await;
    let thread_b = insert_thread(&pool, &agent).await;
    let task_a = insert_open_task(&pool, thread_a).await;
    let task_b = insert_open_task(&pool, thread_b).await;

    let claimed = claim_task(&pool, &agent, ClaimTarget::next_on_thread(thread_b), None)
        .await
        .expect("claim next on thread b");
    assert_eq!(claimed.id, task_b);

    let leftover = load_task(&pool, task_a).await;
    assert_eq!(leftover.status, TaskStatus::Open);
}

#[tokio::test]
async fn two_workers_racing_for_one_task_never_both_claim_it() {
    let Some(pool) = pool_from_env().await else {
        eprintln!(
            "skipping two_workers_racing_for_one_task_never_both_claim_it: DATABASE_URL is not set"
        );
        return;
    };

    let worker_a = unique_agent_id("worker-a");
    let worker_b = unique_agent_id("worker-b");
    insert_agent(&pool, &worker_a).await;
    insert_agent(&pool, &worker_b).await;
    let thread_id = insert_thread(&pool, &worker_a).await;

    for _ in 0..24 {
        let task_id = insert_open_task(&pool, thread_id).await;
        let pool_a = pool.clone();
        let pool_b = pool.clone();
        let agent_a = worker_a.clone();
        let agent_b = worker_b.clone();

        let (result_a, result_b) = tokio::join!(
            claim_task(&pool_a, &agent_a, ClaimTarget::Task(task_id), None),
            claim_task(&pool_b, &agent_b, ClaimTarget::Task(task_id), None),
        );

        let wins = [&result_a, &result_b]
            .into_iter()
            .filter(|result| result.is_ok())
            .count();
        assert_eq!(
            wins, 1,
            "exactly one worker must claim the task, got {result_a:?} and {result_b:?}"
        );

        let loser = if result_a.is_err() {
            result_a.as_ref().unwrap_err()
        } else {
            result_b.as_ref().unwrap_err()
        };
        assert!(
            matches!(loser, TaskError::NoClaimableTask),
            "losing claimer should see no claimable task, got {loser:?}"
        );

        let stored = load_task(&pool, task_id).await;
        assert_eq!(stored.status, TaskStatus::Claimed);
        assert_eq!(stored.attempts, 1);
        assert_eq!(stored.claim_version, 1);
        let winner = stored.claimed_by.expect("claimed_by");
        assert!(winner == worker_a || winner == worker_b);
    }
}

#[tokio::test]
async fn stale_claim_version_cannot_complete() {
    let Some(pool) = pool_from_env().await else {
        eprintln!("skipping stale_claim_version_cannot_complete: DATABASE_URL is not set");
        return;
    };

    let agent = unique_agent_id("agent-stale-complete");
    insert_agent(&pool, &agent).await;
    let thread_id = insert_thread(&pool, &agent).await;
    let task_id = insert_open_task(&pool, thread_id).await;
    let claimed = claim_task(&pool, &agent, ClaimTarget::Task(task_id), None)
        .await
        .expect("claim");

    let stale = complete_task(
        &pool,
        &agent,
        ClaimGuard {
            task_id,
            claim_version: claimed.claim_version - 1,
        },
        Some(json!({"ok": true})),
    )
    .await
    .expect_err("stale complete must fail");
    assert!(stale.is_lost_claim(), "got {stale:?}");

    let stored = load_task(&pool, task_id).await;
    assert_eq!(stored.status, TaskStatus::Claimed);
    assert_eq!(stored.claimed_by.as_deref(), Some(agent.as_str()));
    assert_eq!(stored.result, None);
    assert_eq!(stored.reason, None);
}

#[tokio::test]
async fn expired_and_reclaimed_task_rejects_stale_completion() {
    let Some(pool) = pool_from_env().await else {
        eprintln!(
            "skipping expired_and_reclaimed_task_rejects_stale_completion: DATABASE_URL is not set"
        );
        return;
    };

    let worker_a = unique_agent_id("stale-a");
    let worker_b = unique_agent_id("stale-b");
    insert_agent(&pool, &worker_a).await;
    insert_agent(&pool, &worker_b).await;
    let thread_id = insert_thread(&pool, &worker_a).await;
    let task_id = insert_open_task(&pool, thread_id).await;

    let first = claim_task(&pool, &worker_a, ClaimTarget::Task(task_id), None)
        .await
        .expect("first claim");
    reopen_expired_claim(&pool, task_id).await;
    let second = claim_task(&pool, &worker_b, ClaimTarget::Task(task_id), None)
        .await
        .expect("reclaim");
    assert_eq!(second.claim_version, first.claim_version + 1);
    assert_eq!(second.attempts, 2);
    assert_eq!(second.claimed_by.as_deref(), Some(worker_b.as_str()));

    let stale = complete_task(
        &pool,
        &worker_a,
        guard(&first),
        Some(json!({"from": "stale worker"})),
    )
    .await
    .expect_err("stale worker completion must be rejected");
    assert!(stale.is_lost_claim(), "got {stale:?}");

    let stored = load_task(&pool, task_id).await;
    assert_eq!(stored.status, TaskStatus::Claimed);
    assert_eq!(stored.claimed_by.as_deref(), Some(worker_b.as_str()));
    assert_eq!(stored.claim_version, second.claim_version);
    assert_eq!(stored.result, None);
    assert_eq!(stored.reason, None);

    let done = complete_task(
        &pool,
        &worker_b,
        guard(&second),
        Some(json!({"from": "current worker"})),
    )
    .await
    .expect("current claimer can complete");
    assert_eq!(done.status, TaskStatus::Done);
    assert_eq!(done.result, Some(json!({"from": "current worker"})));
    assert_eq!(done.reason, None);

    let stored = load_task(&pool, task_id).await;
    assert_eq!(stored.status, TaskStatus::Done);
    assert_eq!(stored.result, Some(json!({"from": "current worker"})));
    assert_eq!(stored.reason, None);

    let payloads = outbox_payloads(&pool, task_id, "task_completed").await;
    assert_eq!(payloads.len(), 1);
    assert_eq!(payloads[0]["result"]["from"], "current worker");
}

#[tokio::test]
async fn heartbeat_extends_lease_and_rejects_lost_claim() {
    let Some(pool) = pool_from_env().await else {
        eprintln!(
            "skipping heartbeat_extends_lease_and_rejects_lost_claim: DATABASE_URL is not set"
        );
        return;
    };

    let agent = unique_agent_id("agent-heartbeat");
    insert_agent(&pool, &agent).await;
    let thread_id = insert_thread(&pool, &agent).await;
    let task_id = insert_open_task(&pool, thread_id).await;
    let claimed = claim_task(&pool, &agent, ClaimTarget::Task(task_id), Some(30))
        .await
        .expect("claim");
    let original_lease = claimed.lease_until.expect("lease");

    let beat = heartbeat(&pool, &agent, guard(&claimed), Some(90))
        .await
        .expect("heartbeat");
    assert_eq!(beat.claim_version, claimed.claim_version);
    assert_eq!(beat.status, TaskStatus::Claimed);
    let extended = beat.lease_until.expect("extended lease");
    assert!(extended > original_lease);

    let lost = heartbeat(
        &pool,
        &agent,
        ClaimGuard {
            task_id,
            claim_version: claimed.claim_version - 1,
        },
        None,
    )
    .await
    .expect_err("stale heartbeat must fail");
    assert!(lost.is_lost_claim(), "got {lost:?}");

    let other = unique_agent_id("agent-heartbeat-other");
    insert_agent(&pool, &other).await;
    let wrong_agent = heartbeat(&pool, &other, guard(&claimed), None)
        .await
        .expect_err("heartbeat by another agent must fail");
    assert!(wrong_agent.is_lost_claim(), "got {wrong_agent:?}");
}

#[tokio::test]
async fn fail_rejects_lost_claim_and_records_reason() {
    let Some(pool) = pool_from_env().await else {
        eprintln!("skipping fail_rejects_lost_claim_and_records_reason: DATABASE_URL is not set");
        return;
    };

    let worker_a = unique_agent_id("fail-a");
    let worker_b = unique_agent_id("fail-b");
    insert_agent(&pool, &worker_a).await;
    insert_agent(&pool, &worker_b).await;
    let thread_id = insert_thread(&pool, &worker_a).await;
    let task_id = insert_open_task(&pool, thread_id).await;

    let first = claim_task(&pool, &worker_a, ClaimTarget::Task(task_id), None)
        .await
        .expect("first claim");
    reopen_expired_claim(&pool, task_id).await;
    let second = claim_task(&pool, &worker_b, ClaimTarget::Task(task_id), None)
        .await
        .expect("reclaim");

    let stale = fail_task(
        &pool,
        &worker_a,
        guard(&first),
        Some("stale worker giving up".to_owned()),
    )
    .await
    .expect_err("stale fail must be rejected");
    assert!(stale.is_lost_claim(), "got {stale:?}");

    let stored = load_task(&pool, task_id).await;
    assert_eq!(stored.status, TaskStatus::Claimed);
    assert_eq!(stored.result, None);
    assert_eq!(stored.reason, None);

    let failed = fail_task(
        &pool,
        &worker_b,
        guard(&second),
        Some("tool exploded".to_owned()),
    )
    .await
    .expect("current claimer can fail");
    assert_eq!(failed.status, TaskStatus::Failed);
    assert_eq!(failed.reason.as_deref(), Some("tool exploded"));
    assert_eq!(failed.result, None);

    let stored = load_task(&pool, task_id).await;
    assert_eq!(stored.status, TaskStatus::Failed);
    assert_eq!(stored.reason.as_deref(), Some("tool exploded"));
    assert_eq!(stored.result, None);

    let payloads = outbox_payloads(&pool, task_id, "task_failed").await;
    assert_eq!(payloads.len(), 1);
    assert_eq!(payloads[0]["reason"], "tool exploded");

    let lost_after_fail = heartbeat(&pool, &worker_b, guard(&second), None)
        .await
        .expect_err("heartbeat after fail must lose the claim");
    assert!(lost_after_fail.is_lost_claim(), "got {lost_after_fail:?}");
}

#[tokio::test]
async fn missing_task_is_not_found() {
    let Some(pool) = pool_from_env().await else {
        eprintln!("skipping missing_task_is_not_found: DATABASE_URL is not set");
        return;
    };

    let agent = unique_agent_id("agent-missing");
    insert_agent(&pool, &agent).await;
    let missing = Uuid::new_v4();

    let claim = claim_task(&pool, &agent, ClaimTarget::Task(missing), None)
        .await
        .expect_err("missing task");
    assert!(matches!(claim, TaskError::NotFound { task_id } if task_id == missing));

    let complete = complete_task(
        &pool,
        &agent,
        ClaimGuard {
            task_id: missing,
            claim_version: 1,
        },
        None,
    )
    .await
    .expect_err("complete missing");
    assert!(matches!(complete, TaskError::NotFound { task_id } if task_id == missing));
}

#[tokio::test]
async fn completed_result_and_failed_reason_are_readable_from_the_task() {
    let Some(pool) = pool_from_env().await else {
        eprintln!(
            "skipping completed_result_and_failed_reason_are_readable_from_the_task: DATABASE_URL is not set"
        );
        return;
    };

    let agent = unique_agent_id("agent-outcome");
    insert_agent(&pool, &agent).await;
    let thread_id = insert_thread(&pool, &agent).await;

    let done_id = insert_open_task(&pool, thread_id).await;
    let claimed_done = claim_task(&pool, &agent, ClaimTarget::Task(done_id), None)
        .await
        .expect("claim task to complete");
    let done = complete_task(
        &pool,
        &agent,
        guard(&claimed_done),
        Some(json!({"ok": true, "notes": "stored on the task"})),
    )
    .await
    .expect("complete");
    assert_eq!(
        done.result,
        Some(json!({"ok": true, "notes": "stored on the task"}))
    );
    let stored_done = load_task(&pool, done_id).await;
    assert_eq!(stored_done.status, TaskStatus::Done);
    assert_eq!(
        stored_done.result,
        Some(json!({"ok": true, "notes": "stored on the task"}))
    );
    assert_eq!(stored_done.reason, None);

    let failed_id = insert_open_task(&pool, thread_id).await;
    let claimed_fail = claim_task(&pool, &agent, ClaimTarget::Task(failed_id), None)
        .await
        .expect("claim task to fail");
    let failed = fail_task(
        &pool,
        &agent,
        guard(&claimed_fail),
        Some("dependency missing".to_owned()),
    )
    .await
    .expect("fail");
    assert_eq!(failed.reason.as_deref(), Some("dependency missing"));
    let stored_failed = load_task(&pool, failed_id).await;
    assert_eq!(stored_failed.status, TaskStatus::Failed);
    assert_eq!(stored_failed.reason.as_deref(), Some("dependency missing"));
    assert_eq!(stored_failed.result, None);
}

async fn insert_open_task_with_budget(
    pool: &PgPool,
    thread_id: Uuid,
    token_budget: Option<i32>,
) -> Uuid {
    let task_id = Uuid::new_v4();
    sqlx::query("INSERT INTO tasks (id, thread_id, spec, token_budget) VALUES ($1, $2, $3, $4)")
        .bind(task_id)
        .bind(thread_id)
        .bind(json!({"goal": "spend tokens"}))
        .bind(token_budget)
        .execute(pool)
        .await
        .expect("insert open task with budget");
    task_id
}

#[tokio::test]
async fn record_usage_increments_tokens_spent() {
    let Some(pool) = pool_from_env().await else {
        eprintln!("skipping record_usage_increments_tokens_spent: DATABASE_URL is not set");
        return;
    };

    let agent = unique_agent_id("agent-usage");
    insert_agent(&pool, &agent).await;
    let thread_id = insert_thread(&pool, &agent).await;
    let task_id = insert_open_task_with_budget(&pool, thread_id, Some(50)).await;
    let claimed = claim_task(&pool, &agent, ClaimTarget::Task(task_id), None)
        .await
        .expect("claim");
    assert_eq!(claimed.tokens_spent, 0);

    let recorded = record_usage(&pool, &agent, guard(&claimed), 12, "usage-1")
        .await
        .expect("record usage");
    assert_eq!(recorded.status, TaskStatus::Claimed);
    assert_eq!(recorded.tokens_spent, 12);
    assert_eq!(recorded.token_budget, Some(50));
}

#[tokio::test]
async fn record_usage_fails_task_that_exceeds_token_budget() {
    let Some(pool) = pool_from_env().await else {
        eprintln!(
            "skipping record_usage_fails_task_that_exceeds_token_budget: DATABASE_URL is not set"
        );
        return;
    };

    let agent = unique_agent_id("agent-budget");
    insert_agent(&pool, &agent).await;
    let thread_id = insert_thread(&pool, &agent).await;
    let task_id = insert_open_task_with_budget(&pool, thread_id, Some(10)).await;
    let claimed = claim_task(&pool, &agent, ClaimTarget::Task(task_id), None)
        .await
        .expect("claim");

    let at_budget = record_usage(&pool, &agent, guard(&claimed), 10, "budget-1")
        .await
        .expect("spend exactly the budget");
    assert_eq!(at_budget.status, TaskStatus::Claimed);
    assert_eq!(at_budget.tokens_spent, 10);

    let exceeded = record_usage(&pool, &agent, guard(&claimed), 1, "budget-2")
        .await
        .expect("exceeding the budget still records usage");
    assert_eq!(exceeded.status, TaskStatus::Failed);
    assert_eq!(exceeded.tokens_spent, 11);
    assert_eq!(
        exceeded.reason.as_deref(),
        Some(corkboard_core::TOKEN_BUDGET_EXCEEDED_REASON)
    );

    let lost = heartbeat(&pool, &agent, guard(&claimed), None)
        .await
        .expect_err("failed task no longer holds the claim");
    assert!(lost.is_lost_claim(), "got {lost:?}");

    let payloads = outbox_payloads(&pool, task_id, "task_failed").await;
    assert_eq!(payloads.len(), 1);
    assert_eq!(
        payloads[0]["reason"],
        corkboard_core::TOKEN_BUDGET_EXCEEDED_REASON
    );
}

#[tokio::test]
async fn null_token_budget_records_usage_and_keeps_the_claim() {
    let Some(pool) = pool_from_env().await else {
        eprintln!(
            "skipping null_token_budget_records_usage_and_keeps_the_claim: DATABASE_URL is not set"
        );
        return;
    };

    let agent = unique_agent_id("agent-null-budget");
    insert_agent(&pool, &agent).await;
    let thread_id = insert_thread(&pool, &agent).await;
    let task_id = insert_open_task_with_budget(&pool, thread_id, None).await;
    let claimed = claim_task(&pool, &agent, ClaimTarget::Task(task_id), None)
        .await
        .expect("claim");
    assert_eq!(claimed.token_budget, None);

    let recorded = record_usage(&pool, &agent, guard(&claimed), 1_000, "null-budget-1")
        .await
        .expect("null budget still records usage");
    assert_eq!(recorded.status, TaskStatus::Claimed);
    assert_eq!(recorded.tokens_spent, 1_000);
    assert_eq!(recorded.token_budget, None);

    let beat = heartbeat(&pool, &agent, guard(&claimed), None)
        .await
        .expect("null budget claim remains valid");
    assert_eq!(beat.status, TaskStatus::Claimed);
    assert_eq!(beat.tokens_spent, 1_000);
}

#[tokio::test]
async fn record_usage_retry_with_the_same_key_does_not_double_count() {
    let Some(pool) = pool_from_env().await else {
        eprintln!(
            "skipping record_usage_retry_with_the_same_key_does_not_double_count: DATABASE_URL is not set"
        );
        return;
    };

    let agent = unique_agent_id("agent-usage-idem");
    insert_agent(&pool, &agent).await;
    let thread_id = insert_thread(&pool, &agent).await;
    let task_id = insert_open_task_with_budget(&pool, thread_id, Some(50)).await;
    let claimed = claim_task(&pool, &agent, ClaimTarget::Task(task_id), None)
        .await
        .expect("claim");

    let first = record_usage(&pool, &agent, guard(&claimed), 12, "retry-key")
        .await
        .expect("first usage report");
    assert_eq!(first.tokens_spent, 12);

    let replay = record_usage(&pool, &agent, guard(&claimed), 12, "retry-key")
        .await
        .expect("retried usage report");
    assert_eq!(replay.tokens_spent, 12, "retry must not add tokens again");

    let conflict = record_usage(&pool, &agent, guard(&claimed), 13, "retry-key")
        .await
        .expect_err("same key with different tokens");
    assert!(
        matches!(conflict, TaskError::IdempotencyConflict { .. }),
        "got {conflict:?}"
    );
}

#[tokio::test]
async fn lease_seconds_above_the_maximum_is_rejected() {
    let Some(pool) = pool_from_env().await else {
        eprintln!("skipping lease_seconds_above_the_maximum_is_rejected: DATABASE_URL is not set");
        return;
    };

    let agent = unique_agent_id("agent-lease-max");
    insert_agent(&pool, &agent).await;
    let thread_id = insert_thread(&pool, &agent).await;
    let task_id = insert_open_task(&pool, thread_id).await;

    let too_long = claim_task(
        &pool,
        &agent,
        ClaimTarget::Task(task_id),
        Some(corkboard_core::MAX_LEASE_SECS + 1),
    )
    .await
    .expect_err("lease above the maximum");
    assert!(
        matches!(too_long, TaskError::InvalidLeaseSeconds { .. }),
        "got {too_long:?}"
    );
}

#[test]
fn defaults_match_core_contract() {
    assert_eq!(super::default_lease_secs(), 60);
    assert_eq!(super::max_claim_attempts(), 3);
}
