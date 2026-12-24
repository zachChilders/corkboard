//! Expired-lease sweeper tests against Postgres.

use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use corkboard_core::TaskStatus;
use corkboard_db::{connect, migrate};
use corkboard_tasks::{ClaimTarget, claim_task};
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::sync::{Mutex, watch};
use uuid::Uuid;

use super::{SweepError, SweepReport, retry_cap, should_fail, sweep_expired};
use crate::store::RETRY_CAP_REASON;

/// Serialize database tests so one pass of `sweep_expired` cannot reopen
/// another test's expired claim.
static DB_LOCK: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

#[derive(Debug)]
struct StoredTask {
    status: TaskStatus,
    claimed_by: Option<String>,
    claim_version: i32,
    lease_until_is_set: bool,
    attempts: i32,
    reason: Option<String>,
}

async fn pool_from_env() -> Option<PgPool> {
    let url = corkboard_db::database_url_for_tests()?;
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
        .bind("phase-3-sweeper")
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
        .bind(json!({"goal": "sweep me"}))
        .execute(pool)
        .await
        .expect("insert open task");
    task_id
}

async fn expire_lease(pool: &PgPool, task_id: Uuid) {
    sqlx::query(
        "UPDATE tasks
         SET lease_until = now() - interval '1 second'
         WHERE id = $1 AND status = 'claimed'",
    )
    .bind(task_id)
    .execute(pool)
    .await
    .expect("expire lease");
}

async fn set_attempts(pool: &PgPool, task_id: Uuid, attempts: i32) {
    sqlx::query("UPDATE tasks SET attempts = $2 WHERE id = $1")
        .bind(task_id)
        .bind(attempts)
        .execute(pool)
        .await
        .expect("set attempts");
}

#[derive(Debug, sqlx::FromRow)]
struct TaskSnapshot {
    status: String,
    claimed_by: Option<String>,
    claim_version: i32,
    lease_until: Option<chrono::DateTime<chrono::Utc>>,
    attempts: i32,
    reason: Option<String>,
}

async fn load_task(pool: &PgPool, task_id: Uuid) -> StoredTask {
    let row = sqlx::query_as::<_, TaskSnapshot>(
        "SELECT status, claimed_by, claim_version, lease_until, attempts, reason
         FROM tasks WHERE id = $1",
    )
    .bind(task_id)
    .fetch_one(pool)
    .await
    .expect("load task");

    StoredTask {
        status: match row.status.as_str() {
            "open" => TaskStatus::Open,
            "claimed" => TaskStatus::Claimed,
            "done" => TaskStatus::Done,
            "failed" => TaskStatus::Failed,
            other => panic!("unknown status {other}"),
        },
        claimed_by: row.claimed_by,
        claim_version: row.claim_version,
        lease_until_is_set: row.lease_until.is_some(),
        attempts: row.attempts,
        reason: row.reason,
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

async fn outbox_count(pool: &PgPool, task_id: Uuid) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM outbox
         WHERE aggregatetype = 'task' AND aggregateid = $1",
    )
    .bind(task_id.to_string())
    .fetch_one(pool)
    .await
    .expect("count outbox rows")
}

#[tokio::test]
async fn expired_lease_is_reopened() {
    let Some(pool) = pool_from_env().await else {
        eprintln!("skipping expired_lease_is_reopened: DATABASE_URL is not set");
        return;
    };
    let _guard = DB_LOCK.lock().await;

    let agent = unique_agent_id("sweep-reopen");
    insert_agent(&pool, &agent).await;
    let thread_id = insert_thread(&pool, &agent).await;
    let task_id = insert_open_task(&pool, thread_id).await;

    let claimed = claim_task(&pool, &agent, ClaimTarget::Task(task_id), Some(30))
        .await
        .expect("claim");
    expire_lease(&pool, task_id).await;

    sweep_expired(&pool).await.expect("sweep expired leases");

    let stored = load_task(&pool, task_id).await;
    assert_eq!(stored.status, TaskStatus::Open);
    assert_eq!(stored.claimed_by, None);
    assert!(!stored.lease_until_is_set);
    assert_eq!(stored.claim_version, claimed.claim_version);
    assert_eq!(stored.attempts, claimed.attempts);
    assert_eq!(stored.reason, None);

    let payloads = outbox_payloads(&pool, task_id, "task_reopened").await;
    assert_eq!(payloads.len(), 1);
    assert_eq!(payloads[0]["task_id"], json!(task_id));
    assert_eq!(payloads[0]["previous_claimed_by"], agent);
    assert_eq!(payloads[0]["attempts"], claimed.attempts);
    assert_eq!(payloads[0]["status"], "open");
}

#[tokio::test]
async fn live_lease_is_left_claimed() {
    let Some(pool) = pool_from_env().await else {
        eprintln!("skipping live_lease_is_left_claimed: DATABASE_URL is not set");
        return;
    };
    let _guard = DB_LOCK.lock().await;

    let agent = unique_agent_id("sweep-live");
    insert_agent(&pool, &agent).await;
    let thread_id = insert_thread(&pool, &agent).await;
    let task_id = insert_open_task(&pool, thread_id).await;

    claim_task(&pool, &agent, ClaimTarget::Task(task_id), Some(60))
        .await
        .expect("claim");

    sweep_expired(&pool).await.expect("sweep");

    let stored = load_task(&pool, task_id).await;
    assert_eq!(stored.status, TaskStatus::Claimed);
    assert_eq!(stored.claimed_by.as_deref(), Some(agent.as_str()));
    assert!(stored.lease_until_is_set);
    assert!(
        outbox_payloads(&pool, task_id, "task_reopened")
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn retry_cap_marks_expired_claim_failed() {
    let Some(pool) = pool_from_env().await else {
        eprintln!("skipping retry_cap_marks_expired_claim_failed: DATABASE_URL is not set");
        return;
    };
    let _guard = DB_LOCK.lock().await;

    let agent = unique_agent_id("sweep-cap");
    insert_agent(&pool, &agent).await;
    let thread_id = insert_thread(&pool, &agent).await;
    let task_id = insert_open_task(&pool, thread_id).await;

    let claimed = claim_task(&pool, &agent, ClaimTarget::Task(task_id), Some(30))
        .await
        .expect("claim");
    set_attempts(&pool, task_id, retry_cap()).await;
    expire_lease(&pool, task_id).await;

    sweep_expired(&pool).await.expect("sweep expired leases");

    let stored = load_task(&pool, task_id).await;
    assert_eq!(stored.status, TaskStatus::Failed);
    assert_eq!(stored.attempts, retry_cap());
    assert_eq!(stored.claimed_by.as_deref(), Some(agent.as_str()));
    assert_eq!(stored.reason.as_deref(), Some(RETRY_CAP_REASON));
    assert_eq!(stored.claim_version, claimed.claim_version);

    let failed = outbox_payloads(&pool, task_id, "task_failed").await;
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0]["attempts"], retry_cap());
    assert_eq!(failed[0]["status"], "failed");
    assert_eq!(failed[0]["reason"], RETRY_CAP_REASON);
    assert!(
        outbox_payloads(&pool, task_id, "task_reopened")
            .await
            .is_empty()
    );

    let reclaim = claim_task(&pool, &agent, ClaimTarget::Task(task_id), None)
        .await
        .expect_err("failed task must not be claimable");
    assert!(matches!(
        reclaim,
        corkboard_tasks::TaskError::NoClaimableTask
    ));
}

#[tokio::test]
async fn sweeper_does_not_increment_attempts() {
    let Some(pool) = pool_from_env().await else {
        eprintln!("skipping sweeper_does_not_increment_attempts: DATABASE_URL is not set");
        return;
    };
    let _guard = DB_LOCK.lock().await;

    let worker_a = unique_agent_id("sweep-attempts-a");
    let worker_b = unique_agent_id("sweep-attempts-b");
    insert_agent(&pool, &worker_a).await;
    insert_agent(&pool, &worker_b).await;
    let thread_id = insert_thread(&pool, &worker_a).await;
    let task_id = insert_open_task(&pool, thread_id).await;

    let first = claim_task(&pool, &worker_a, ClaimTarget::Task(task_id), Some(30))
        .await
        .expect("first claim");
    assert_eq!(first.attempts, 1);
    expire_lease(&pool, task_id).await;
    sweep_expired(&pool).await.expect("first sweep");

    let after_first_sweep = load_task(&pool, task_id).await;
    assert_eq!(after_first_sweep.status, TaskStatus::Open);
    assert_eq!(
        after_first_sweep.attempts, 1,
        "sweeper must not increment attempts on reopen"
    );

    let second = claim_task(&pool, &worker_b, ClaimTarget::Task(task_id), Some(30))
        .await
        .expect("second claim");
    assert_eq!(second.attempts, 2);
    expire_lease(&pool, task_id).await;
    sweep_expired(&pool).await.expect("second sweep");

    let after_second_sweep = load_task(&pool, task_id).await;
    assert_eq!(after_second_sweep.status, TaskStatus::Open);
    assert_eq!(after_second_sweep.attempts, 2);

    let third = claim_task(&pool, &worker_a, ClaimTarget::Task(task_id), Some(30))
        .await
        .expect("third claim");
    assert_eq!(third.attempts, 3);
    expire_lease(&pool, task_id).await;
    sweep_expired(&pool).await.expect("third sweep");

    let after_cap = load_task(&pool, task_id).await;
    assert_eq!(after_cap.status, TaskStatus::Failed);
    assert_eq!(
        after_cap.attempts, 3,
        "sweeper must not increment attempts when failing at the retry cap"
    );
}

#[tokio::test]
async fn outbox_row_is_written_in_the_same_transaction() {
    let Some(pool) = pool_from_env().await else {
        eprintln!(
            "skipping outbox_row_is_written_in_the_same_transaction: DATABASE_URL is not set"
        );
        return;
    };
    let _guard = DB_LOCK.lock().await;

    let agent = unique_agent_id("sweep-outbox");
    insert_agent(&pool, &agent).await;
    let thread_id = insert_thread(&pool, &agent).await;
    let task_id = insert_open_task(&pool, thread_id).await;

    claim_task(&pool, &agent, ClaimTarget::Task(task_id), Some(30))
        .await
        .expect("claim");
    expire_lease(&pool, task_id).await;
    let outbox_before = outbox_count(&pool, task_id).await;

    let suffix = task_id.simple();
    let function_name = format!("corkboard_sweeper_fail_outbox_{suffix}");
    let trigger_name = format!("corkboard_sweeper_fail_outbox_trg_{suffix}");
    sqlx::query(&format!(
        "CREATE FUNCTION {function_name}() RETURNS trigger AS $$
         BEGIN
           RAISE EXCEPTION 'forced outbox failure';
         END;
         $$ LANGUAGE plpgsql"
    ))
    .execute(&pool)
    .await
    .expect("create failing outbox function");
    sqlx::query(&format!(
        "CREATE TRIGGER {trigger_name}
         BEFORE INSERT ON outbox
         FOR EACH ROW
         WHEN (NEW.aggregateid = '{task_id}')
         EXECUTE FUNCTION {function_name}()"
    ))
    .execute(&pool)
    .await
    .expect("create failing outbox trigger");

    let sweep = sweep_expired(&pool).await;
    sqlx::query(&format!("DROP TRIGGER {trigger_name} ON outbox"))
        .execute(&pool)
        .await
        .expect("drop trigger");
    sqlx::query(&format!("DROP FUNCTION {function_name}()"))
        .execute(&pool)
        .await
        .expect("drop function");

    let err = sweep.expect_err("outbox insert failure must fail the sweep");
    assert!(matches!(err, SweepError::Database(_)), "got {err:?}");

    let stored = load_task(&pool, task_id).await;
    assert_eq!(
        stored.status,
        TaskStatus::Claimed,
        "task state change must roll back when the outbox insert fails"
    );
    assert_eq!(stored.claimed_by.as_deref(), Some(agent.as_str()));
    assert!(stored.lease_until_is_set);
    assert_eq!(outbox_count(&pool, task_id).await, outbox_before);

    sweep_expired(&pool)
        .await
        .expect("sweep succeeds after the trigger is removed");
    let stored = load_task(&pool, task_id).await;
    assert_eq!(stored.status, TaskStatus::Open);
    assert_eq!(
        outbox_payloads(&pool, task_id, "task_reopened").await.len(),
        1
    );
}

#[tokio::test]
async fn killed_agent_task_can_be_claimed_by_another_agent() {
    let Some(pool) = pool_from_env().await else {
        eprintln!(
            "skipping killed_agent_task_can_be_claimed_by_another_agent: DATABASE_URL is not set"
        );
        return;
    };
    let _guard = DB_LOCK.lock().await;

    let killed = unique_agent_id("sweep-killed");
    let successor = unique_agent_id("sweep-successor");
    insert_agent(&pool, &killed).await;
    insert_agent(&pool, &successor).await;
    let thread_id = insert_thread(&pool, &killed).await;
    let task_id = insert_open_task(&pool, thread_id).await;

    let first = claim_task(&pool, &killed, ClaimTarget::Task(task_id), Some(30))
        .await
        .expect("killed agent claims");
    expire_lease(&pool, task_id).await;
    sweep_expired(&pool).await.expect("sweep");

    let second = claim_task(&pool, &successor, ClaimTarget::Task(task_id), Some(30))
        .await
        .expect("another agent picks up the reopened task");
    assert_eq!(second.claimed_by.as_deref(), Some(successor.as_str()));
    assert_eq!(second.claim_version, first.claim_version + 1);
    assert_eq!(second.attempts, first.attempts + 1);
    assert_eq!(second.status, TaskStatus::Claimed);
}

#[test]
fn retry_cap_matches_plan() {
    assert!(!should_fail(2));
    assert!(should_fail(3));
    assert_eq!(retry_cap(), 3);
    assert_eq!(super::default_sweep_interval().as_secs(), 15);
    assert_eq!(super::MIN_SWEEP_INTERVAL.as_secs(), 10);
    assert_eq!(super::MAX_SWEEP_INTERVAL.as_secs(), 30);
}

#[tokio::test]
async fn run_rejects_interval_outside_window() {
    let pool = sqlx::PgPool::connect_lazy("postgres://corkboard:corkboard@127.0.0.1:1/corkboard")
        .expect("lazy pool");
    let too_short = super::run_with_interval(pool.clone(), std::time::Duration::from_secs(9))
        .await
        .expect_err("9s is below the window");
    assert!(matches!(too_short, SweepError::InvalidInterval { .. }));

    let too_long = super::run_with_interval(pool, std::time::Duration::from_secs(31))
        .await
        .expect_err("31s is above the window");
    assert!(matches!(too_long, SweepError::InvalidInterval { .. }));
}

async fn wait_for_count(counter: &AtomicUsize, expected: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < deadline {
        if counter.load(Ordering::SeqCst) >= expected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!(
        "sweep count did not reach {expected}, last value {}",
        counter.load(Ordering::SeqCst)
    );
}

#[tokio::test]
async fn loop_runs_sweeps_on_interval_and_stops_cleanly() {
    // `run_until` keeps the 10 to 30 second production window. The inner loop
    // is what this test drives, so it can use a short interval and finish
    // quickly while still proving cadence and clean shutdown.
    let interval = Duration::from_millis(200);
    let sweeps = Arc::new(AtomicUsize::new(0));
    let (stop_tx, mut stop_rx) = watch::channel(false);
    let sweeps_for_loop = Arc::clone(&sweeps);

    let handle = tokio::spawn(async move {
        super::run_loop(
            interval,
            move || {
                let sweeps = Arc::clone(&sweeps_for_loop);
                async move {
                    sweeps.fetch_add(1, Ordering::SeqCst);
                    Ok(SweepReport::default())
                }
            },
            async move {
                loop {
                    if *stop_rx.borrow() {
                        break;
                    }
                    if stop_rx.changed().await.is_err() {
                        break;
                    }
                }
            },
        )
        .await
    });

    wait_for_count(&sweeps, 1).await;
    assert_eq!(sweeps.load(Ordering::SeqCst), 1);

    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        sweeps.load(Ordering::SeqCst),
        1,
        "a sweep must wait for the full interval"
    );

    wait_for_count(&sweeps, 2).await;
    assert_eq!(sweeps.load(Ordering::SeqCst), 2);

    stop_tx.send(true).expect("signal shutdown");
    handle
        .await
        .expect("loop task")
        .expect("loop stops cleanly");
    assert_eq!(sweeps.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn run_until_sweeps_expired_claim_then_stops() {
    let Some(pool) = pool_from_env().await else {
        eprintln!("skipping run_until_sweeps_expired_claim_then_stops: DATABASE_URL is not set");
        return;
    };
    let _guard = DB_LOCK.lock().await;

    let agent_id = unique_agent_id("sweep-loop");
    insert_agent(&pool, &agent_id).await;
    let thread_id = insert_thread(&pool, &agent_id).await;
    let task_id = insert_open_task(&pool, thread_id).await;
    claim_task(&pool, &agent_id, ClaimTarget::Task(task_id), Some(30))
        .await
        .expect("claim task");
    expire_lease(&pool, task_id).await;

    let (stop_tx, mut stop_rx) = watch::channel(false);
    let handle = tokio::spawn(super::run_until(
        pool.clone(),
        Duration::from_secs(10),
        async move {
            loop {
                if *stop_rx.borrow() {
                    break;
                }
                if stop_rx.changed().await.is_err() {
                    break;
                }
            }
        },
    ));

    let mut status = TaskStatus::Claimed;
    for _ in 0..50 {
        status = load_task(&pool, task_id).await.status;
        if status != TaskStatus::Claimed {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(status, TaskStatus::Open);

    stop_tx.send(true).expect("signal shutdown");
    handle
        .await
        .expect("sweeper task")
        .expect("sweeper stops cleanly");
}
