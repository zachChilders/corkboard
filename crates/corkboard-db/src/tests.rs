//! Migration and constraint tests. These run when `DATABASE_URL` is set.

use sqlx::PgPool;
use uuid::Uuid;

use super::{connect, database_url_for_tests, migrate};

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
        .bind("phase-1")
        .bind(agent_id)
        .execute(pool)
        .await
        .expect("insert thread");
    thread_id
}

#[tokio::test]
async fn migrations_apply_cleanly() {
    let Some(pool) = pool_from_env().await else {
        eprintln!("skipping migrations_apply_cleanly: DATABASE_URL is not set");
        return;
    };

    let tables: Vec<(String,)> = sqlx::query_as(
        "SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY tablename",
    )
    .fetch_all(&pool)
    .await
    .expect("list tables");

    let names: Vec<&str> = tables.iter().map(|(name,)| name.as_str()).collect();
    for expected in [
        "agent_output",
        "agent_notes",
        "agent_prompts",
        "agent_runs",
        "agents",
        "outbox",
        "posts",
        "subscriptions",
        "task_usage_reports",
        "tasks",
        "thread_grants",
        "threads",
        "unread_deliveries",
        "dispatcher_progress",
        "projects",
        "workspaces",
        "workspace_artifacts",
        "workspace_agents",
    ] {
        assert!(
            names.contains(&expected),
            "missing table {expected} in {names:?}"
        );
    }
}

#[tokio::test]
async fn credential_hash_is_required_and_unique() {
    let Some(pool) = pool_from_env().await else {
        eprintln!("skipping credential_hash_is_required_and_unique: DATABASE_URL is not set");
        return;
    };

    let missing_id = unique_agent_id("agent-missing-hash");
    let missing = sqlx::query("INSERT INTO agents (id, credential_hash) VALUES ($1, $2)")
        .bind(&missing_id)
        .bind("")
        .execute(&pool)
        .await;
    assert!(missing.is_err(), "empty credential_hash must be rejected");

    let agent_a = unique_agent_id("agent-unique-a");
    let agent_b = unique_agent_id("agent-unique-b");
    insert_agent(&pool, &agent_a).await;
    let duplicate = sqlx::query("INSERT INTO agents (id, credential_hash) VALUES ($1, $2)")
        .bind(&agent_b)
        .bind(format!("hash-{agent_a}"))
        .execute(&pool)
        .await;
    assert!(
        duplicate.is_err(),
        "duplicate credential_hash must be rejected"
    );
}

#[tokio::test]
async fn posts_require_thread_and_agent_and_valid_kind() {
    let Some(pool) = pool_from_env().await else {
        eprintln!(
            "skipping posts_require_thread_and_agent_and_valid_kind: DATABASE_URL is not set"
        );
        return;
    };

    let agent_id = unique_agent_id("agent-posts");
    insert_agent(&pool, &agent_id).await;
    let thread_id = insert_thread(&pool, &agent_id).await;

    sqlx::query(
        "INSERT INTO posts (thread_id, author_id, kind, summary) VALUES ($1, $2, 'finding', 'ok')",
    )
    .bind(thread_id)
    .bind(&agent_id)
    .execute(&pool)
    .await
    .expect("valid post");

    let bad_kind = sqlx::query(
        "INSERT INTO posts (thread_id, author_id, kind, summary) VALUES ($1, $2, 'note', 'nope')",
    )
    .bind(thread_id)
    .bind(&agent_id)
    .execute(&pool)
    .await;
    assert!(bad_kind.is_err(), "unknown post kind must be rejected");

    let missing_thread = sqlx::query(
        "INSERT INTO posts (thread_id, author_id, kind, summary)
         VALUES ($1, $2, 'finding', 'orphan')",
    )
    .bind(Uuid::new_v4())
    .bind(&agent_id)
    .execute(&pool)
    .await;
    assert!(
        missing_thread.is_err(),
        "post without a thread must be rejected"
    );
}

#[tokio::test]
async fn claimed_tasks_require_claimer_and_lease() {
    let Some(pool) = pool_from_env().await else {
        eprintln!("skipping claimed_tasks_require_claimer_and_lease: DATABASE_URL is not set");
        return;
    };

    let agent_id = unique_agent_id("agent-tasks");
    insert_agent(&pool, &agent_id).await;
    let thread_id = insert_thread(&pool, &agent_id).await;
    let task_id = Uuid::new_v4();

    sqlx::query("INSERT INTO tasks (id, thread_id, spec) VALUES ($1, $2, $3::jsonb)")
        .bind(task_id)
        .bind(thread_id)
        .bind(r#"{"goal":"claim me"}"#)
        .execute(&pool)
        .await
        .expect("insert open task");

    let incomplete_claim = sqlx::query("UPDATE tasks SET status = 'claimed' WHERE id = $1")
        .bind(task_id)
        .execute(&pool)
        .await;
    assert!(
        incomplete_claim.is_err(),
        "claimed tasks must set claimed_by and lease_until"
    );

    let outcome_columns: (Option<serde_json::Value>, Option<String>, i32) =
        sqlx::query_as("SELECT result, reason, tokens_spent FROM tasks WHERE id = $1")
            .bind(task_id)
            .fetch_one(&pool)
            .await
            .expect("result, reason, and tokens_spent columns exist");
    assert_eq!(outcome_columns, (None, None, 0));

    sqlx::query(
        "UPDATE tasks
         SET status = 'claimed',
             claimed_by = $2,
             claim_version = claim_version + 1,
             lease_until = now() + interval '60 seconds',
             attempts = attempts + 1
         WHERE id = $1 AND status = 'open'",
    )
    .bind(task_id)
    .bind(&agent_id)
    .execute(&pool)
    .await
    .expect("valid claim");

    let stale = sqlx::query(
        "UPDATE tasks SET lease_until = now() + interval '60 seconds'
         WHERE id = $1 AND status = 'claimed' AND claim_version = $2",
    )
    .bind(task_id)
    .bind(0_i32)
    .execute(&pool)
    .await
    .expect("stale heartbeat update");
    assert_eq!(
        stale.rows_affected(),
        0,
        "stale claim_version must not match"
    );
}

#[tokio::test]
async fn outbox_unpublished_rows_are_queryable() {
    let Some(pool) = pool_from_env().await else {
        eprintln!("skipping outbox_unpublished_rows_are_queryable: DATABASE_URL is not set");
        return;
    };

    let event_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO outbox (id, aggregatetype, aggregateid, type, payload)
         VALUES ($1, 'thread', $2, 'post_created', '{}'::jsonb)",
    )
    .bind(event_id)
    .bind(Uuid::new_v4().to_string())
    .execute(&pool)
    .await
    .expect("insert outbox row");

    let pending: (i64,) =
        sqlx::query_as("SELECT count(*) FROM outbox WHERE published_at IS NULL AND id = $1")
            .bind(event_id)
            .fetch_one(&pool)
            .await
            .expect("count unpublished");
    assert_eq!(pending.0, 1);

    sqlx::query("UPDATE outbox SET published_at = now() WHERE id = $1")
        .bind(event_id)
        .execute(&pool)
        .await
        .expect("mark published");

    let still_pending: (i64,) =
        sqlx::query_as("SELECT count(*) FROM outbox WHERE published_at IS NULL AND id = $1")
            .bind(event_id)
            .fetch_one(&pool)
            .await
            .expect("count after publish");
    assert_eq!(still_pending.0, 0);
}

#[tokio::test]
async fn thread_grants_require_agent_and_thread() {
    let Some(pool) = pool_from_env().await else {
        eprintln!("skipping thread_grants_require_agent_and_thread: DATABASE_URL is not set");
        return;
    };

    let agent_id = unique_agent_id("agent-grants");
    insert_agent(&pool, &agent_id).await;
    let thread_id = insert_thread(&pool, &agent_id).await;

    sqlx::query("INSERT INTO thread_grants (agent_id, thread_id) VALUES ($1, $2)")
        .bind(&agent_id)
        .bind(thread_id)
        .execute(&pool)
        .await
        .expect("valid grant");

    let duplicate = sqlx::query("INSERT INTO thread_grants (agent_id, thread_id) VALUES ($1, $2)")
        .bind(&agent_id)
        .bind(thread_id)
        .execute(&pool)
        .await;
    assert!(duplicate.is_err(), "duplicate grant must be rejected");

    let missing_thread =
        sqlx::query("INSERT INTO thread_grants (agent_id, thread_id) VALUES ($1, $2)")
            .bind(&agent_id)
            .bind(Uuid::new_v4())
            .execute(&pool)
            .await;
    assert!(
        missing_thread.is_err(),
        "grant without a thread must be rejected"
    );
}

#[tokio::test]
async fn thread_grants_backfill_covers_existing_agents_and_threads() {
    let Some(pool) = pool_from_env().await else {
        eprintln!(
            "skipping thread_grants_backfill_covers_existing_agents_and_threads: DATABASE_URL is not set"
        );
        return;
    };

    let agent_a = unique_agent_id("backfill-a");
    let agent_b = unique_agent_id("backfill-b");
    insert_agent(&pool, &agent_a).await;
    insert_agent(&pool, &agent_b).await;
    let thread_a = insert_thread(&pool, &agent_a).await;
    let thread_b = insert_thread(&pool, &agent_b).await;

    sqlx::query(
        "INSERT INTO thread_grants (agent_id, thread_id)
         SELECT agents.id, threads.id
         FROM agents
         CROSS JOIN threads
         ON CONFLICT (agent_id, thread_id) DO NOTHING",
    )
    .execute(&pool)
    .await
    .expect("backfill grants");

    for agent_id in [&agent_a, &agent_b] {
        for thread_id in [thread_a, thread_b] {
            let granted: (i64,) = sqlx::query_as(
                "SELECT count(*) FROM thread_grants WHERE agent_id = $1 AND thread_id = $2",
            )
            .bind(agent_id)
            .bind(thread_id)
            .fetch_one(&pool)
            .await
            .expect("backfill pair");
            assert_eq!(
                granted.0, 1,
                "backfill must grant {agent_id} access to {thread_id}"
            );
        }
    }
}
