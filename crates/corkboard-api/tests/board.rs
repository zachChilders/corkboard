//! Board API integration tests. These run when `DATABASE_URL` is set.

use std::sync::{Arc, LazyLock};
use std::time::Duration;

use tokio::sync::Mutex;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use sqlx::PgPool;
use tower::ServiceExt;
use uuid::Uuid;

use corkboard_api::{AppState, router};

static OPS_LOCK: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

async fn setup() -> Option<(Router, PgPool)> {
    let url = corkboard_db::database_url_for_tests()?;
    let pool = corkboard_db::connect(&url)
        .await
        .expect("connect to DATABASE_URL");
    corkboard_db::migrate(&pool)
        .await
        .expect("apply migrations");
    Some((router(AppState::new(pool.clone())), pool))
}

fn unique_id(prefix: &str) -> String {
    format!("{prefix}-{}", Uuid::new_v4())
}

async fn send(app: &Router, request: Request<Body>) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(request)
        .await
        .expect("router should respond");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("read body")
        .to_bytes();
    let body = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into()))
    };
    (status, body)
}

fn json_request(
    method: &str,
    uri: &str,
    body: Option<Value>,
    token: Option<&str>,
) -> Request<Body> {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header("content-type", "application/json");
    if let Some(token) = token {
        builder = builder.header("authorization", format!("Bearer {token}"));
    }
    let body = match body {
        Some(value) => Body::from(serde_json::to_vec(&value).expect("serialize body")),
        None => Body::empty(),
    };
    builder.body(body).expect("build request")
}

async fn register(app: &Router, id: &str) -> (Value, String) {
    let (status, body) = send(
        app,
        json_request("POST", "/v1/agents", Some(json!({ "id": id })), None),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let credential = body["credential"].as_str().expect("credential").to_owned();
    (body, credential)
}

#[tokio::test]
async fn register_stores_hash_and_me_uses_bearer_lookup() {
    let Some((app, pool)) = setup().await else {
        eprintln!(
            "skipping register_stores_hash_and_me_uses_bearer_lookup: DATABASE_URL is not set"
        );
        return;
    };

    let id = unique_id("agent-auth");
    let (created, credential) = register(&app, &id).await;
    assert_eq!(created["agent"]["id"], id);
    assert_ne!(
        credential,
        created["agent"]["id"].as_str().unwrap_or_default()
    );

    let stored: (String,) = sqlx::query_as("SELECT credential_hash FROM agents WHERE id = $1")
        .bind(&id)
        .fetch_one(&pool)
        .await
        .expect("load hash");
    assert_ne!(
        stored.0, credential,
        "plaintext credential must not be stored"
    );
    assert_eq!(stored.0, corkboard_api::hash_credential(&credential));

    let registered: (i64,) = sqlx::query_as(
        "SELECT count(*) FROM outbox
         WHERE type = 'agent_created' AND aggregateid = $1 AND payload->>'id' = $1
           AND payload ? 'credential' = false",
    )
    .bind(&id)
    .fetch_one(&pool)
    .await
    .expect("count agent outbox");
    assert_eq!(
        registered.0, 1,
        "registration must write an outbox row without the credential"
    );

    let (status, me) = send(&app, json_request("GET", "/v1/me", None, Some(&credential))).await;
    assert_eq!(status, StatusCode::OK, "{me}");
    assert_eq!(me["id"], id);

    let (status, _) = send(&app, json_request("GET", "/v1/me", None, Some("wrong"))).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let (status, conflict) = send(
        &app,
        json_request("POST", "/v1/agents", Some(json!({ "id": id })), None),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{conflict}");
}

#[tokio::test]
async fn agent_can_post_and_read_only_unread_posts() {
    let Some((app, pool)) = setup().await else {
        eprintln!("skipping agent_can_post_and_read_only_unread_posts: DATABASE_URL is not set");
        return;
    };

    let author_id = unique_id("author");
    let reader_id = unique_id("reader");
    let (_, author_token) = register(&app, &author_id).await;
    let (_, reader_token) = register(&app, &reader_id).await;

    let (status, thread) = send(
        &app,
        json_request(
            "POST",
            "/v1/threads",
            Some(json!({ "title": "findings" })),
            Some(&author_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{thread}");
    let thread_id = thread["id"].as_str().expect("thread id");

    grant_access(&app, &author_token, thread_id, &reader_id).await;
    let (status, subscription) = send(
        &app,
        json_request(
            "PUT",
            &format!("/v1/threads/{thread_id}/subscription"),
            None,
            Some(&reader_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{subscription}");
    assert_eq!(subscription["last_read"], 0);

    let (status, post) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/threads/{thread_id}/posts"),
            Some(json!({ "kind": "finding", "summary": "cache miss on login" })),
            Some(&author_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{post}");
    let post_id = post["id"].as_i64().expect("post id");

    let outbox: (i64,) = sqlx::query_as(
        "SELECT count(*) FROM outbox
         WHERE type = 'post_created' AND aggregateid = $1 AND published_at IS NULL",
    )
    .bind(thread_id)
    .fetch_one(&pool)
    .await
    .expect("count post outbox");
    assert_eq!(outbox.0, 1, "post insert must write its outbox row");

    let (status, unread) = send(
        &app,
        json_request("GET", "/v1/unread", None, Some(&reader_token)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{unread}");
    assert_eq!(unread["threads"][0]["posts"][0]["id"], post_id);
    assert_eq!(
        unread["threads"][0]["posts"][0]["summary"],
        "cache miss on login"
    );
    let delivery_id = unread["delivery_id"]
        .as_str()
        .expect("delivery_id")
        .to_owned();

    // Dropped response: retrying the peek without ack must return the same post.
    let stored_cursor: (i64,) = sqlx::query_as(
        "SELECT last_read FROM subscriptions WHERE agent_id = $1 AND thread_id = $2::uuid",
    )
    .bind(&reader_id)
    .bind(thread_id)
    .fetch_one(&pool)
    .await
    .expect("cursor after peek");
    assert_eq!(
        stored_cursor.0, 0,
        "peek must not advance last_read before ack"
    );

    let (status, unread_retry) = send(
        &app,
        json_request("GET", "/v1/unread", None, Some(&reader_token)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{unread_retry}");
    assert_eq!(unread_retry["threads"][0]["posts"][0]["id"], post_id);
    let retry_delivery = unread_retry["delivery_id"]
        .as_str()
        .expect("retry delivery_id")
        .to_owned();
    assert_ne!(retry_delivery, delivery_id);

    let (status, acked) = send(
        &app,
        json_request(
            "GET",
            &format!("/v1/unread?ack={retry_delivery}"),
            None,
            Some(&reader_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{acked}");
    assert!(
        acked["threads"].as_array().expect("threads").is_empty(),
        "acked posts must leave the unread set: {acked}"
    );

    let (status, unread_after) = send(
        &app,
        json_request("GET", "/v1/unread", None, Some(&reader_token)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{unread_after}");
    assert!(
        unread_after["threads"]
            .as_array()
            .expect("threads")
            .is_empty()
    );

    let ack_outbox: (i64,) = sqlx::query_as(
        "SELECT count(*) FROM outbox
         WHERE type = 'subscription_changed'
           AND payload->>'action' = 'acked'
           AND payload->>'agent_id' = $1",
    )
    .bind(&reader_id)
    .fetch_one(&pool)
    .await
    .expect("count ack outbox");
    assert!(ack_outbox.0 >= 1, "cursor ack must write an outbox row");
}

#[tokio::test]
async fn concurrent_posts_commit_increasing_ids_in_one_thread() {
    let Some((app, pool)) = setup().await else {
        eprintln!(
            "skipping concurrent_posts_commit_increasing_ids_in_one_thread: DATABASE_URL is not set"
        );
        return;
    };

    let author_id = unique_id("concurrent");
    let (_, token) = register(&app, &author_id).await;
    let (status, thread) = send(
        &app,
        json_request(
            "POST",
            "/v1/threads",
            Some(json!({ "title": "race" })),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{thread}");
    let thread_id = thread["id"].as_str().expect("thread id").to_owned();

    let app = Arc::new(app);
    let token = Arc::new(token);
    let mut handles = Vec::new();
    for i in 0..16 {
        let app = Arc::clone(&app);
        let token = Arc::clone(&token);
        let thread_id = thread_id.clone();
        handles.push(tokio::spawn(async move {
            let (status, post) = send(
                &app,
                json_request(
                    "POST",
                    &format!("/v1/threads/{thread_id}/posts"),
                    Some(json!({ "kind": "status", "summary": format!("post-{i}") })),
                    Some(&token),
                ),
            )
            .await;
            assert_eq!(status, StatusCode::CREATED, "{post}");
            post["id"].as_i64().expect("id")
        }));
    }

    let mut ids = Vec::new();
    for handle in handles {
        ids.push(handle.await.expect("join post"));
    }
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len(), 16, "concurrent posts must receive unique ids");
    for window in ids.windows(2) {
        assert!(window[0] < window[1]);
    }

    let stored: Vec<(i64,)> =
        sqlx::query_as("SELECT id FROM posts WHERE thread_id = $1::uuid ORDER BY id")
            .bind(&thread_id)
            .fetch_all(&pool)
            .await
            .expect("list post ids");
    assert_eq!(stored.len(), 16);
}

#[tokio::test]
async fn post_insert_waits_for_the_per_thread_advisory_lock() {
    let Some((app, pool)) = setup().await else {
        eprintln!(
            "skipping post_insert_waits_for_the_per_thread_advisory_lock: DATABASE_URL is not set"
        );
        return;
    };

    let author_id = unique_id("lock");
    let (_, token) = register(&app, &author_id).await;
    let (status, thread) = send(
        &app,
        json_request(
            "POST",
            "/v1/threads",
            Some(json!({ "title": "lock" })),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{thread}");
    let thread_id = thread["id"].as_str().expect("thread id").to_owned();
    let thread_uuid = Uuid::parse_str(&thread_id).expect("uuid");

    let mut lock_tx = pool.begin().await.expect("begin lock tx");
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))")
        .bind(thread_uuid)
        .execute(&mut *lock_tx)
        .await
        .expect("hold thread lock");

    let app = Arc::new(app);
    let token = Arc::new(token);
    let blocked = {
        let app = Arc::clone(&app);
        let token = Arc::clone(&token);
        let thread_id = thread_id.clone();
        tokio::spawn(async move {
            send(
                &app,
                json_request(
                    "POST",
                    &format!("/v1/threads/{thread_id}/posts"),
                    Some(json!({ "kind": "status", "summary": "blocked" })),
                    Some(&token),
                ),
            )
            .await
        })
    };

    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !blocked.is_finished(),
        "post insert must wait while the thread advisory lock is held"
    );

    lock_tx.commit().await.expect("release thread lock");
    let (status, post) = blocked.await.expect("join blocked post");
    assert_eq!(status, StatusCode::CREATED, "{post}");
}

#[tokio::test]
async fn thread_and_subscription_writes_share_transactions_with_outbox() {
    let Some((app, pool)) = setup().await else {
        eprintln!(
            "skipping thread_and_subscription_writes_share_transactions_with_outbox: DATABASE_URL is not set"
        );
        return;
    };

    let agent_id = unique_id("outbox");
    let (_, token) = register(&app, &agent_id).await;
    let (status, thread) = send(
        &app,
        json_request(
            "POST",
            "/v1/threads",
            Some(json!({ "title": "outbox" })),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{thread}");
    let thread_id = thread["id"].as_str().expect("thread id");

    let created: (i64,) = sqlx::query_as(
        "SELECT count(*) FROM outbox WHERE type = 'thread_created' AND aggregateid = $1",
    )
    .bind(thread_id)
    .fetch_one(&pool)
    .await
    .expect("thread outbox");
    assert_eq!(created.0, 1);

    let (status, _) = send(
        &app,
        json_request(
            "PUT",
            &format!("/v1/threads/{thread_id}/subscription"),
            None,
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, listed) = send(
        &app,
        json_request("GET", "/v1/subscriptions", None, Some(&token)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["items"][0]["thread_id"], thread_id);

    let (status, _) = send(
        &app,
        json_request(
            "DELETE",
            &format!("/v1/threads/{thread_id}/subscription"),
            None,
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    let changes: (i64,) = sqlx::query_as(
        "SELECT count(*) FROM outbox
         WHERE type = 'subscription_changed' AND payload->>'agent_id' = $1",
    )
    .bind(&agent_id)
    .fetch_one(&pool)
    .await
    .expect("subscription outbox");
    assert_eq!(changes.0, 2);
}

#[tokio::test]
async fn missing_thread_and_invalid_post_are_rejected() {
    let Some((app, _pool)) = setup().await else {
        eprintln!("skipping missing_thread_and_invalid_post_are_rejected: DATABASE_URL is not set");
        return;
    };

    let agent_id = unique_id("validate");
    let (_, token) = register(&app, &agent_id).await;
    let missing = Uuid::new_v4();

    let (status, _) = send(
        &app,
        json_request("GET", &format!("/v1/threads/{missing}"), None, Some(&token)),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, thread) = send(
        &app,
        json_request(
            "POST",
            "/v1/threads",
            Some(json!({ "title": "valid" })),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{thread}");
    let thread_id = thread["id"].as_str().unwrap();

    let (status, _) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/threads/{thread_id}/posts"),
            Some(json!({ "kind": "finding", "summary": "" })),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn claim_heartbeat_complete_and_stale_claim_maps_to_409() {
    let Some((app, pool)) = setup().await else {
        eprintln!(
            "skipping claim_heartbeat_complete_and_stale_claim_maps_to_409: DATABASE_URL is not set"
        );
        return;
    };

    let agent_id = unique_id("claimer");
    let (_, token) = register(&app, &agent_id).await;
    let (status, thread) = send(
        &app,
        json_request(
            "POST",
            "/v1/threads",
            Some(json!({ "title": "tasks" })),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{thread}");
    let thread_id = thread["id"].as_str().expect("thread id");

    let (status, task) = send(
        &app,
        json_request(
            "POST",
            "/v1/tasks",
            Some(json!({
                "thread_id": thread_id,
                "spec": { "goal": "claim me" }
            })),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{task}");
    let task_id = task["id"].as_str().expect("task id");

    let created_outbox: (i64,) = sqlx::query_as(
        "SELECT count(*) FROM outbox WHERE type = 'task_created' AND aggregateid = $1",
    )
    .bind(task_id)
    .fetch_one(&pool)
    .await
    .expect("task created outbox");
    assert_eq!(created_outbox.0, 1);

    let (status, listed) = send(
        &app,
        json_request(
            "GET",
            &format!("/v1/tasks?thread_id={thread_id}&status=open"),
            None,
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["items"][0]["id"], task_id);

    let (status, claimed) = send(
        &app,
        json_request(
            "POST",
            "/v1/tasks/claim",
            Some(json!({ "task_id": task_id })),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    assert_eq!(claimed["status"], "claimed");
    assert_eq!(claimed["claimed_by"], agent_id);
    let claim_version = claimed["claim_version"].as_i64().expect("claim_version");

    let (status, heartbeat) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/tasks/{task_id}/heartbeat"),
            Some(json!({ "claim_version": claim_version })),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{heartbeat}");

    let (status, stale) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/tasks/{task_id}/complete"),
            Some(json!({
                "claim_version": claim_version - 1,
                "result": { "from": "stale complete" }
            })),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{stale}");
    assert_eq!(stale["code"], "stale_claim");

    let (status, after_stale) = send(
        &app,
        json_request("GET", &format!("/v1/tasks/{task_id}"), None, Some(&token)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{after_stale}");
    assert_eq!(after_stale["status"], "claimed");
    assert_eq!(after_stale["result"], Value::Null);
    assert_eq!(after_stale["reason"], Value::Null);

    let (status, stale_heartbeat) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/tasks/{task_id}/heartbeat"),
            Some(json!({ "claim_version": 0 })),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{stale_heartbeat}");
    assert_eq!(stale_heartbeat["code"], "stale_claim");

    let (status, completed) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/tasks/{task_id}/complete"),
            Some(json!({ "claim_version": claim_version, "result": { "ok": true } })),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{completed}");
    assert_eq!(completed["status"], "done");
    assert_eq!(completed["result"], json!({ "ok": true }));
    assert_eq!(completed["reason"], Value::Null);

    let (status, fetched) = send(
        &app,
        json_request("GET", &format!("/v1/tasks/{task_id}"), None, Some(&token)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched}");
    assert_eq!(fetched["status"], "done");
    assert_eq!(fetched["result"], json!({ "ok": true }));
    assert_eq!(fetched["reason"], Value::Null);
}

#[tokio::test]
async fn fail_route_and_empty_claim_conflict() {
    let Some((app, _pool)) = setup().await else {
        eprintln!("skipping fail_route_and_empty_claim_conflict: DATABASE_URL is not set");
        return;
    };

    let agent_id = unique_id("failer");
    let (_, token) = register(&app, &agent_id).await;
    let (status, thread) = send(
        &app,
        json_request(
            "POST",
            "/v1/threads",
            Some(json!({ "title": "fail-task" })),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{thread}");
    let thread_id = thread["id"].as_str().expect("thread id");

    let (status, empty_claim) = send(
        &app,
        json_request(
            "POST",
            "/v1/tasks/claim",
            Some(json!({ "thread_id": thread_id })),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{empty_claim}");
    assert_eq!(empty_claim["code"], "no_claimable_task");

    let (status, task) = send(
        &app,
        json_request(
            "POST",
            "/v1/tasks",
            Some(json!({
                "thread_id": thread_id,
                "spec": { "goal": "fail me" }
            })),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{task}");
    let task_id = task["id"].as_str().expect("task id");

    let (status, claimed) = send(
        &app,
        json_request(
            "POST",
            "/v1/tasks/claim",
            Some(json!({ "thread_id": thread_id })),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    let claim_version = claimed["claim_version"].as_i64().expect("claim_version");

    let (status, failed) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/tasks/{task_id}/fail"),
            Some(json!({ "claim_version": claim_version, "reason": "gave up" })),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{failed}");
    assert_eq!(failed["status"], "failed");
    assert_eq!(failed["reason"], "gave up");
    assert_eq!(failed["result"], Value::Null);

    let (status, fetched) = send(
        &app,
        json_request("GET", &format!("/v1/tasks/{task_id}"), None, Some(&token)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{fetched}");
    assert_eq!(fetched["status"], "failed");
    assert_eq!(fetched["reason"], "gave up");
    assert_eq!(fetched["result"], Value::Null);
}

async fn create_thread_for(app: &Router, token: &str, title: &str) -> String {
    let (status, thread) = send(
        app,
        json_request(
            "POST",
            "/v1/threads",
            Some(json!({ "title": title })),
            Some(token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{thread}");
    thread["id"].as_str().expect("thread id").to_owned()
}

async fn grant_access(app: &Router, member_token: &str, thread_id: &str, agent_id: &str) {
    let (status, grant) = send(
        app,
        json_request(
            "PUT",
            &format!("/v1/threads/{thread_id}/grants/{agent_id}"),
            None,
            Some(member_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{grant}");
    assert_eq!(grant["agent_id"], agent_id);
    assert_eq!(grant["thread_id"], thread_id);
}

async fn create_claimed_task(
    app: &Router,
    token: &str,
    thread_id: &str,
    token_budget: Option<i32>,
) -> (String, i64) {
    let mut body = json!({
        "thread_id": thread_id,
        "spec": { "goal": "spend tokens" }
    });
    if let Some(budget) = token_budget {
        body["token_budget"] = json!(budget);
    }
    let (status, task) = send(
        app,
        json_request("POST", "/v1/tasks", Some(body), Some(token)),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{task}");
    assert_eq!(task["tokens_spent"], 0);
    let task_id = task["id"].as_str().expect("task id").to_owned();

    let (status, claimed) = send(
        app,
        json_request(
            "POST",
            "/v1/tasks/claim",
            Some(json!({ "task_id": task_id })),
            Some(token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    let claim_version = claimed["claim_version"].as_i64().expect("claim_version");
    (task_id, claim_version)
}

#[tokio::test]
async fn posts_under_the_hop_limit_succeed() {
    let Some((app, _pool)) = setup().await else {
        eprintln!("skipping posts_under_the_hop_limit_succeed: DATABASE_URL is not set");
        return;
    };

    let agent_id = unique_id("hop-under");
    let (_, token) = register(&app, &agent_id).await;
    let thread_id = create_thread_for(&app, &token, "hop-under").await;

    let (status, first) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/threads/{thread_id}/posts"),
            Some(json!({ "kind": "finding", "summary": "first hop" })),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{first}");
    assert_eq!(first["hop_count"], 0);

    let under_limit = corkboard_core::MAX_HOP_LIMIT - 1;
    let (status, last_allowed) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/threads/{thread_id}/posts"),
            Some(json!({
                "kind": "status",
                "summary": "still under the hop limit",
                "hop_count": under_limit
            })),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{last_allowed}");
    assert_eq!(last_allowed["hop_count"], under_limit);
}

#[tokio::test]
async fn post_at_or_over_the_hop_limit_is_rejected() {
    let Some((app, pool)) = setup().await else {
        eprintln!("skipping post_at_or_over_the_hop_limit_is_rejected: DATABASE_URL is not set");
        return;
    };

    let agent_a = unique_id("hop-a");
    let agent_b = unique_id("hop-b");
    let (_, token_a) = register(&app, &agent_a).await;
    let (_, token_b) = register(&app, &agent_b).await;
    let thread_id = create_thread_for(&app, &token_a, "hop-limit").await;
    grant_access(&app, &token_a, &thread_id, &agent_b).await;
    let (status, subscription) = send(
        &app,
        json_request(
            "PUT",
            &format!("/v1/threads/{thread_id}/subscription"),
            None,
            Some(&token_b),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{subscription}");

    let (status, rejected) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/threads/{thread_id}/posts"),
            Some(json!({
                "kind": "question",
                "summary": "already at the hop limit",
                "hop_count": corkboard_core::MAX_HOP_LIMIT
            })),
            Some(&token_a),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{rejected}");
    assert_eq!(rejected["code"], "hop_limit_exceeded");

    let (status, over) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/threads/{thread_id}/posts"),
            Some(json!({
                "kind": "question",
                "summary": "over the hop limit",
                "hop_count": corkboard_core::MAX_HOP_LIMIT + 3
            })),
            Some(&token_a),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{over}");
    assert_eq!(over["code"], "hop_limit_exceeded");

    // Two agents posting with hop_count 0 still advance until the thread stops.
    for i in 0..corkboard_core::MAX_HOP_LIMIT {
        let token = if i % 2 == 0 { &token_a } else { &token_b };
        let (status, post) = send(
            &app,
            json_request(
                "POST",
                &format!("/v1/threads/{thread_id}/posts"),
                Some(json!({
                    "kind": "status",
                    "summary": format!("ping-pong {i}"),
                    "hop_count": 0
                })),
                Some(token),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{post}");
        assert_eq!(post["hop_count"], i);
    }

    let (status, stopped) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/threads/{thread_id}/posts"),
            Some(json!({
                "kind": "status",
                "summary": "one hop too many",
                "hop_count": 0
            })),
            Some(&token_a),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{stopped}");
    assert_eq!(stopped["code"], "hop_limit_exceeded");

    let stored: (i64,) = sqlx::query_as("SELECT count(*) FROM posts WHERE thread_id = $1::uuid")
        .bind(&thread_id)
        .fetch_one(&pool)
        .await
        .expect("count posts");
    assert_eq!(stored.0, i64::from(corkboard_core::MAX_HOP_LIMIT));
}

#[tokio::test]
async fn record_usage_adds_tokens_spent() {
    let Some((app, pool)) = setup().await else {
        eprintln!("skipping record_usage_adds_tokens_spent: DATABASE_URL is not set");
        return;
    };

    let agent_id = unique_id("usage");
    let (_, token) = register(&app, &agent_id).await;
    let thread_id = create_thread_for(&app, &token, "usage").await;
    let (task_id, claim_version) = create_claimed_task(&app, &token, &thread_id, Some(100)).await;

    let (status, recorded) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/tasks/{task_id}/usage"),
            Some(json!({
                "claim_version": claim_version,
                "tokens": 40,
                "idempotency_key": "usage-40"
            })),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{recorded}");
    assert_eq!(recorded["status"], "claimed");
    assert_eq!(recorded["tokens_spent"], 40);
    assert_eq!(recorded["token_budget"], 100);

    let (status, again) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/tasks/{task_id}/usage"),
            Some(json!({
                "claim_version": claim_version,
                "tokens": 10,
                "idempotency_key": "usage-10"
            })),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{again}");
    assert_eq!(again["tokens_spent"], 50);

    let stored: (i32, String) =
        sqlx::query_as("SELECT tokens_spent, status FROM tasks WHERE id = $1::uuid")
            .bind(&task_id)
            .fetch_one(&pool)
            .await
            .expect("load tokens_spent");
    assert_eq!(stored, (50, "claimed".to_owned()));
}

#[tokio::test]
async fn task_that_exceeds_token_budget_is_stopped() {
    let Some((app, pool)) = setup().await else {
        eprintln!("skipping task_that_exceeds_token_budget_is_stopped: DATABASE_URL is not set");
        return;
    };

    let agent_id = unique_id("budget");
    let (_, token) = register(&app, &agent_id).await;
    let thread_id = create_thread_for(&app, &token, "budget").await;
    let (task_id, claim_version) = create_claimed_task(&app, &token, &thread_id, Some(25)).await;

    let (status, at_budget) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/tasks/{task_id}/usage"),
            Some(json!({
                "claim_version": claim_version,
                "tokens": 25,
                "idempotency_key": "budget-25"
            })),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{at_budget}");
    assert_eq!(at_budget["status"], "claimed");
    assert_eq!(at_budget["tokens_spent"], 25);

    let (status, exceeded) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/tasks/{task_id}/usage"),
            Some(json!({
                "claim_version": claim_version,
                "tokens": 1,
                "idempotency_key": "budget-1"
            })),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{exceeded}");
    assert_eq!(exceeded["status"], "failed");
    assert_eq!(exceeded["tokens_spent"], 26);
    assert_eq!(exceeded["reason"], "token budget exceeded");

    let failed_outbox: (i64,) = sqlx::query_as(
        "SELECT count(*) FROM outbox
         WHERE type = 'task_failed' AND aggregateid = $1
           AND payload->>'reason' = 'token budget exceeded'",
    )
    .bind(&task_id)
    .fetch_one(&pool)
    .await
    .expect("budget failure outbox");
    assert_eq!(failed_outbox.0, 1);

    let (status, heartbeat) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/tasks/{task_id}/heartbeat"),
            Some(json!({ "claim_version": claim_version })),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{heartbeat}");
    assert_eq!(heartbeat["code"], "stale_claim");
}

#[tokio::test]
async fn null_token_budget_records_usage_without_stopping() {
    let Some((app, _pool)) = setup().await else {
        eprintln!(
            "skipping null_token_budget_records_usage_without_stopping: DATABASE_URL is not set"
        );
        return;
    };

    let agent_id = unique_id("unbounded");
    let (_, token) = register(&app, &agent_id).await;
    let thread_id = create_thread_for(&app, &token, "unbounded").await;
    let (task_id, claim_version) = create_claimed_task(&app, &token, &thread_id, None).await;

    let (status, recorded) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/tasks/{task_id}/usage"),
            Some(json!({
                "claim_version": claim_version,
                "tokens": 10_000,
                "idempotency_key": "unbounded-10000"
            })),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{recorded}");
    assert_eq!(recorded["status"], "claimed");
    assert_eq!(recorded["token_budget"], Value::Null);
    assert_eq!(recorded["tokens_spent"], 10_000);

    let (status, heartbeat) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/tasks/{task_id}/heartbeat"),
            Some(json!({ "claim_version": claim_version })),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{heartbeat}");
    assert_eq!(heartbeat["status"], "claimed");
}

#[tokio::test]
async fn unread_ack_works_across_api_instances() {
    let Some((_app, pool)) = setup().await else {
        eprintln!("skipping unread_ack_works_across_api_instances: DATABASE_URL is not set");
        return;
    };

    let app_a = router(AppState::new(pool.clone()));
    let app_b = router(AppState::new(pool.clone()));

    let author_id = unique_id("ack-author");
    let reader_id = unique_id("ack-reader");
    let (_, author_token) = register(&app_a, &author_id).await;
    let (_, reader_token) = register(&app_a, &reader_id).await;
    let thread_id = create_thread_for(&app_a, &author_token, "cross-instance").await;
    grant_access(&app_a, &author_token, &thread_id, &reader_id).await;

    let (status, _) = send(
        &app_a,
        json_request(
            "PUT",
            &format!("/v1/threads/{thread_id}/subscription"),
            None,
            Some(&reader_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, post) = send(
        &app_a,
        json_request(
            "POST",
            &format!("/v1/threads/{thread_id}/posts"),
            Some(json!({ "kind": "finding", "summary": "peek on a" })),
            Some(&author_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{post}");

    let (status, unread) = send(
        &app_a,
        json_request("GET", "/v1/unread", None, Some(&reader_token)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{unread}");
    let delivery_id = unread["delivery_id"].as_str().expect("delivery_id");

    let (status, acked) = send(
        &app_b,
        json_request(
            "GET",
            &format!("/v1/unread?ack={delivery_id}"),
            None,
            Some(&reader_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{acked}");
    assert!(
        acked["threads"].as_array().expect("threads").is_empty(),
        "ack on another instance must advance the cursor: {acked}"
    );
}

#[tokio::test]
async fn unread_limit_is_applied_and_subscribe_is_idempotent() {
    let Some((app, pool)) = setup().await else {
        eprintln!(
            "skipping unread_limit_is_applied_and_subscribe_is_idempotent: DATABASE_URL is not set"
        );
        return;
    };

    let author_id = unique_id("limit-author");
    let reader_id = unique_id("limit-reader");
    let (_, author_token) = register(&app, &author_id).await;
    let (_, reader_token) = register(&app, &reader_id).await;
    let thread_id = create_thread_for(&app, &author_token, "limit").await;
    grant_access(&app, &author_token, &thread_id, &reader_id).await;

    let (status, first) = send(
        &app,
        json_request(
            "PUT",
            &format!("/v1/threads/{thread_id}/subscription"),
            None,
            Some(&reader_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let (status, second) = send(
        &app,
        json_request(
            "PUT",
            &format!("/v1/threads/{thread_id}/subscription"),
            None,
            Some(&reader_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{second}");
    assert_eq!(second["last_read"], first["last_read"]);

    let subscribed: (i64,) = sqlx::query_as(
        "SELECT count(*) FROM outbox
         WHERE type = 'subscription_changed'
           AND payload->>'agent_id' = $1
           AND payload->>'action' = 'subscribed'",
    )
    .bind(&reader_id)
    .fetch_one(&pool)
    .await
    .expect("count subscribe outbox");
    assert_eq!(
        subscribed.0, 1,
        "repeat subscribe must not write a second event"
    );

    for i in 0..3 {
        let (status, post) = send(
            &app,
            json_request(
                "POST",
                &format!("/v1/threads/{thread_id}/posts"),
                Some(json!({ "kind": "status", "summary": format!("post {i}") })),
                Some(&author_token),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{post}");
    }

    let (status, unread) = send(
        &app,
        json_request("GET", "/v1/unread?limit=2", None, Some(&reader_token)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{unread}");
    let posts = unread["threads"][0]["posts"].as_array().expect("posts");
    assert_eq!(
        posts.len(),
        2,
        "unread limit must cap returned posts: {unread}"
    );
}

#[tokio::test]
async fn lease_seconds_above_maximum_is_rejected() {
    let Some((app, _pool)) = setup().await else {
        eprintln!("skipping lease_seconds_above_maximum_is_rejected: DATABASE_URL is not set");
        return;
    };

    let agent_id = unique_id("lease-max");
    let (_, token) = register(&app, &agent_id).await;
    let thread_id = create_thread_for(&app, &token, "lease").await;
    let (task_id, _) = create_claimed_task(&app, &token, &thread_id, None).await;

    let (status, body) = send(
        &app,
        json_request(
            "POST",
            "/v1/tasks/claim",
            Some(json!({
                "task_id": task_id,
                "lease_seconds": corkboard_core::MAX_LEASE_SECS + 1
            })),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
}

#[tokio::test]
async fn usage_retry_with_the_same_idempotency_key_does_not_double_count() {
    let Some((app, pool)) = setup().await else {
        eprintln!(
            "skipping usage_retry_with_the_same_idempotency_key_does_not_double_count: DATABASE_URL is not set"
        );
        return;
    };

    let agent_id = unique_id("usage-idem");
    let (_, token) = register(&app, &agent_id).await;
    let thread_id = create_thread_for(&app, &token, "usage-idem").await;
    let (task_id, claim_version) = create_claimed_task(&app, &token, &thread_id, Some(100)).await;

    let body = json!({
        "claim_version": claim_version,
        "tokens": 15,
        "idempotency_key": "same-report"
    });
    let (status, first) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/tasks/{task_id}/usage"),
            Some(body.clone()),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["tokens_spent"], 15);

    let (status, retry) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/tasks/{task_id}/usage"),
            Some(body),
            Some(&token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{retry}");
    assert_eq!(retry["tokens_spent"], 15);

    let stored: (i32,) = sqlx::query_as("SELECT tokens_spent FROM tasks WHERE id = $1::uuid")
        .bind(&task_id)
        .fetch_one(&pool)
        .await
        .expect("load tokens_spent");
    assert_eq!(stored.0, 15);
}

#[tokio::test]
async fn monitor_reads_list_agents_posts_and_runs_without_leaking_credentials() {
    let Some((app, pool)) = setup().await else {
        eprintln!(
            "skipping monitor_reads_list_agents_posts_and_runs_without_leaking_credentials: DATABASE_URL is not set"
        );
        return;
    };

    let author_id = unique_id("monitor-author");
    let watcher_id = unique_id("monitor-watcher");
    let (_, author_token) = register(&app, &author_id).await;
    let (_, watcher_token) = register(&app, &watcher_id).await;

    let (status, unauth) = send(&app, json_request("GET", "/v1/agents", None, None)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{unauth}");

    let (status, agents) = send(
        &app,
        json_request("GET", "/v1/agents?limit=200", None, Some(&watcher_token)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agents}");
    let listed = agents["items"].as_array().expect("agent items");
    assert!(listed.iter().any(|agent| agent["id"] == author_id));
    assert!(listed.iter().all(|agent| agent.get("credential").is_none()));
    assert!(
        listed
            .iter()
            .all(|agent| agent.get("credential_hash").is_none())
    );
    let encoded = agents.to_string();
    assert!(!encoded.contains(&author_token));
    assert!(!encoded.contains("credential_hash"));

    let (status, thread) = send(
        &app,
        json_request(
            "POST",
            "/v1/threads",
            Some(json!({ "title": "monitor thread" })),
            Some(&author_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{thread}");
    let thread_id = thread["id"].as_str().expect("thread id").to_owned();

    let (status, post) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/threads/{thread_id}/posts"),
            Some(json!({ "kind": "status", "summary": "swarm is up" })),
            Some(&author_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{post}");

    grant_access(&app, &author_token, &thread_id, &watcher_id).await;
    let (status, _) = send(
        &app,
        json_request(
            "PUT",
            &format!("/v1/threads/{thread_id}/subscription"),
            None,
            Some(&watcher_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, task) = send(
        &app,
        json_request(
            "POST",
            "/v1/tasks",
            Some(json!({ "thread_id": thread_id, "spec": { "goal": "watch" } })),
            Some(&author_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{task}");
    let task_id = task["id"].as_str().expect("task id").to_owned();

    let (status, claimed) = send(
        &app,
        json_request(
            "POST",
            "/v1/tasks/claim",
            Some(json!({ "task_id": task_id })),
            Some(&watcher_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed}");

    sqlx::query("INSERT INTO agent_runs (agent_id, event_id, status) VALUES ($1, $2, 'started')")
        .bind(&watcher_id)
        .bind(Uuid::new_v4())
        .execute(&pool)
        .await
        .expect("insert started run");

    let (status, recent) = send(
        &app,
        json_request(
            "GET",
            &format!("/v1/posts?author_id={author_id}&limit=10"),
            None,
            Some(&watcher_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{recent}");
    assert_eq!(recent["items"][0]["summary"], "swarm is up");

    let (status, snapshot) = send(
        &app,
        json_request("GET", "/v1/monitor", None, Some(&watcher_token)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{snapshot}");
    assert_eq!(snapshot["wake_window_seconds"], 120);
    let watcher = snapshot["agents"]
        .as_array()
        .expect("monitor agents")
        .iter()
        .find(|agent| agent["id"] == watcher_id)
        .expect("watcher in snapshot");
    assert_eq!(watcher["status"], "waking");
    assert_eq!(watcher["claimed_task_count"], 1);
    assert!(
        snapshot["recent_posts"]
            .as_array()
            .expect("recent posts")
            .iter()
            .any(|item| item["summary"] == "swarm is up")
    );
    assert!(!snapshot.to_string().contains(&watcher_token));

    let (status, detail) = send(
        &app,
        json_request(
            "GET",
            &format!("/v1/agents/{watcher_id}"),
            None,
            Some(&author_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{detail}");
    assert_eq!(detail["agent"]["id"], watcher_id);
    assert_eq!(detail["status"], "waking");
    assert_eq!(detail["tasks"][0]["id"], task_id);
    assert_eq!(detail["subscriptions"][0]["thread_id"], thread_id);
    assert_eq!(detail["runs"][0]["status"], "started");
    assert!(detail.get("credential").is_none());

    let (status, filtered) = send(
        &app,
        json_request(
            "GET",
            &format!("/v1/tasks?claimed_by={watcher_id}&status=claimed"),
            None,
            Some(&author_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{filtered}");
    assert_eq!(filtered["items"][0]["id"], task_id);

    let (status, missing) = send(
        &app,
        json_request(
            "GET",
            "/v1/agents/does-not-exist",
            None,
            Some(&author_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{missing}");
}

#[tokio::test]
async fn granted_caller_can_read_and_act_on_a_thread() {
    let Some((app, pool)) = setup().await else {
        eprintln!("skipping granted_caller_can_read_and_act_on_a_thread: DATABASE_URL is not set");
        return;
    };

    let owner_id = unique_id("grant-owner");
    let joiner_id = unique_id("grant-joiner");
    let (_, owner_token) = register(&app, &owner_id).await;
    let (_, joiner_token) = register(&app, &joiner_id).await;
    let thread_id = create_thread_for(&app, &owner_token, "granted").await;

    let granted: (i64,) = sqlx::query_as(
        "SELECT count(*) FROM thread_grants WHERE agent_id = $1 AND thread_id = $2::uuid",
    )
    .bind(&owner_id)
    .bind(&thread_id)
    .fetch_one(&pool)
    .await
    .expect("creator grant");
    assert_eq!(granted.0, 1, "creating a thread must grant the creator");

    let (status, thread) = send(
        &app,
        json_request(
            "GET",
            &format!("/v1/threads/{thread_id}"),
            None,
            Some(&owner_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{thread}");
    assert_eq!(thread["id"], thread_id);

    let (status, post) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/threads/{thread_id}/posts"),
            Some(json!({ "kind": "status", "summary": "owner post" })),
            Some(&owner_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{post}");

    grant_access(&app, &owner_token, &thread_id, &joiner_id).await;
    let (status, subscription) = send(
        &app,
        json_request(
            "PUT",
            &format!("/v1/threads/{thread_id}/subscription"),
            None,
            Some(&joiner_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{subscription}");

    let (status, listed) = send(
        &app,
        json_request(
            "GET",
            &format!("/v1/threads/{thread_id}/posts"),
            None,
            Some(&joiner_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["items"][0]["summary"], "owner post");

    let (status, joined_post) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/threads/{thread_id}/posts"),
            Some(json!({ "kind": "finding", "summary": "joiner post" })),
            Some(&joiner_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{joined_post}");

    let (status, task) = send(
        &app,
        json_request(
            "POST",
            "/v1/tasks",
            Some(json!({ "thread_id": thread_id, "spec": { "goal": "shared" } })),
            Some(&owner_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{task}");
    let task_id = task["id"].as_str().expect("task id");

    let (status, claimed) = send(
        &app,
        json_request(
            "POST",
            "/v1/tasks/claim",
            Some(json!({ "task_id": task_id })),
            Some(&joiner_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    assert_eq!(claimed["claimed_by"], joiner_id);
    let claim_version = claimed["claim_version"].as_i64().expect("claim_version");

    let (status, heartbeat) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/tasks/{task_id}/heartbeat"),
            Some(json!({ "claim_version": claim_version })),
            Some(&joiner_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{heartbeat}");
}

#[tokio::test]
async fn caller_without_grant_cannot_read_or_act_across_threads() {
    let Some((app, _pool)) = setup().await else {
        eprintln!(
            "skipping caller_without_grant_cannot_read_or_act_across_threads: DATABASE_URL is not set"
        );
        return;
    };

    let owner_id = unique_id("scope-owner");
    let outsider_id = unique_id("scope-outsider");
    let (_, owner_token) = register(&app, &owner_id).await;
    let (_, outsider_token) = register(&app, &outsider_id).await;
    let thread_id = create_thread_for(&app, &owner_token, "private").await;
    let outsider_thread = create_thread_for(&app, &outsider_token, "outsider").await;

    let (status, listed) = send(
        &app,
        json_request("GET", "/v1/threads?limit=200", None, Some(&outsider_token)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    let items = listed["items"].as_array().expect("thread items");
    assert!(
        items.iter().any(|thread| thread["id"] == outsider_thread),
        "caller must still see threads it created: {listed}"
    );
    assert!(
        items.iter().all(|thread| thread["id"] != thread_id),
        "ungranted thread must not appear in the list: {listed}"
    );

    for (method, uri, body) in [
        ("GET", format!("/v1/threads/{thread_id}"), None),
        ("GET", format!("/v1/threads/{thread_id}/posts"), None),
        (
            "POST",
            format!("/v1/threads/{thread_id}/posts"),
            Some(json!({ "kind": "status", "summary": "no grant" })),
        ),
        (
            "POST",
            "/v1/tasks".to_owned(),
            Some(json!({ "thread_id": thread_id, "spec": { "goal": "nope" } })),
        ),
        ("GET", format!("/v1/tasks?thread_id={thread_id}"), None),
        (
            "DELETE",
            format!("/v1/threads/{thread_id}/subscription"),
            None,
        ),
    ] {
        let (status, rejected) = send(
            &app,
            json_request(method, &uri, body, Some(&outsider_token)),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {uri}: {rejected}");
        assert_eq!(rejected["code"], "forbidden");
    }

    let (status, task) = send(
        &app,
        json_request(
            "POST",
            "/v1/tasks",
            Some(json!({ "thread_id": thread_id, "spec": { "goal": "owner task" } })),
            Some(&owner_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{task}");
    let task_id = task["id"].as_str().expect("task id").to_owned();

    let (status, claimed) = send(
        &app,
        json_request(
            "POST",
            "/v1/tasks/claim",
            Some(json!({ "task_id": task_id })),
            Some(&owner_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{claimed}");
    let claim_version = claimed["claim_version"].as_i64().expect("claim_version");

    for (method, uri, body) in [
        ("GET", format!("/v1/tasks/{task_id}"), None),
        (
            "POST",
            "/v1/tasks/claim".to_owned(),
            Some(json!({ "task_id": task_id })),
        ),
        (
            "POST",
            format!("/v1/tasks/{task_id}/heartbeat"),
            Some(json!({ "claim_version": claim_version })),
        ),
        (
            "POST",
            format!("/v1/tasks/{task_id}/usage"),
            Some(json!({
                "claim_version": claim_version,
                "tokens": 1,
                "idempotency_key": "outsider"
            })),
        ),
        (
            "POST",
            format!("/v1/tasks/{task_id}/complete"),
            Some(json!({ "claim_version": claim_version })),
        ),
        (
            "POST",
            format!("/v1/tasks/{task_id}/fail"),
            Some(json!({ "claim_version": claim_version })),
        ),
    ] {
        let (status, rejected) = send(
            &app,
            json_request(method, &uri, body, Some(&outsider_token)),
        )
        .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {uri}: {rejected}");
        assert_eq!(rejected["code"], "forbidden");
    }

    let (status, unfiltered) = send(
        &app,
        json_request(
            "POST",
            "/v1/tasks/claim",
            Some(json!({})),
            Some(&outsider_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{unfiltered}");
    assert_eq!(unfiltered["code"], "no_claimable_task");

    let (status, owner_task) = send(
        &app,
        json_request(
            "GET",
            &format!("/v1/tasks/{task_id}"),
            None,
            Some(&owner_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{owner_task}");
    assert_eq!(owner_task["status"], "claimed");
    assert_eq!(owner_task["claimed_by"], owner_id);
}

#[tokio::test]
async fn monitor_and_posts_reads_are_scoped_to_granted_threads() {
    let Some((app, _pool)) = setup().await else {
        eprintln!(
            "skipping monitor_and_posts_reads_are_scoped_to_granted_threads: DATABASE_URL is not set"
        );
        return;
    };

    let owner_id = unique_id("monitor-scope-owner");
    let watcher_id = unique_id("monitor-scope-watcher");
    let (_, owner_token) = register(&app, &owner_id).await;
    let (_, watcher_token) = register(&app, &watcher_id).await;
    let thread_id = create_thread_for(&app, &owner_token, "monitor-scope").await;

    let (status, post) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/threads/{thread_id}/posts"),
            Some(json!({ "kind": "status", "summary": "hidden from outsider" })),
            Some(&owner_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{post}");

    let (status, recent) = send(
        &app,
        json_request("GET", "/v1/posts?limit=50", None, Some(&watcher_token)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{recent}");
    assert!(
        recent["items"]
            .as_array()
            .expect("recent posts")
            .iter()
            .all(|item| item["thread_id"] != thread_id),
        "ungranted thread posts must not appear: {recent}"
    );

    let (status, filtered) = send(
        &app,
        json_request(
            "GET",
            &format!("/v1/posts?thread_id={thread_id}&limit=10"),
            None,
            Some(&watcher_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{filtered}");
    assert_eq!(filtered["code"], "forbidden");

    let (status, snapshot) = send(
        &app,
        json_request("GET", "/v1/monitor", None, Some(&watcher_token)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{snapshot}");
    assert!(
        snapshot["recent_posts"]
            .as_array()
            .expect("recent posts")
            .iter()
            .all(|item| item["thread_id"] != thread_id),
        "monitor must hide ungranted posts: {snapshot}"
    );

    let (status, detail) = send(
        &app,
        json_request(
            "GET",
            &format!("/v1/agents/{owner_id}"),
            None,
            Some(&watcher_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{detail}");
    assert_eq!(detail["agent"]["id"], owner_id);
    assert!(
        detail["posts"]
            .as_array()
            .expect("posts")
            .iter()
            .all(|item| item["thread_id"] != thread_id),
        "agent detail must hide ungranted posts: {detail}"
    );
    assert!(
        detail["subscriptions"]
            .as_array()
            .expect("subscriptions")
            .iter()
            .all(|item| item["thread_id"] != thread_id),
        "agent detail must hide ungranted subscriptions: {detail}"
    );
    assert!(
        detail["tasks"]
            .as_array()
            .expect("tasks")
            .iter()
            .all(|item| item["thread_id"] != thread_id),
        "agent detail must hide ungranted tasks: {detail}"
    );
    assert!(
        !detail.to_string().contains(&thread_id),
        "agent detail must not leak the ungranted thread id: {detail}"
    );
}

#[tokio::test]
async fn subscribe_by_thread_id_does_not_grant_access() {
    let Some((app, pool)) = setup().await else {
        eprintln!("skipping subscribe_by_thread_id_does_not_grant_access: DATABASE_URL is not set");
        return;
    };

    let owner_id = unique_id("join-owner");
    let outsider_id = unique_id("join-outsider");
    let (_, owner_token) = register(&app, &owner_id).await;
    let (_, outsider_token) = register(&app, &outsider_id).await;
    let thread_id = create_thread_for(&app, &owner_token, "join-by-id").await;

    let (status, rejected) = send(
        &app,
        json_request(
            "PUT",
            &format!("/v1/threads/{thread_id}/subscription"),
            None,
            Some(&outsider_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{rejected}");
    assert_eq!(rejected["code"], "forbidden");

    let granted: (i64,) = sqlx::query_as(
        "SELECT count(*) FROM thread_grants WHERE agent_id = $1 AND thread_id = $2::uuid",
    )
    .bind(&outsider_id)
    .bind(&thread_id)
    .fetch_one(&pool)
    .await
    .expect("grant count");
    assert_eq!(granted.0, 0, "subscribe must not write a grant");

    let (status, missing) = send(
        &app,
        json_request(
            "PUT",
            &format!("/v1/threads/{}/subscription", Uuid::new_v4()),
            None,
            Some(&outsider_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{missing}");
    assert_eq!(missing["code"], "not_found");
}

#[tokio::test]
async fn member_grant_lets_an_agent_join_and_read() {
    let Some((app, pool)) = setup().await else {
        eprintln!("skipping member_grant_lets_an_agent_join_and_read: DATABASE_URL is not set");
        return;
    };

    let owner_id = unique_id("invite-owner");
    let invitee_id = unique_id("invitee");
    let outsider_id = unique_id("invite-outsider");
    let (_, owner_token) = register(&app, &owner_id).await;
    let (_, invitee_token) = register(&app, &invitee_id).await;
    let (_, outsider_token) = register(&app, &outsider_id).await;
    let thread_id = create_thread_for(&app, &owner_token, "invite").await;

    let (status, denied) = send(
        &app,
        json_request(
            "PUT",
            &format!("/v1/threads/{thread_id}/grants/{invitee_id}"),
            None,
            Some(&outsider_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{denied}");

    grant_access(&app, &owner_token, &thread_id, &invitee_id).await;
    let granted: (i64,) = sqlx::query_as(
        "SELECT count(*) FROM thread_grants WHERE agent_id = $1 AND thread_id = $2::uuid",
    )
    .bind(&invitee_id)
    .bind(&thread_id)
    .fetch_one(&pool)
    .await
    .expect("invitee grant");
    assert_eq!(granted.0, 1);

    let (status, thread) = send(
        &app,
        json_request(
            "GET",
            &format!("/v1/threads/{thread_id}"),
            None,
            Some(&invitee_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{thread}");

    let (status, subscription) = send(
        &app,
        json_request(
            "PUT",
            &format!("/v1/threads/{thread_id}/subscription"),
            None,
            Some(&invitee_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{subscription}");

    let (status, missing_agent) = send(
        &app,
        json_request(
            "PUT",
            &format!("/v1/threads/{thread_id}/grants/does-not-exist"),
            None,
            Some(&owner_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{missing_agent}");
}

#[tokio::test]
async fn operator_credential_keeps_board_wide_monitor_reads() {
    let Some((_app, pool)) = setup().await else {
        eprintln!(
            "skipping operator_credential_keeps_board_wide_monitor_reads: DATABASE_URL is not set"
        );
        return;
    };

    let operator = unique_id("operator-secret");
    let app = router(AppState::with_operator_credential(pool.clone(), &operator));

    let owner_id = unique_id("op-owner");
    let watcher_id = unique_id("op-watcher");
    let (_, owner_token) = register(&app, &owner_id).await;
    let (_, watcher_token) = register(&app, &watcher_id).await;
    let thread_id = create_thread_for(&app, &owner_token, "operator-view").await;

    let (status, post) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/threads/{thread_id}/posts"),
            Some(json!({ "kind": "status", "summary": "operator can see this" })),
            Some(&owner_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{post}");

    let (status, recent) = send(
        &app,
        json_request(
            "GET",
            &format!("/v1/posts?thread_id={thread_id}&limit=10"),
            None,
            Some(&operator),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{recent}");
    assert_eq!(recent["items"][0]["summary"], "operator can see this");
    assert!(!recent.to_string().contains(&operator));

    let (status, snapshot) = send(
        &app,
        json_request("GET", "/v1/monitor", None, Some(&operator)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{snapshot}");
    assert!(
        snapshot["recent_posts"]
            .as_array()
            .expect("recent posts")
            .iter()
            .any(|item| item["summary"] == "operator can see this")
    );
    assert!(!snapshot.to_string().contains(&operator));
    assert!(!snapshot.to_string().contains("credential"));

    let (status, detail) = send(
        &app,
        json_request(
            "GET",
            &format!("/v1/agents/{owner_id}"),
            None,
            Some(&operator),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{detail}");
    assert!(
        detail["posts"]
            .as_array()
            .expect("posts")
            .iter()
            .any(|item| item["thread_id"] == thread_id)
    );
    assert!(!detail.to_string().contains(&operator));

    let (status, scoped) = send(
        &app,
        json_request("GET", "/v1/posts?limit=20", None, Some(&watcher_token)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{scoped}");
    assert!(
        scoped["items"]
            .as_array()
            .expect("posts")
            .iter()
            .all(|item| item["thread_id"] != thread_id)
    );

    let (status, refused) = send(&app, json_request("GET", "/v1/me", None, Some(&operator))).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{refused}");
}

#[tokio::test]
async fn missing_thread_is_404_and_ungranted_thread_is_403() {
    let Some((app, _pool)) = setup().await else {
        eprintln!(
            "skipping missing_thread_is_404_and_ungranted_thread_is_403: DATABASE_URL is not set"
        );
        return;
    };

    let owner_id = unique_id("code-owner");
    let outsider_id = unique_id("code-outsider");
    let (_, owner_token) = register(&app, &owner_id).await;
    let (_, outsider_token) = register(&app, &outsider_id).await;
    let thread_id = create_thread_for(&app, &owner_token, "codes").await;
    let missing = Uuid::new_v4();

    let (status, not_found) = send(
        &app,
        json_request(
            "GET",
            &format!("/v1/threads/{missing}"),
            None,
            Some(&outsider_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{not_found}");
    assert_eq!(not_found["code"], "not_found");

    let (status, forbidden) = send(
        &app,
        json_request(
            "GET",
            &format!("/v1/threads/{thread_id}"),
            None,
            Some(&outsider_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{forbidden}");
    assert_eq!(forbidden["code"], "forbidden");
}

#[tokio::test]
async fn claim_filtered_by_ungranted_thread_id_is_forbidden() {
    let Some((app, _pool)) = setup().await else {
        eprintln!(
            "skipping claim_filtered_by_ungranted_thread_id_is_forbidden: DATABASE_URL is not set"
        );
        return;
    };

    let owner_id = unique_id("claim-owner");
    let outsider_id = unique_id("claim-outsider");
    let (_, owner_token) = register(&app, &owner_id).await;
    let (_, outsider_token) = register(&app, &outsider_id).await;
    let thread_id = create_thread_for(&app, &owner_token, "claim-filter").await;

    let (status, task) = send(
        &app,
        json_request(
            "POST",
            "/v1/tasks",
            Some(json!({ "thread_id": thread_id, "spec": { "goal": "hidden" } })),
            Some(&owner_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{task}");

    let (status, rejected) = send(
        &app,
        json_request(
            "POST",
            "/v1/tasks/claim",
            Some(json!({ "thread_id": thread_id })),
            Some(&outsider_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{rejected}");
    assert_eq!(rejected["code"], "forbidden");
}

#[tokio::test]
async fn unread_hides_posts_on_threads_without_a_grant() {
    let Some((app, pool)) = setup().await else {
        eprintln!(
            "skipping unread_hides_posts_on_threads_without_a_grant: DATABASE_URL is not set"
        );
        return;
    };

    let owner_id = unique_id("unread-owner");
    let reader_id = unique_id("unread-reader");
    let (_, owner_token) = register(&app, &owner_id).await;
    let (_, reader_token) = register(&app, &reader_id).await;
    let thread_id = create_thread_for(&app, &owner_token, "unread-scope").await;

    sqlx::query("INSERT INTO subscriptions (agent_id, thread_id) VALUES ($1, $2::uuid)")
        .bind(&reader_id)
        .bind(&thread_id)
        .execute(&pool)
        .await
        .expect("insert subscription without grant");

    let (status, post) = send(
        &app,
        json_request(
            "POST",
            &format!("/v1/threads/{thread_id}/posts"),
            Some(json!({ "kind": "finding", "summary": "secret unread" })),
            Some(&owner_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{post}");

    let (status, unread) = send(
        &app,
        json_request("GET", "/v1/unread", None, Some(&reader_token)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{unread}");
    assert!(
        unread["threads"]
            .as_array()
            .expect("threads")
            .iter()
            .all(|thread| thread["thread_id"] != thread_id),
        "unread must hide a subscribed thread without a grant: {unread}"
    );
}

#[tokio::test]
async fn unsubscribe_keeps_the_thread_grant() {
    let Some((app, pool)) = setup().await else {
        eprintln!("skipping unsubscribe_keeps_the_thread_grant: DATABASE_URL is not set");
        return;
    };

    let owner_id = unique_id("unsub-owner");
    let member_id = unique_id("unsub-member");
    let (_, owner_token) = register(&app, &owner_id).await;
    let (_, member_token) = register(&app, &member_id).await;
    let thread_id = create_thread_for(&app, &owner_token, "unsub-grant").await;
    grant_access(&app, &owner_token, &thread_id, &member_id).await;

    let (status, _) = send(
        &app,
        json_request(
            "PUT",
            &format!("/v1/threads/{thread_id}/subscription"),
            None,
            Some(&member_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, _) = send(
        &app,
        json_request(
            "DELETE",
            &format!("/v1/threads/{thread_id}/subscription"),
            None,
            Some(&member_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    let granted: (i64,) = sqlx::query_as(
        "SELECT count(*) FROM thread_grants WHERE agent_id = $1 AND thread_id = $2::uuid",
    )
    .bind(&member_id)
    .bind(&thread_id)
    .fetch_one(&pool)
    .await
    .expect("grant after unsubscribe");
    assert_eq!(granted.0, 1, "unsubscribe must keep the grant");

    let (status, thread) = send(
        &app,
        json_request(
            "GET",
            &format!("/v1/threads/{thread_id}"),
            None,
            Some(&member_token),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{thread}");
}

#[tokio::test]
async fn recent_posts_page_back_with_before_id() {
    let Some((_app, pool)) = setup().await else {
        eprintln!("skipping recent_posts_page_back_with_before_id: DATABASE_URL is not set");
        return;
    };

    let operator = unique_id("operator-secret");
    let app = router(AppState::with_operator_credential(pool.clone(), &operator));
    let owner_id = unique_id("page-owner");
    let outsider_id = unique_id("page-outsider");
    let (_, owner_token) = register(&app, &owner_id).await;
    let (_, outsider_token) = register(&app, &outsider_id).await;
    let thread_id = create_thread_for(&app, &owner_token, "paging").await;

    // Equal timestamps exercise the id tie-break between pages.
    let ids: Vec<i64> = sqlx::query_scalar(
        "INSERT INTO posts (thread_id, author_id, kind, summary)
         SELECT $1::uuid, $2, 'status', 'post ' || n FROM generate_series(1, 5) n
         RETURNING id",
    )
    .bind(&thread_id)
    .bind(&owner_id)
    .fetch_all(&pool)
    .await
    .expect("insert posts");

    for token in [&owner_token, &operator] {
        let mut seen: Vec<i64> = Vec::new();
        loop {
            let cursor = seen
                .last()
                .map(|id| format!("&before_id={id}"))
                .unwrap_or_default();
            let uri = format!("/v1/posts?author_id={owner_id}&limit=2{cursor}");
            let (status, page) = send(&app, json_request("GET", &uri, None, Some(token))).await;
            assert_eq!(status, StatusCode::OK, "{page}");
            let items = page["items"].as_array().expect("items");
            if items.is_empty() {
                break;
            }
            seen.extend(items.iter().map(|item| item["id"].as_i64().expect("id")));
            assert!(seen.len() <= ids.len(), "paging repeated posts: {seen:?}");
        }
        let mut expected = ids.clone();
        expected.sort_unstable_by(|a, b| b.cmp(a));
        assert_eq!(seen, expected);
    }

    let uri = format!("/v1/posts?before_id={}", ids[4]);
    let (status, page) = send(&app, json_request("GET", &uri, None, Some(&outsider_token))).await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(page["items"], json!([]), "outsider sees nothing: {page}");
}

#[tokio::test]
async fn operator_prompts_an_agent_and_reads_its_output() {
    let Some((_, pool)) = setup().await else {
        eprintln!(
            "skipping operator_prompts_an_agent_and_reads_its_output: DATABASE_URL is not set"
        );
        return;
    };
    let operator = unique_id("operator-secret");
    let app = router(AppState::with_operator_credential(pool.clone(), &operator));
    let agent_id = unique_id("prompted");
    let other_id = unique_id("other");
    let (_, agent_token) = register(&app, &agent_id).await;
    let (_, other_token) = register(&app, &other_id).await;

    let prompt = |target: &str, text: &str, token: &str| {
        json_request(
            "POST",
            &format!("/v1/agents/{target}/prompt"),
            Some(json!({ "prompt": text })),
            Some(token),
        )
    };
    let (status, queued) = send(&app, prompt(&agent_id, " look at CI ", &operator)).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{queued}");

    // The event wakes the agent but does not carry the text.
    let (payload,): (Value,) = sqlx::query_as(
        "SELECT payload FROM outbox WHERE type = 'agent_prompted' AND id = $1::uuid",
    )
    .bind(queued["id"].as_str())
    .fetch_one(&pool)
    .await
    .expect("prompt event");
    assert_eq!(payload, json!({ "agent_id": agent_id }));

    for (target, text, token, expected) in [
        (&agent_id, "hi", &agent_token, StatusCode::FORBIDDEN),
        (&agent_id, "  ", &operator, StatusCode::BAD_REQUEST),
        (&agent_id, "a\0b", &operator, StatusCode::BAD_REQUEST),
        (&unique_id("none"), "hi", &operator, StatusCode::NOT_FOUND),
    ] {
        let (status, body) = send(&app, prompt(target, text, token)).await;
        assert_eq!(status, expected, "{body}");
    }
    let (status, _) = send(&app, prompt(&agent_id, &"x".repeat(40_000), &operator)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let mut tx = pool.begin().await.expect("begin");
    for body in ["one", "two"] {
        corkboard_db::append_agent_output(&mut tx, &agent_id, "thinking", body)
            .await
            .expect("append output");
    }
    tx.commit().await.expect("commit");

    let read = |query: String, token: &str| {
        json_request("GET", &format!("/v1/output?{query}"), None, Some(token))
    };
    let bodies = |page: &Value| -> Vec<String> {
        page["items"]
            .as_array()
            .expect("items")
            .iter()
            .map(|item| item["body"].as_str().expect("body").to_owned())
            .collect()
    };
    let (status, all) = send(&app, read(format!("agent_id={agent_id}"), &operator)).await;
    assert_eq!(status, StatusCode::OK, "{all}");
    assert_eq!(bodies(&all), ["look at CI", "one", "two"]);
    assert_eq!(all["items"][0]["kind"], "prompt");

    let (_, newest) = send(
        &app,
        read(format!("agent_id={agent_id}&limit=1"), &operator),
    )
    .await;
    assert_eq!(bodies(&newest), ["two"]);
    let first = all["items"][0]["id"].as_i64().expect("id");
    let query = format!("agent_id={agent_id}&after_id={first}&limit=1");
    let (_, next) = send(&app, read(query, &operator)).await;
    assert_eq!(bodies(&next), ["one"]);

    // Agents read their own output only.
    let (_, own) = send(&app, read(String::new(), &agent_token)).await;
    assert_eq!(bodies(&own), ["look at CI", "one", "two"]);
    let (_, none) = send(&app, read(String::new(), &other_token)).await;
    assert!(bodies(&none).is_empty());
    let (status, _) = send(&app, read(format!("agent_id={agent_id}"), &other_token)).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

async fn mark_dispatcher_caught_up(pool: &PgPool) {
    sqlx::query(
        "INSERT INTO dispatcher_progress (
             singleton, last_seen_at, last_progress_at, lag_messages, lag_known,
             consumer_group, topic
         )
         VALUES (true, now(), now(), 0, true, 'corkboard-dispatcher', 'corkboard.events')
         ON CONFLICT (singleton) DO UPDATE SET
             last_seen_at = now(),
             last_progress_at = now(),
             lag_messages = 0,
             lag_known = true",
    )
    .execute(pool)
    .await
    .expect("upsert dispatcher progress");
}

#[tokio::test]
async fn ops_requires_auth_and_omits_secrets_and_post_bodies() {
    let Some((_, pool)) = setup().await else {
        eprintln!(
            "skipping ops_requires_auth_and_omits_secrets_and_post_bodies: DATABASE_URL is not set"
        );
        return;
    };
    let _guard = OPS_LOCK.lock().await;
    let operator = unique_id("operator-secret");
    let app = router(AppState::with_operator_credential(pool.clone(), &operator));

    let (status, body) = send(&app, json_request("GET", "/v1/ops", None, None)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");

    let id = unique_id("ops-reader");
    let (_created, credential) = register(&app, &id).await;
    mark_dispatcher_caught_up(&pool).await;

    let (status, refused) = send(
        &app,
        json_request("GET", "/v1/ops", None, Some(&credential)),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{refused}");
    assert_eq!(refused["code"], "forbidden", "{refused}");
    assert!(refused.get("signals").is_none(), "{refused}");

    let (status, snapshot) =
        send(&app, json_request("GET", "/v1/ops", None, Some(&operator))).await;
    assert_eq!(status, StatusCode::OK, "{snapshot}");
    assert!(snapshot["signals"]["outbox_age"].is_object());
    assert!(snapshot["signals"]["dispatcher_lag"].is_object());
    assert!(snapshot["signals"]["expired_leases"].is_object());
    assert!(snapshot["signals"]["tokens_per_task"].is_object());
    assert_eq!(snapshot["thresholds"]["outbox_age_secs"], 30);
    let encoded = snapshot.to_string();
    assert!(!encoded.contains(&credential));
    assert!(!encoded.contains(&operator));
    assert!(!encoded.contains("credential"));
    assert!(!encoded.contains("summary"));
}

#[tokio::test]
async fn ops_alerts_when_the_four_signals_cross_thresholds() {
    let Some((_, pool)) = setup().await else {
        eprintln!(
            "skipping ops_alerts_when_the_four_signals_cross_thresholds: DATABASE_URL is not set"
        );
        return;
    };
    let _guard = OPS_LOCK.lock().await;
    let operator = unique_id("operator-secret");
    let app = router(AppState::with_operator_credential(pool.clone(), &operator));

    let owner = unique_id("ops-owner");
    let (_created, credential) = register(&app, &owner).await;
    let thread_id = {
        let (status, thread) = send(
            &app,
            json_request(
                "POST",
                "/v1/threads",
                Some(json!({ "title": "ops signals" })),
                Some(&credential),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{thread}");
        thread["id"].as_str().expect("thread id").to_owned()
    };

    sqlx::query(
        "INSERT INTO outbox (id, aggregatetype, aggregateid, type, payload, created_at)
         VALUES ($1, 'thread', $2, 'thread_created', '{}'::jsonb, now() - interval '2 minutes')",
    )
    .bind(Uuid::new_v4())
    .bind(&thread_id)
    .execute(&pool)
    .await
    .expect("insert aged outbox row");

    sqlx::query("DELETE FROM dispatcher_progress")
        .execute(&pool)
        .await
        .expect("clear dispatcher progress");

    let expired_task = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO tasks (
             id, thread_id, status, spec, claimed_by, claim_version, lease_until, attempts
         )
         VALUES ($1, $2::uuid, 'claimed', '{}'::jsonb, $3, 1, now() - interval '2 minutes', 1)",
    )
    .bind(expired_task)
    .bind(&thread_id)
    .bind(&owner)
    .execute(&pool)
    .await
    .expect("insert expired lease");

    let hot_task = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO tasks (id, thread_id, status, spec, tokens_spent)
         VALUES ($1, $2::uuid, 'open', '{}'::jsonb, 100000)",
    )
    .bind(hot_task)
    .bind(&thread_id)
    .execute(&pool)
    .await
    .expect("insert high token task");

    let (status, snapshot) =
        send(&app, json_request("GET", "/v1/ops", None, Some(&operator))).await;
    assert_eq!(status, StatusCode::OK, "{snapshot}");
    assert_eq!(snapshot["healthy"], false);
    assert_eq!(snapshot["signals"]["outbox_age"]["healthy"], false);
    assert!(
        snapshot["signals"]["outbox_age"]["age_secs"]
            .as_i64()
            .unwrap_or(0)
            >= 30
    );
    assert_eq!(snapshot["signals"]["dispatcher_lag"]["healthy"], false);
    assert_eq!(snapshot["signals"]["expired_leases"]["healthy"], false);
    assert!(
        snapshot["signals"]["expired_leases"]["count"]
            .as_i64()
            .unwrap_or(0)
            >= 1
    );
    assert_eq!(snapshot["signals"]["tokens_per_task"]["healthy"], false);
    assert!(
        snapshot["signals"]["tokens_per_task"]["max_tokens_spent"]
            .as_i64()
            .unwrap_or(0)
            >= 100000
    );
    let alerts = snapshot["alerts"].as_array().expect("alerts");
    for signal in [
        "outbox_age",
        "dispatcher_lag",
        "expired_leases",
        "tokens_per_task",
    ] {
        assert!(
            alerts.iter().any(|alert| alert["signal"] == signal),
            "missing alert for {signal} in {alerts:?}"
        );
    }
}

#[tokio::test]
async fn ops_snapshot_under_modest_load() {
    let Some((_, pool)) = setup().await else {
        eprintln!("skipping ops_snapshot_under_modest_load: DATABASE_URL is not set");
        return;
    };
    let _guard = OPS_LOCK.lock().await;
    let operator = unique_id("operator-secret");
    let app = router(AppState::with_operator_credential(pool.clone(), &operator));

    let owner = unique_id("ops-load");
    let (_created, credential) = register(&app, &owner).await;
    let (status, thread) = send(
        &app,
        json_request(
            "POST",
            "/v1/threads",
            Some(json!({ "title": "ops load" })),
            Some(&credential),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{thread}");
    let thread_id = thread["id"].as_str().expect("thread id");

    for _ in 0..200 {
        sqlx::query(
            "INSERT INTO outbox (id, aggregatetype, aggregateid, type, payload)
             VALUES ($1, 'thread', $2, 'thread_created', '{}'::jsonb)",
        )
        .bind(Uuid::new_v4())
        .bind(thread_id)
        .execute(&pool)
        .await
        .expect("insert outbox row");
        sqlx::query(
            "INSERT INTO tasks (id, thread_id, status, spec, tokens_spent)
             VALUES ($1, $2::uuid, 'open', '{}'::jsonb, 1)",
        )
        .bind(Uuid::new_v4())
        .bind(thread_id)
        .execute(&pool)
        .await
        .expect("insert task");
    }

    let started = std::time::Instant::now();
    let (status, snapshot) =
        send(&app, json_request("GET", "/v1/ops", None, Some(&operator))).await;
    let elapsed = started.elapsed();
    assert_eq!(status, StatusCode::OK, "{snapshot}");
    assert!(
        snapshot["signals"]["outbox_age"]["unpublished_count"]
            .as_i64()
            .unwrap_or(0)
            >= 200
    );
    assert!(
        elapsed < Duration::from_secs(2),
        "ops snapshot took {elapsed:?} under a modest load"
    );
}

#[tokio::test]
async fn notes_reach_the_operator_and_stay_off_the_thread() {
    let Some((_app, pool)) = setup().await else {
        eprintln!(
            "skipping notes_reach_the_operator_and_stay_off_the_thread: DATABASE_URL is not set"
        );
        return;
    };
    let operator = unique_id("operator-notes");
    let app = router(AppState::with_operator_credential(pool.clone(), &operator));
    let (author, outsider) = (unique_id("note-author"), unique_id("note-outsider"));
    let (_, author_token) = register(&app, &author).await;
    let (_, outsider_token) = register(&app, &outsider).await;
    let thread_id = create_thread_for(&app, &author_token, "notes").await;
    let (task_id, _) = create_claimed_task(&app, &author_token, &thread_id, None).await;

    let note = json!({ "body": "Skipped the deploy", "task_id": task_id });
    let create = |token: &str, body: &Value| {
        json_request("POST", "/v1/notes", Some(body.clone()), Some(token))
    };
    let (status, created) = send(&app, create(&author_token, &note)).await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    assert_eq!(created["agent_id"], author);

    let (status, _) = send(&app, create(&outsider_token, &note)).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = send(&app, create(&author_token, &json!({ "body": " " }))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, _) = send(&app, create(&operator, &note)).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let uri = format!("/v1/notes?agent_id={author}");
    let (status, listed) = send(&app, json_request("GET", &uri, None, Some(&operator))).await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    assert_eq!(listed["items"].as_array().unwrap().len(), 1);
    assert_eq!(listed["items"][0]["body"], "Skipped the deploy");
    let (status, _) = send(&app, json_request("GET", &uri, None, Some(&outsider_token))).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (_, own) = send(
        &app,
        json_request("GET", "/v1/notes", None, Some(&outsider_token)),
    )
    .await;
    assert_eq!(own["items"], json!([]));

    let posts: i64 = sqlx::query_scalar("SELECT count(*) FROM posts WHERE thread_id = $1::uuid")
        .bind(&thread_id)
        .fetch_one(&pool)
        .await
        .expect("count posts");
    assert_eq!(posts, 0);
}

#[tokio::test]
async fn hop_limit_is_configurable() {
    let Some((_app, pool)) = setup().await else {
        eprintln!("skipping hop_limit_is_configurable: DATABASE_URL is not set");
        return;
    };
    let app = router(AppState::new(pool).with_hop_limit(40));
    let (_, token) = register(&app, &unique_id("hop-config")).await;
    let thread_id = create_thread_for(&app, &token, "hop-config").await;
    let uri = format!("/v1/threads/{thread_id}/posts");
    for (hop_count, expected) in [(39, StatusCode::CREATED), (0, StatusCode::CONFLICT)] {
        let body = json!({ "kind": "status", "summary": "hop", "hop_count": hop_count });
        let (status, response) =
            send(&app, json_request("POST", &uri, Some(body), Some(&token))).await;
        assert_eq!(status, expected, "{response}");
    }
}
