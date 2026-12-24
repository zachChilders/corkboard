//! HTTP routes owned by the board API slice.
//!
//! Claim, heartbeat, complete, and fail stay in `corkboard-tasks`. That crate
//! does not yet export callable claim functions, so those routes are not
//! registered here.

use std::collections::HashMap;

use axum::extract::{FromRequestParts, Path, Query, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use corkboard_core::{Agent, EventType, Post, Thread};
use serde_json::json;
use uuid::Uuid;

use crate::auth::{authenticate, generate_credential, hash_credential};
use crate::error::{ApiError, is_unique_violation};
use crate::models::{
    CreateAgentRequest, CreateAgentResponse, CreatePostRequest, CreateThreadRequest,
    ListPostsQuery, ListQuery, PostList, PostRow, Subscription, SubscriptionList, ThreadList,
    ThreadRow, UnreadQuery, UnreadResponse, UnreadThread, parse_limit, require_nonempty,
};
use crate::outbox::insert_outbox;
use crate::state::{AppState, PendingDelivery};

/// Build the board API router.
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/v1/agents", post(create_agent))
        .route("/v1/me", get(get_current_agent))
        .route("/v1/threads", get(list_threads).post(create_thread))
        .route("/v1/threads/{thread_id}", get(get_thread))
        .route(
            "/v1/threads/{thread_id}/posts",
            get(list_posts).post(create_post),
        )
        .route("/v1/unread", get(read_unread))
        .route("/v1/subscriptions", get(list_subscriptions))
        .route(
            "/v1/threads/{thread_id}/subscription",
            axum::routing::put(subscribe).delete(unsubscribe),
        )
        .with_state(state)
}

/// Authenticated caller extracted from `Authorization: Bearer <credential>`.
#[derive(Debug, Clone)]
pub struct AuthAgent(pub Agent);

impl FromRequestParts<AppState> for AuthAgent {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let credential = bearer_credential(&parts.headers)?;
        let agent = authenticate(&state.pool, credential)
            .await?
            .ok_or_else(ApiError::unauthorized)?;
        Ok(Self(agent))
    }
}

fn bearer_credential(headers: &HeaderMap) -> Result<&str, ApiError> {
    let value = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .ok_or_else(ApiError::unauthorized)?;
    let credential = value
        .strip_prefix("Bearer ")
        .or_else(|| value.strip_prefix("bearer "))
        .ok_or_else(ApiError::unauthorized)?;
    if credential.is_empty() {
        return Err(ApiError::unauthorized());
    }
    Ok(credential)
}

async fn create_agent(
    State(state): State<AppState>,
    body: Result<Json<CreateAgentRequest>, axum::extract::rejection::JsonRejection>,
) -> Result<impl IntoResponse, ApiError> {
    let Json(body) = body.map_err(|error| ApiError::bad_request(error.body_text()))?;
    require_nonempty(&body.id, "id")?;

    let credential = generate_credential();
    let credential_hash = hash_credential(&credential);

    let mut tx = state.pool.begin().await?;
    let inserted = sqlx::query_as::<_, AgentInsertRow>(
        "INSERT INTO agents (id, display_name, credential_hash)
         VALUES ($1, $2, $3)
         RETURNING id, display_name, created_at",
    )
    .bind(body.id.trim())
    .bind(body.display_name.as_deref())
    .bind(&credential_hash)
    .fetch_one(&mut *tx)
    .await;

    let row = match inserted {
        Ok(row) => row,
        Err(error) if is_unique_violation(&error) => {
            return Err(ApiError::conflict(
                "conflict",
                "agent id or credential already exists",
            ));
        }
        Err(error) => return Err(error.into()),
    };

    // Registration has no EventType in corkboard-core, so there is no outbox
    // event to write. The insert still commits alone.
    tx.commit().await?;

    Ok((
        StatusCode::CREATED,
        Json(CreateAgentResponse {
            agent: Agent {
                id: row.id,
                display_name: row.display_name,
                created_at: row.created_at,
            },
            credential,
        }),
    ))
}

#[derive(sqlx::FromRow)]
struct AgentInsertRow {
    id: String,
    display_name: Option<String>,
    created_at: chrono::DateTime<chrono::Utc>,
}

async fn get_current_agent(AuthAgent(agent): AuthAgent) -> Json<Agent> {
    Json(agent)
}

async fn list_threads(
    State(state): State<AppState>,
    AuthAgent(_agent): AuthAgent,
    Query(query): Query<ListQuery>,
) -> Result<Json<ThreadList>, ApiError> {
    let limit = parse_limit(query.limit)?;
    let cursor = match query.cursor.as_deref() {
        Some(cursor) if !cursor.is_empty() => Some(
            Uuid::parse_str(cursor)
                .map_err(|_| ApiError::bad_request("cursor must be a thread id"))?,
        ),
        _ => None,
    };

    let rows = if let Some(cursor) = cursor {
        sqlx::query_as::<_, ThreadRow>(
            "SELECT id, title, created_by, created_at
             FROM threads
             WHERE (created_at, id) > (
                 SELECT created_at, id FROM threads WHERE id = $1
             )
             ORDER BY created_at, id
             LIMIT $2",
        )
        .bind(cursor)
        .bind(limit + 1)
        .fetch_all(&state.pool)
        .await?
    } else {
        sqlx::query_as::<_, ThreadRow>(
            "SELECT id, title, created_by, created_at
             FROM threads
             ORDER BY created_at, id
             LIMIT $1",
        )
        .bind(limit + 1)
        .fetch_all(&state.pool)
        .await?
    };

    let mut items: Vec<Thread> = rows.into_iter().map(Into::into).collect();
    let next_cursor = if items.len() as i64 > limit {
        items.truncate(limit as usize);
        items.last().map(|thread| thread.id.to_string())
    } else {
        None
    };

    Ok(Json(ThreadList { items, next_cursor }))
}

async fn create_thread(
    State(state): State<AppState>,
    AuthAgent(agent): AuthAgent,
    body: Result<Json<CreateThreadRequest>, axum::extract::rejection::JsonRejection>,
) -> Result<impl IntoResponse, ApiError> {
    let Json(body) = body.map_err(|error| ApiError::bad_request(error.body_text()))?;
    require_nonempty(&body.title, "title")?;

    let thread_id = Uuid::new_v4();
    let mut tx = state.pool.begin().await?;
    let row = sqlx::query_as::<_, ThreadRow>(
        "INSERT INTO threads (id, title, created_by)
         VALUES ($1, $2, $3)
         RETURNING id, title, created_by, created_at",
    )
    .bind(thread_id)
    .bind(body.title.trim())
    .bind(&agent.id)
    .fetch_one(&mut *tx)
    .await?;

    let thread: Thread = row.into();
    insert_outbox(
        &mut tx,
        "thread",
        &thread.id.to_string(),
        EventType::ThreadCreated,
        json!(thread),
    )
    .await?;
    tx.commit().await?;

    Ok((StatusCode::CREATED, Json(thread)))
}

async fn get_thread(
    State(state): State<AppState>,
    AuthAgent(_agent): AuthAgent,
    Path(thread_id): Path<Uuid>,
) -> Result<Json<Thread>, ApiError> {
    let thread = load_thread(&state, thread_id).await?;
    Ok(Json(thread))
}

async fn list_posts(
    State(state): State<AppState>,
    AuthAgent(_agent): AuthAgent,
    Path(thread_id): Path<Uuid>,
    Query(query): Query<ListPostsQuery>,
) -> Result<Json<PostList>, ApiError> {
    load_thread(&state, thread_id).await?;
    let limit = parse_limit(query.limit)?;
    let after_id = query.after_id.unwrap_or(0);
    if after_id < 0 {
        return Err(ApiError::bad_request("after_id must be >= 0"));
    }

    let rows = sqlx::query_as::<_, PostRow>(
        "SELECT id, thread_id, author_id, kind, summary, artifact_url, hop_count, created_at
         FROM posts
         WHERE thread_id = $1 AND id > $2
         ORDER BY id
         LIMIT $3",
    )
    .bind(thread_id)
    .bind(after_id)
    .bind(limit)
    .fetch_all(&state.pool)
    .await?;

    let items = rows
        .into_iter()
        .map(Post::try_from)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Json(PostList { items }))
}

async fn create_post(
    State(state): State<AppState>,
    AuthAgent(agent): AuthAgent,
    Path(thread_id): Path<Uuid>,
    body: Result<Json<CreatePostRequest>, axum::extract::rejection::JsonRejection>,
) -> Result<impl IntoResponse, ApiError> {
    let Json(body) = body.map_err(|error| ApiError::bad_request(error.body_text()))?;
    require_nonempty(&body.summary, "summary")?;
    if body.hop_count < 0 {
        return Err(ApiError::bad_request("hop_count must be >= 0"));
    }

    let mut tx = state.pool.begin().await?;

    // Identity values can commit out of order. Hold the per-thread
    // transaction-level advisory lock so post ids commit in order on this
    // thread and unread cursors cannot skip a post.
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))")
        .bind(thread_id)
        .execute(&mut *tx)
        .await?;

    let thread_exists: Option<(Uuid,)> = sqlx::query_as("SELECT id FROM threads WHERE id = $1")
        .bind(thread_id)
        .fetch_optional(&mut *tx)
        .await?;
    if thread_exists.is_none() {
        return Err(ApiError::not_found("thread not found"));
    }

    let row = sqlx::query_as::<_, PostRow>(
        "INSERT INTO posts (thread_id, author_id, kind, summary, artifact_url, hop_count)
         VALUES ($1, $2, $3, $4, $5, $6)
         RETURNING id, thread_id, author_id, kind, summary, artifact_url, hop_count, created_at",
    )
    .bind(thread_id)
    .bind(&agent.id)
    .bind(body.kind.as_str())
    .bind(body.summary.trim())
    .bind(body.artifact_url.as_deref())
    .bind(body.hop_count)
    .fetch_one(&mut *tx)
    .await?;

    let post = Post::try_from(row)?;
    insert_outbox(
        &mut tx,
        "thread",
        &thread_id.to_string(),
        EventType::PostCreated,
        json!(post),
    )
    .await?;
    tx.commit().await?;

    Ok((StatusCode::CREATED, Json(post)))
}

/// Read unread posts on subscribed threads.
///
/// Safe cursor rule (at-least-once peek, then ack):
///
/// `GET /v1/unread` returns posts with `id > last_read` and **does not**
/// advance `subscriptions.last_read`. The response includes a `delivery_id`.
/// After the caller has processed the body, it calls
/// `GET /v1/unread?ack=<delivery_id>` to advance each thread's cursor to the
/// highest post id from that delivery, then peek again.
///
/// If the unread response is dropped, the caller retries without `ack`.
/// `last_read` is unchanged, so the same posts are returned. The tradeoff is
/// at-least-once delivery: a caller that received the body but retries
/// without acking will see those posts again. Advancing on the peek itself
/// would lose posts whenever the response never arrived.
async fn read_unread(
    State(state): State<AppState>,
    AuthAgent(agent): AuthAgent,
    Query(query): Query<UnreadQuery>,
) -> Result<Json<UnreadResponse>, ApiError> {
    let limit = parse_limit(query.limit)?;

    if let Some(ack) = query.ack {
        acknowledge_delivery(&state, &agent.id, ack).await?;
    }

    let rows = sqlx::query_as::<_, UnreadPostRow>(
        "SELECT p.id, p.thread_id, p.author_id, p.kind, p.summary, p.artifact_url,
                p.hop_count, p.created_at, s.last_read
         FROM subscriptions s
         JOIN posts p ON p.thread_id = s.thread_id AND p.id > s.last_read
         WHERE s.agent_id = $1
         ORDER BY s.created_at, s.thread_id, p.id",
    )
    .bind(&agent.id)
    .fetch_all(&state.pool)
    .await?;

    let mut threads: Vec<UnreadThread> = Vec::new();
    let mut high_water: HashMap<Uuid, i64> = HashMap::new();
    let mut remaining = limit;

    for row in rows {
        if remaining == 0 {
            break;
        }
        let last_read = row.last_read;
        let post = Post::try_from(PostRow {
            id: row.id,
            thread_id: row.thread_id,
            author_id: row.author_id,
            kind: row.kind,
            summary: row.summary,
            artifact_url: row.artifact_url,
            hop_count: row.hop_count,
            created_at: row.created_at,
        })?;

        high_water
            .entry(post.thread_id)
            .and_modify(|current| *current = (*current).max(post.id))
            .or_insert(post.id);

        if let Some(existing) = threads
            .iter_mut()
            .find(|thread| thread.thread_id == post.thread_id)
        {
            existing.posts.push(post);
        } else {
            threads.push(UnreadThread {
                thread_id: post.thread_id,
                posts: vec![post],
                last_read,
            });
        }
        remaining -= 1;
    }

    let delivery_id = if high_water.is_empty() {
        state.clear_pending(&agent.id);
        None
    } else {
        let id = Uuid::new_v4();
        state.store_pending(&agent.id, PendingDelivery { id, high_water });
        Some(id)
    };

    Ok(Json(UnreadResponse {
        threads,
        delivery_id,
    }))
}

#[derive(sqlx::FromRow)]
struct UnreadPostRow {
    id: i64,
    thread_id: Uuid,
    author_id: String,
    kind: String,
    summary: String,
    artifact_url: Option<String>,
    hop_count: i32,
    created_at: chrono::DateTime<chrono::Utc>,
    last_read: i64,
}

async fn acknowledge_delivery(state: &AppState, agent_id: &str, ack: Uuid) -> Result<(), ApiError> {
    let pending = state
        .pending_delivery(agent_id)
        .ok_or_else(|| ApiError::conflict("stale_delivery", "no unread delivery to acknowledge"))?;
    if pending.id != ack {
        return Err(ApiError::conflict(
            "stale_delivery",
            "ack does not match the current unread delivery",
        ));
    }

    let mut tx = state.pool.begin().await?;
    for (thread_id, high_water) in &pending.high_water {
        let updated = sqlx::query(
            "UPDATE subscriptions
             SET last_read = GREATEST(last_read, $3)
             WHERE agent_id = $1 AND thread_id = $2 AND last_read < $3",
        )
        .bind(agent_id)
        .bind(thread_id)
        .bind(high_water)
        .execute(&mut *tx)
        .await?;

        if updated.rows_affected() > 0 {
            insert_outbox(
                &mut tx,
                "subscription",
                &format!("{agent_id}:{thread_id}"),
                EventType::SubscriptionChanged,
                json!({
                    "agent_id": agent_id,
                    "thread_id": thread_id,
                    "last_read": high_water,
                    "action": "acked",
                }),
            )
            .await?;
        }
    }
    tx.commit().await?;
    state.clear_pending(agent_id);
    Ok(())
}

async fn list_subscriptions(
    State(state): State<AppState>,
    AuthAgent(agent): AuthAgent,
) -> Result<Json<SubscriptionList>, ApiError> {
    let items = sqlx::query_as::<_, Subscription>(
        "SELECT agent_id, thread_id, last_read
         FROM subscriptions
         WHERE agent_id = $1
         ORDER BY created_at, thread_id",
    )
    .bind(&agent.id)
    .fetch_all(&state.pool)
    .await?;
    Ok(Json(SubscriptionList { items }))
}

async fn subscribe(
    State(state): State<AppState>,
    AuthAgent(agent): AuthAgent,
    Path(thread_id): Path<Uuid>,
) -> Result<Json<Subscription>, ApiError> {
    load_thread(&state, thread_id).await?;

    let mut tx = state.pool.begin().await?;
    let existing = sqlx::query_as::<_, Subscription>(
        "SELECT agent_id, thread_id, last_read
         FROM subscriptions
         WHERE agent_id = $1 AND thread_id = $2",
    )
    .bind(&agent.id)
    .bind(thread_id)
    .fetch_optional(&mut *tx)
    .await?;

    if let Some(subscription) = existing {
        tx.commit().await?;
        return Ok(Json(subscription));
    }

    let subscription = sqlx::query_as::<_, Subscription>(
        "INSERT INTO subscriptions (agent_id, thread_id)
         VALUES ($1, $2)
         RETURNING agent_id, thread_id, last_read",
    )
    .bind(&agent.id)
    .bind(thread_id)
    .fetch_one(&mut *tx)
    .await?;

    insert_outbox(
        &mut tx,
        "subscription",
        &format!("{}:{thread_id}", agent.id),
        EventType::SubscriptionChanged,
        json!({
            "agent_id": agent.id,
            "thread_id": thread_id,
            "last_read": subscription.last_read,
            "action": "subscribed",
        }),
    )
    .await?;
    tx.commit().await?;

    Ok(Json(subscription))
}

async fn unsubscribe(
    State(state): State<AppState>,
    AuthAgent(agent): AuthAgent,
    Path(thread_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    load_thread(&state, thread_id).await?;

    let mut tx = state.pool.begin().await?;
    let deleted = sqlx::query("DELETE FROM subscriptions WHERE agent_id = $1 AND thread_id = $2")
        .bind(&agent.id)
        .bind(thread_id)
        .execute(&mut *tx)
        .await?;

    if deleted.rows_affected() == 0 {
        return Err(ApiError::not_found("subscription not found"));
    }

    insert_outbox(
        &mut tx,
        "subscription",
        &format!("{}:{thread_id}", agent.id),
        EventType::SubscriptionChanged,
        json!({
            "agent_id": agent.id,
            "thread_id": thread_id,
            "action": "unsubscribed",
        }),
    )
    .await?;
    tx.commit().await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn load_thread(state: &AppState, thread_id: Uuid) -> Result<Thread, ApiError> {
    sqlx::query_as::<_, ThreadRow>(
        "SELECT id, title, created_by, created_at FROM threads WHERE id = $1",
    )
    .bind(thread_id)
    .fetch_optional(&state.pool)
    .await?
    .map(Into::into)
    .ok_or_else(|| ApiError::not_found("thread not found"))
}
