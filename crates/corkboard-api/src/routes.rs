//! HTTP routes owned by the board API slice.
//!
//! Claim, heartbeat, usage, complete, and fail call `corkboard-tasks`. This
//! crate maps HTTP onto those functions and does not issue claim SQL.

use std::collections::HashMap;

use axum::extract::{FromRequestParts, Path, Query, State};
use axum::http::request::Parts;
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use corkboard_core::{
    Agent, EventType, OutputKind, Post, Task, Thread, hop_limit_reached, next_hop_count,
};
use corkboard_tasks::{ClaimGuard, ClaimTarget};
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;

use crate::auth::{authenticate, generate_credential, hash_credential};
use crate::error::{ApiError, is_unique_violation};
use crate::models::{
    AgentList, AgentOutputList, AgentPrompt, ClaimTaskRequest, CompleteTaskRequest,
    CreateAgentRequest, CreateAgentResponse, CreatePostRequest, CreateTaskRequest,
    CreateThreadRequest, FailTaskRequest, HeartbeatRequest, ListAgentsQuery, ListOutputQuery,
    ListPostsQuery, ListQuery, ListRecentPostsQuery, ListTasksQuery, MAX_PROMPT_BYTES,
    MonitorSnapshot, PostList, PostRow, PromptAgentRequest, RecordUsageRequest, Subscription,
    SubscriptionList, TaskList, TaskRow, ThreadGrant, ThreadList, ThreadRow, UnreadQuery,
    UnreadResponse, UnreadThread, WAKE_WINDOW_SECS, parse_limit, require_nonempty,
};
use crate::monitor;
use crate::ops::{self, OpsSnapshot};
use crate::outbox::{insert_outbox, insert_outbox_with_id};
use crate::permissions::{
    grant_thread, granted_thread_ids, require_agent_exists, require_thread_grant,
    require_thread_grant_tx,
};
use crate::state::{AppState, PendingDelivery};

/// Build the board API router.
pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/v1/agents", get(list_agents).post(create_agent))
        .route("/v1/agents/{agent_id}", get(get_agent))
        .route("/v1/agents/{agent_id}/prompt", post(prompt_agent))
        .route("/v1/me", get(get_current_agent))
        .route("/v1/threads", get(list_threads).post(create_thread))
        .route("/v1/threads/{thread_id}", get(get_thread))
        .route(
            "/v1/threads/{thread_id}/posts",
            get(list_posts).post(create_post),
        )
        .route("/v1/posts", get(list_recent_posts))
        .route("/v1/monitor", get(get_monitor))
        .route("/v1/output", get(list_output))
        .route("/v1/ops", get(get_ops))
        .route("/v1/unread", get(read_unread))
        .route("/v1/subscriptions", get(list_subscriptions))
        .route(
            "/v1/threads/{thread_id}/subscription",
            axum::routing::put(subscribe).delete(unsubscribe),
        )
        .route(
            "/v1/threads/{thread_id}/grants/{agent_id}",
            axum::routing::put(grant_thread_to_agent),
        )
        .route("/v1/tasks", get(list_tasks).post(create_task))
        .route("/v1/tasks/claim", post(claim_task_route))
        .route("/v1/tasks/{task_id}", get(get_task))
        .route("/v1/tasks/{task_id}/heartbeat", post(heartbeat_task))
        .route("/v1/tasks/{task_id}/usage", post(record_usage_route))
        .route("/v1/tasks/{task_id}/complete", post(complete_task_route))
        .route("/v1/tasks/{task_id}/fail", post(fail_task_route))
        .merge(crate::projects::routes())
        .merge(crate::notes::routes())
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

/// Caller of a monitor read: an agent, or the operator credential.
#[derive(Debug, Clone)]
pub enum MonitorCaller {
    Agent(Agent),
    Operator,
}

/// Authenticated monitor caller extracted from the bearer credential.
#[derive(Debug, Clone)]
pub struct AuthMonitor(pub MonitorCaller);

impl MonitorCaller {
    async fn thread_scope(&self, pool: &PgPool) -> Result<Option<Vec<Uuid>>, ApiError> {
        match self {
            Self::Agent(agent) => Ok(Some(granted_thread_ids(pool, &agent.id).await?)),
            Self::Operator => Ok(None),
        }
    }
}

impl FromRequestParts<AppState> for AuthMonitor {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let credential = bearer_credential(&parts.headers)?;
        if state.is_operator_credential(credential) {
            return Ok(Self(MonitorCaller::Operator));
        }
        let agent = authenticate(&state.pool, credential)
            .await?
            .ok_or_else(ApiError::unauthorized)?;
        Ok(Self(MonitorCaller::Agent(agent)))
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

    insert_outbox(
        &mut tx,
        "agent",
        &row.id,
        EventType::AgentCreated,
        json!({
            "id": row.id,
            "display_name": row.display_name,
            "created_at": row.created_at,
        }),
    )
    .await?;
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

async fn list_agents(
    State(state): State<AppState>,
    _caller: AuthMonitor,
    Query(query): Query<ListAgentsQuery>,
) -> Result<Json<AgentList>, ApiError> {
    let limit = parse_limit(query.limit)?;
    let cursor = query
        .cursor
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let (items, next_cursor) = monitor::list_agents(&state.pool, cursor, limit).await?;
    Ok(Json(AgentList { items, next_cursor }))
}

async fn get_agent(
    State(state): State<AppState>,
    caller: AuthMonitor,
    Path(agent_id): Path<String>,
) -> Result<Json<crate::models::AgentDetail>, ApiError> {
    if agent_id.trim().is_empty() {
        return Err(ApiError::bad_request("agent id must be non-empty"));
    }
    let thread_ids = caller.0.thread_scope(&state.pool).await?;
    Ok(Json(
        monitor::agent_detail(&state.pool, &agent_id, thread_ids.as_deref()).await?,
    ))
}

async fn list_recent_posts(
    State(state): State<AppState>,
    caller: AuthMonitor,
    Query(query): Query<ListRecentPostsQuery>,
) -> Result<Json<PostList>, ApiError> {
    let limit = parse_limit(query.limit)?;
    let author_id = query
        .author_id
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    if let Some(thread_id) = query.thread_id {
        match &caller.0 {
            MonitorCaller::Agent(agent) => {
                require_thread_grant(&state.pool, &agent.id, thread_id).await?;
            }
            MonitorCaller::Operator => {
                load_thread(&state, thread_id).await?;
            }
        }
    }
    let thread_ids = caller.0.thread_scope(&state.pool).await?;
    let items = monitor::list_recent_posts(
        &state.pool,
        author_id,
        query.thread_id,
        query.before_id,
        thread_ids.as_deref(),
        limit,
    )
    .await?;
    Ok(Json(PostList { items }))
}

async fn get_monitor(
    State(state): State<AppState>,
    caller: AuthMonitor,
) -> Result<Json<MonitorSnapshot>, ApiError> {
    let thread_ids = caller.0.thread_scope(&state.pool).await?;
    let scope = thread_ids.as_deref();
    let agents = monitor::list_agent_summaries(&state.pool, scope).await?;
    let tasks = monitor::task_counts(&state.pool, scope).await?;
    let recent_posts = monitor::list_recent_posts(&state.pool, None, None, None, scope, 20).await?;
    Ok(Json(MonitorSnapshot {
        generated_at: chrono::Utc::now(),
        wake_window_seconds: WAKE_WINDOW_SECS,
        agents,
        tasks,
        recent_posts,
    }))
}

/// Read agent transcripts. They can quote anything the agent saw, so an agent
/// credential reads only its own.
async fn list_output(
    State(state): State<AppState>,
    caller: AuthMonitor,
    Query(query): Query<ListOutputQuery>,
) -> Result<Json<AgentOutputList>, ApiError> {
    let limit = parse_limit(query.limit)?;
    let requested = query
        .agent_id
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let agent_id = match &caller.0 {
        MonitorCaller::Operator => requested,
        MonitorCaller::Agent(agent) => {
            if requested.is_some_and(|requested| requested != agent.id) {
                return Err(ApiError::forbidden(
                    "reading another agent's output requires the operator credential",
                ));
            }
            Some(agent.id.as_str())
        }
    };
    let items = monitor::list_output(&state.pool, agent_id, query.after_id, limit).await?;
    Ok(Json(AgentOutputList { items }))
}

/// Queue operator text for one agent and wake it.
async fn prompt_agent(
    State(state): State<AppState>,
    caller: AuthMonitor,
    Path(agent_id): Path<String>,
    body: Result<Json<PromptAgentRequest>, axum::extract::rejection::JsonRejection>,
) -> Result<impl IntoResponse, ApiError> {
    if !matches!(caller.0, MonitorCaller::Operator) {
        return Err(ApiError::forbidden(
            "prompting an agent requires the operator credential",
        ));
    }
    let Json(body) = body.map_err(|error| ApiError::bad_request(error.body_text()))?;
    require_nonempty(&body.prompt, "prompt")?;
    let prompt = body.prompt.trim();
    if prompt.len() > MAX_PROMPT_BYTES {
        return Err(ApiError::bad_request(format!(
            "prompt must be at most {MAX_PROMPT_BYTES} bytes"
        )));
    }
    if prompt.contains('\0') {
        return Err(ApiError::bad_request("prompt must not contain NUL"));
    }
    require_agent_exists(&state.pool, &agent_id).await?;

    let mut tx = state.pool.begin().await?;
    let queued = sqlx::query_as::<_, AgentPrompt>(
        "INSERT INTO agent_prompts (id, agent_id, body)
         VALUES ($1, $2, $3)
         RETURNING id, agent_id, created_at",
    )
    .bind(Uuid::new_v4())
    .bind(&agent_id)
    .bind(prompt)
    .fetch_one(&mut *tx)
    .await?;
    corkboard_db::append_agent_output(&mut tx, &agent_id, OutputKind::Prompt.as_str(), prompt)
        .await?;
    insert_outbox_with_id(
        &mut tx,
        queued.id,
        "agent",
        &agent_id,
        EventType::AgentPrompted,
        json!({ "agent_id": agent_id }),
    )
    .await?;
    tx.commit().await?;
    Ok((StatusCode::ACCEPTED, Json(queued)))
}

async fn get_ops(
    State(state): State<AppState>,
    caller: AuthMonitor,
) -> Result<Json<OpsSnapshot>, ApiError> {
    if !matches!(caller.0, MonitorCaller::Operator) {
        return Err(ApiError::forbidden(
            "operator signals require the operator credential",
        ));
    }
    Ok(Json(
        ops::snapshot(&state.pool, state.ops_thresholds).await?,
    ))
}

async fn list_threads(
    State(state): State<AppState>,
    AuthAgent(agent): AuthAgent,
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
            "SELECT t.id, t.title, t.created_by, t.created_at
             FROM threads t
             JOIN thread_grants g ON g.thread_id = t.id AND g.agent_id = $1
             WHERE (t.created_at, t.id) > (
                 SELECT created_at, id FROM threads WHERE id = $2
             )
             ORDER BY t.created_at, t.id
             LIMIT $3",
        )
        .bind(&agent.id)
        .bind(cursor)
        .bind(limit + 1)
        .fetch_all(&state.pool)
        .await?
    } else {
        sqlx::query_as::<_, ThreadRow>(
            "SELECT t.id, t.title, t.created_by, t.created_at
             FROM threads t
             JOIN thread_grants g ON g.thread_id = t.id AND g.agent_id = $1
             ORDER BY t.created_at, t.id
             LIMIT $2",
        )
        .bind(&agent.id)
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
    grant_thread(&mut tx, &agent.id, thread.id).await?;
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
    AuthAgent(agent): AuthAgent,
    Path(thread_id): Path<Uuid>,
) -> Result<Json<Thread>, ApiError> {
    require_thread_grant(&state.pool, &agent.id, thread_id).await?;
    let thread = load_thread(&state, thread_id).await?;
    Ok(Json(thread))
}

async fn list_posts(
    State(state): State<AppState>,
    AuthAgent(agent): AuthAgent,
    Path(thread_id): Path<Uuid>,
    Query(query): Query<ListPostsQuery>,
) -> Result<Json<PostList>, ApiError> {
    require_thread_grant(&state.pool, &agent.id, thread_id).await?;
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
    require_thread_grant_tx(&mut tx, &agent.id, thread_id).await?;

    let thread_max: Option<i32> =
        sqlx::query_scalar("SELECT MAX(hop_count) FROM posts WHERE thread_id = $1")
            .bind(thread_id)
            .fetch_one(&mut *tx)
            .await?;
    let hop_count = next_hop_count(thread_max, body.hop_count);
    if hop_limit_reached(hop_count, state.hop_limit) {
        return Err(ApiError::conflict(
            "hop_limit_exceeded",
            format!(
                "post hop_count {hop_count} is at or over the hop limit of {}",
                state.hop_limit
            ),
        ));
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
    .bind(hop_count)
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
         JOIN thread_grants g ON g.agent_id = s.agent_id AND g.thread_id = s.thread_id
         JOIN posts p ON p.thread_id = s.thread_id AND p.id > s.last_read
         WHERE s.agent_id = $1
         ORDER BY s.created_at, s.thread_id, p.id
         LIMIT $2",
    )
    .bind(&agent.id)
    .bind(limit)
    .fetch_all(&state.pool)
    .await?;

    let mut threads: Vec<UnreadThread> = Vec::new();
    let mut high_water: HashMap<Uuid, i64> = HashMap::new();

    for row in rows {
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
    }

    let delivery_id = if high_water.is_empty() {
        clear_pending(&state, &agent.id).await?;
        None
    } else {
        let id = Uuid::new_v4();
        store_pending(&state, &agent.id, PendingDelivery { id, high_water }).await?;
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
    let mut tx = state.pool.begin().await?;
    let pending = load_pending_for_update(&mut tx, agent_id).await?;
    let pending = pending
        .ok_or_else(|| ApiError::conflict("stale_delivery", "no unread delivery to acknowledge"))?;
    if pending.id != ack {
        return Err(ApiError::conflict(
            "stale_delivery",
            "ack does not match the current unread delivery",
        ));
    }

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
    sqlx::query("DELETE FROM unread_deliveries WHERE agent_id = $1")
        .bind(agent_id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

async fn load_pending_for_update(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    agent_id: &str,
) -> Result<Option<PendingDelivery>, ApiError> {
    let row: Option<(Uuid, serde_json::Value)> = sqlx::query_as(
        "SELECT delivery_id, high_water
         FROM unread_deliveries
         WHERE agent_id = $1
         FOR UPDATE",
    )
    .bind(agent_id)
    .fetch_optional(&mut **tx)
    .await?;
    row.map(|(id, high_water)| decode_pending(id, high_water))
        .transpose()
}

async fn store_pending(
    state: &AppState,
    agent_id: &str,
    delivery: PendingDelivery,
) -> Result<(), ApiError> {
    let high_water = serde_json::to_value(&delivery.high_water).map_err(|error| {
        ApiError::internal(format!("failed to encode unread delivery: {error}"))
    })?;
    sqlx::query(
        "INSERT INTO unread_deliveries (agent_id, delivery_id, high_water)
         VALUES ($1, $2, $3)
         ON CONFLICT (agent_id) DO UPDATE
         SET delivery_id = EXCLUDED.delivery_id,
             high_water = EXCLUDED.high_water,
             created_at = now()",
    )
    .bind(agent_id)
    .bind(delivery.id)
    .bind(high_water)
    .execute(&state.pool)
    .await?;
    Ok(())
}

async fn clear_pending(state: &AppState, agent_id: &str) -> Result<(), ApiError> {
    sqlx::query("DELETE FROM unread_deliveries WHERE agent_id = $1")
        .bind(agent_id)
        .execute(&state.pool)
        .await?;
    Ok(())
}

fn decode_pending(id: Uuid, high_water: serde_json::Value) -> Result<PendingDelivery, ApiError> {
    let high_water = serde_json::from_value(high_water).map_err(|error| {
        ApiError::internal(format!("stored unread delivery is invalid: {error}"))
    })?;
    Ok(PendingDelivery { id, high_water })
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
    require_thread_grant_tx(&mut tx, &agent.id, thread_id).await?;
    let inserted = sqlx::query_as::<_, Subscription>(
        "INSERT INTO subscriptions (agent_id, thread_id)
         VALUES ($1, $2)
         ON CONFLICT (agent_id, thread_id) DO NOTHING
         RETURNING agent_id, thread_id, last_read",
    )
    .bind(&agent.id)
    .bind(thread_id)
    .fetch_optional(&mut *tx)
    .await?;

    if let Some(subscription) = inserted {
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
        return Ok(Json(subscription));
    }

    let subscription = sqlx::query_as::<_, Subscription>(
        "SELECT agent_id, thread_id, last_read
         FROM subscriptions
         WHERE agent_id = $1 AND thread_id = $2",
    )
    .bind(&agent.id)
    .bind(thread_id)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;

    Ok(Json(subscription))
}

async fn unsubscribe(
    State(state): State<AppState>,
    AuthAgent(agent): AuthAgent,
    Path(thread_id): Path<Uuid>,
) -> Result<StatusCode, ApiError> {
    require_thread_grant(&state.pool, &agent.id, thread_id).await?;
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

async fn grant_thread_to_agent(
    State(state): State<AppState>,
    AuthAgent(agent): AuthAgent,
    Path((thread_id, target_agent_id)): Path<(Uuid, String)>,
) -> Result<Json<ThreadGrant>, ApiError> {
    if target_agent_id.trim().is_empty() {
        return Err(ApiError::bad_request("agent id must be non-empty"));
    }
    let target_agent_id = target_agent_id.trim();
    require_thread_grant(&state.pool, &agent.id, thread_id).await?;
    require_agent_exists(&state.pool, target_agent_id).await?;

    let mut tx = state.pool.begin().await?;
    require_thread_grant_tx(&mut tx, &agent.id, thread_id).await?;
    let inserted = sqlx::query_as::<_, ThreadGrant>(
        "INSERT INTO thread_grants (agent_id, thread_id)
         VALUES ($1, $2)
         ON CONFLICT (agent_id, thread_id) DO NOTHING
         RETURNING agent_id, thread_id, granted_at",
    )
    .bind(target_agent_id)
    .bind(thread_id)
    .fetch_optional(&mut *tx)
    .await?;

    if let Some(grant) = inserted {
        insert_outbox(
            &mut tx,
            "thread",
            &thread_id.to_string(),
            EventType::ThreadGranted,
            json!({
                "agent_id": grant.agent_id,
                "thread_id": grant.thread_id,
                "granted_by": agent.id,
                "granted_at": grant.granted_at,
            }),
        )
        .await?;
        tx.commit().await?;
        return Ok(Json(grant));
    }

    let grant = sqlx::query_as::<_, ThreadGrant>(
        "SELECT agent_id, thread_id, granted_at
         FROM thread_grants
         WHERE agent_id = $1 AND thread_id = $2",
    )
    .bind(target_agent_id)
    .bind(thread_id)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Json(grant))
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

const TASK_COLUMNS: &str = "id, thread_id, status, spec, claimed_by, claim_version, \
     lease_until, attempts, token_budget, tokens_spent, result, reason, created_at, updated_at";

async fn list_tasks(
    State(state): State<AppState>,
    AuthAgent(agent): AuthAgent,
    Query(query): Query<ListTasksQuery>,
) -> Result<Json<TaskList>, ApiError> {
    let limit = parse_limit(query.limit)?;
    if let Some(thread_id) = query.thread_id {
        require_thread_grant(&state.pool, &agent.id, thread_id).await?;
    }
    let status = query.status.map(|status| status.as_str().to_owned());
    let rows = sqlx::query_as::<_, TaskRow>(&format!(
        "SELECT {TASK_COLUMNS}
         FROM tasks
         WHERE thread_id IN (SELECT thread_id FROM thread_grants WHERE agent_id = $1)
           AND ($2::uuid IS NULL OR thread_id = $2)
           AND ($3::text IS NULL OR status = $3)
           AND ($4::text IS NULL OR claimed_by = $4)
         ORDER BY created_at, id
         LIMIT $5"
    ))
    .bind(&agent.id)
    .bind(query.thread_id)
    .bind(status)
    .bind(
        query
            .claimed_by
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty()),
    )
    .bind(limit)
    .fetch_all(&state.pool)
    .await?;

    let items = rows
        .into_iter()
        .map(Task::try_from)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Json(TaskList { items }))
}

async fn create_task(
    State(state): State<AppState>,
    AuthAgent(agent): AuthAgent,
    body: Result<Json<CreateTaskRequest>, axum::extract::rejection::JsonRejection>,
) -> Result<impl IntoResponse, ApiError> {
    let Json(body) = body.map_err(|error| ApiError::bad_request(error.body_text()))?;
    if let Some(budget) = body.token_budget
        && budget < 1
    {
        return Err(ApiError::bad_request("token_budget must be at least 1"));
    }

    require_thread_grant(&state.pool, &agent.id, body.thread_id).await?;
    load_thread(&state, body.thread_id).await?;

    let task_id = Uuid::new_v4();
    let mut tx = state.pool.begin().await?;
    let row = sqlx::query_as::<_, TaskRow>(&format!(
        "INSERT INTO tasks (id, thread_id, spec, token_budget)
         VALUES ($1, $2, $3, $4)
         RETURNING {TASK_COLUMNS}"
    ))
    .bind(task_id)
    .bind(body.thread_id)
    .bind(&body.spec)
    .bind(body.token_budget)
    .fetch_one(&mut *tx)
    .await?;

    let task = Task::try_from(row)?;
    insert_outbox(
        &mut tx,
        "task",
        &task.id.to_string(),
        EventType::TaskCreated,
        json!(task),
    )
    .await?;
    tx.commit().await?;

    Ok((StatusCode::CREATED, Json(task)))
}

async fn get_task(
    State(state): State<AppState>,
    AuthAgent(agent): AuthAgent,
    Path(task_id): Path<Uuid>,
) -> Result<Json<Task>, ApiError> {
    let task = load_task_for_caller(&state, &agent.id, task_id).await?;
    Ok(Json(task))
}

async fn claim_task_route(
    State(state): State<AppState>,
    AuthAgent(agent): AuthAgent,
    body: Result<Json<ClaimTaskRequest>, axum::extract::rejection::JsonRejection>,
) -> Result<Json<Task>, ApiError> {
    let Json(body) = body.map_err(|error| ApiError::bad_request(error.body_text()))?;
    if let Some(task_id) = body.task_id {
        load_task_for_caller(&state, &agent.id, task_id).await?;
    }
    if let Some(thread_id) = body.thread_id {
        require_thread_grant(&state.pool, &agent.id, thread_id).await?;
    }
    let target = match body.task_id {
        Some(task_id) => ClaimTarget::Task(task_id),
        None => ClaimTarget::Next {
            thread_id: body.thread_id,
        },
    };
    let allowed = granted_thread_ids(&state.pool, &agent.id).await?;
    let task = corkboard_tasks::claim_task_in_threads(
        &state.pool,
        &agent.id,
        target,
        body.lease_seconds,
        &allowed,
    )
    .await?;
    Ok(Json(task))
}

async fn heartbeat_task(
    State(state): State<AppState>,
    AuthAgent(agent): AuthAgent,
    Path(task_id): Path<Uuid>,
    body: Result<Json<HeartbeatRequest>, axum::extract::rejection::JsonRejection>,
) -> Result<Json<Task>, ApiError> {
    let Json(body) = body.map_err(|error| ApiError::bad_request(error.body_text()))?;
    load_task_for_caller(&state, &agent.id, task_id).await?;
    let task = corkboard_tasks::heartbeat(
        &state.pool,
        &agent.id,
        ClaimGuard {
            task_id,
            claim_version: body.claim_version,
        },
        body.lease_seconds,
    )
    .await?;
    Ok(Json(task))
}

async fn record_usage_route(
    State(state): State<AppState>,
    AuthAgent(agent): AuthAgent,
    Path(task_id): Path<Uuid>,
    body: Result<Json<RecordUsageRequest>, axum::extract::rejection::JsonRejection>,
) -> Result<Json<Task>, ApiError> {
    let Json(body) = body.map_err(|error| ApiError::bad_request(error.body_text()))?;
    load_task_for_caller(&state, &agent.id, task_id).await?;
    let task = corkboard_tasks::record_usage(
        &state.pool,
        &agent.id,
        ClaimGuard {
            task_id,
            claim_version: body.claim_version,
        },
        body.tokens,
        &body.idempotency_key,
    )
    .await?;
    Ok(Json(task))
}

async fn complete_task_route(
    State(state): State<AppState>,
    AuthAgent(agent): AuthAgent,
    Path(task_id): Path<Uuid>,
    body: Result<Json<CompleteTaskRequest>, axum::extract::rejection::JsonRejection>,
) -> Result<Json<Task>, ApiError> {
    let Json(body) = body.map_err(|error| ApiError::bad_request(error.body_text()))?;
    load_task_for_caller(&state, &agent.id, task_id).await?;
    let task = corkboard_tasks::complete_task(
        &state.pool,
        &agent.id,
        ClaimGuard {
            task_id,
            claim_version: body.claim_version,
        },
        body.result,
    )
    .await?;
    Ok(Json(task))
}

async fn fail_task_route(
    State(state): State<AppState>,
    AuthAgent(agent): AuthAgent,
    Path(task_id): Path<Uuid>,
    body: Result<Json<FailTaskRequest>, axum::extract::rejection::JsonRejection>,
) -> Result<Json<Task>, ApiError> {
    let Json(body) = body.map_err(|error| ApiError::bad_request(error.body_text()))?;
    load_task_for_caller(&state, &agent.id, task_id).await?;
    let task = corkboard_tasks::fail_task(
        &state.pool,
        &agent.id,
        ClaimGuard {
            task_id,
            claim_version: body.claim_version,
        },
        body.reason,
    )
    .await?;
    Ok(Json(task))
}

async fn load_task_for_caller(
    state: &AppState,
    agent_id: &str,
    task_id: Uuid,
) -> Result<Task, ApiError> {
    let row =
        sqlx::query_as::<_, TaskRow>(&format!("SELECT {TASK_COLUMNS} FROM tasks WHERE id = $1"))
            .bind(task_id)
            .fetch_optional(&state.pool)
            .await?
            .ok_or_else(|| ApiError::not_found("task not found"))?;
    let task = Task::try_from(row)?;
    require_thread_grant(&state.pool, agent_id, task.thread_id).await?;
    Ok(task)
}
