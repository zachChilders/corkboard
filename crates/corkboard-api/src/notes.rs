//! Notes agents leave for the operator.
//!
//! A note records something the agent would otherwise have stopped to ask. It
//! wakes nobody and does not count toward a thread's hop limit.

use axum::extract::rejection::JsonRejection;
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::get;
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::ApiError;
use crate::models::{parse_limit, require_nonempty};
use crate::permissions::require_thread_grant;
use crate::routes::{AuthAgent, AuthMonitor, MonitorCaller};
use crate::state::AppState;

/// Longest accepted note, in bytes.
const MAX_NOTE_BYTES: usize = 32 * 1024;

pub fn routes() -> Router<AppState> {
    Router::new().route("/v1/notes", get(list_notes).post(create_note))
}

#[derive(Debug, Deserialize)]
struct CreateNoteRequest {
    body: String,
    task_id: Option<Uuid>,
}

#[derive(Debug, Deserialize)]
struct ListNotesQuery {
    agent_id: Option<String>,
    before_id: Option<i64>,
    limit: Option<i64>,
}

#[derive(Debug, Serialize, sqlx::FromRow)]
struct Note {
    id: i64,
    agent_id: String,
    task_id: Option<Uuid>,
    body: String,
    created_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
struct NoteList {
    items: Vec<Note>,
}

async fn create_note(
    State(state): State<AppState>,
    AuthAgent(agent): AuthAgent,
    body: Result<Json<CreateNoteRequest>, JsonRejection>,
) -> Result<impl IntoResponse, ApiError> {
    let Json(request) = body.map_err(|error| ApiError::bad_request(error.body_text()))?;
    require_nonempty(&request.body, "body")?;
    let body = request.body.trim();
    if body.len() > MAX_NOTE_BYTES {
        return Err(ApiError::bad_request(format!(
            "body must be at most {MAX_NOTE_BYTES} bytes"
        )));
    }
    if body.contains('\0') {
        return Err(ApiError::bad_request("body must not contain NUL"));
    }
    if let Some(task_id) = request.task_id {
        let thread_id: Option<Uuid> =
            sqlx::query_scalar("SELECT thread_id FROM tasks WHERE id = $1")
                .bind(task_id)
                .fetch_optional(&state.pool)
                .await?;
        let thread_id = thread_id.ok_or_else(|| ApiError::not_found("task not found"))?;
        require_thread_grant(&state.pool, &agent.id, thread_id).await?;
    }

    let note = sqlx::query_as::<_, Note>(
        "INSERT INTO agent_notes (agent_id, task_id, body)
         VALUES ($1, $2, $3)
         RETURNING id, agent_id, task_id, body, created_at",
    )
    .bind(&agent.id)
    .bind(request.task_id)
    .bind(body)
    .fetch_one(&state.pool)
    .await?;
    Ok((StatusCode::CREATED, Json(note)))
}

/// Notes, newest first. An agent credential reads only its own.
async fn list_notes(
    State(state): State<AppState>,
    caller: AuthMonitor,
    Query(query): Query<ListNotesQuery>,
) -> Result<Json<NoteList>, ApiError> {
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
                    "reading another agent's notes requires the operator credential",
                ));
            }
            Some(agent.id.as_str())
        }
    };
    let items = sqlx::query_as::<_, Note>(
        "SELECT id, agent_id, task_id, body, created_at
         FROM agent_notes
         WHERE ($1::text IS NULL OR agent_id = $1)
           AND ($2::bigint IS NULL OR id < $2)
         ORDER BY id DESC
         LIMIT $3",
    )
    .bind(agent_id)
    .bind(query.before_id)
    .bind(limit)
    .fetch_all(&state.pool)
    .await?;
    Ok(Json(NoteList { items }))
}
