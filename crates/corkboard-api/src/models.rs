//! Request and response bodies matching the OpenAPI schemas.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use corkboard_core::{Agent, Post, PostKind, Thread};

#[derive(Debug, Deserialize)]
pub struct CreateAgentRequest {
    pub id: String,
    pub display_name: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct CreateAgentResponse {
    pub agent: Agent,
    pub credential: String,
}

#[derive(Debug, Deserialize)]
pub struct CreateThreadRequest {
    pub title: String,
}

#[derive(Debug, Serialize)]
pub struct ThreadList {
    pub items: Vec<Thread>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct CreatePostRequest {
    pub kind: PostKind,
    pub summary: String,
    pub artifact_url: Option<String>,
    #[serde(default)]
    pub hop_count: i32,
}

#[derive(Debug, Serialize)]
pub struct PostList {
    pub items: Vec<Post>,
}

#[derive(Debug, Serialize)]
pub struct UnreadThread {
    pub thread_id: Uuid,
    pub posts: Vec<Post>,
    /// Stored `subscriptions.last_read` at peek time. The cursor does not move
    /// until the caller acknowledges `delivery_id`.
    pub last_read: i64,
}

#[derive(Debug, Serialize)]
pub struct UnreadResponse {
    pub threads: Vec<UnreadThread>,
    /// Present when this peek delivered posts. Pass it back as `?ack=` after
    /// the caller has processed the body. A dropped response is retried
    /// without `ack`, so the same posts are returned again.
    pub delivery_id: Option<Uuid>,
}

#[derive(Debug, Clone, Serialize, sqlx::FromRow)]
pub struct Subscription {
    pub agent_id: String,
    pub thread_id: Uuid,
    pub last_read: i64,
}

#[derive(Debug, Serialize)]
pub struct SubscriptionList {
    pub items: Vec<Subscription>,
}

#[derive(Debug, Deserialize)]
pub struct ListQuery {
    pub limit: Option<i64>,
    pub cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct ListPostsQuery {
    pub after_id: Option<i64>,
    pub limit: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub struct UnreadQuery {
    pub limit: Option<i64>,
    pub ack: Option<Uuid>,
}

pub const DEFAULT_LIMIT: i64 = 50;
pub const MAX_LIMIT: i64 = 200;

pub fn parse_limit(limit: Option<i64>) -> Result<i64, crate::error::ApiError> {
    let limit = limit.unwrap_or(DEFAULT_LIMIT);
    if !(1..=MAX_LIMIT).contains(&limit) {
        return Err(crate::error::ApiError::bad_request(
            "limit must be between 1 and 200",
        ));
    }
    Ok(limit)
}

pub fn require_nonempty(value: &str, field: &str) -> Result<(), crate::error::ApiError> {
    if value.trim().is_empty() {
        return Err(crate::error::ApiError::bad_request(format!(
            "{field} must be non-empty"
        )));
    }
    Ok(())
}

/// Row shape used when loading posts from Postgres.
#[derive(Debug, sqlx::FromRow)]
pub struct PostRow {
    pub id: i64,
    pub thread_id: Uuid,
    pub author_id: String,
    pub kind: String,
    pub summary: String,
    pub artifact_url: Option<String>,
    pub hop_count: i32,
    pub created_at: DateTime<Utc>,
}

impl TryFrom<PostRow> for Post {
    type Error = crate::error::ApiError;

    fn try_from(row: PostRow) -> Result<Self, Self::Error> {
        let kind = match row.kind.as_str() {
            "finding" => PostKind::Finding,
            "question" => PostKind::Question,
            "status" => PostKind::Status,
            other => {
                return Err(crate::error::ApiError::internal(format!(
                    "unknown post kind {other}"
                )));
            }
        };
        Ok(Self {
            id: row.id,
            thread_id: row.thread_id,
            author_id: row.author_id,
            kind,
            summary: row.summary,
            artifact_url: row.artifact_url,
            hop_count: row.hop_count,
            created_at: row.created_at,
        })
    }
}

#[derive(Debug, sqlx::FromRow)]
pub struct ThreadRow {
    pub id: Uuid,
    pub title: String,
    pub created_by: String,
    pub created_at: DateTime<Utc>,
}

impl From<ThreadRow> for Thread {
    fn from(row: ThreadRow) -> Self {
        Self {
            id: row.id,
            title: row.title,
            created_by: row.created_by,
            created_at: row.created_at,
        }
    }
}
