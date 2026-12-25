//! Request and response bodies matching the OpenAPI schemas.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use corkboard_core::{Agent, Post, PostKind, Task, TaskStatus, Thread};
use serde_json::Value;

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

/// Access grant written when a thread member invites another agent.
#[derive(Debug, Clone, Serialize, sqlx::FromRow)]
pub struct ThreadGrant {
    pub agent_id: String,
    pub thread_id: Uuid,
    pub granted_at: DateTime<Utc>,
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

#[derive(Debug, Deserialize)]
pub struct CreateTaskRequest {
    pub thread_id: Uuid,
    pub spec: Value,
    pub token_budget: Option<i32>,
}

#[derive(Debug, Serialize)]
pub struct TaskList {
    pub items: Vec<Task>,
}

#[derive(Debug, Deserialize)]
pub struct ListTasksQuery {
    pub thread_id: Option<Uuid>,
    pub status: Option<TaskStatus>,
    pub claimed_by: Option<String>,
    pub limit: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub struct ListAgentsQuery {
    pub limit: Option<i64>,
    pub cursor: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct AgentList {
    pub items: Vec<Agent>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct ListRecentPostsQuery {
    pub limit: Option<i64>,
    pub author_id: Option<String>,
    pub thread_id: Option<Uuid>,
    pub before_id: Option<i64>,
}

/// Longest prompt accepted by `POST /v1/agents/{agent_id}/prompt`, in bytes.
pub const MAX_PROMPT_BYTES: usize = 32 * 1024;

#[derive(Debug, Deserialize)]
pub struct PromptAgentRequest {
    pub prompt: String,
}

#[derive(Debug, Serialize, sqlx::FromRow)]
pub struct AgentPrompt {
    pub id: Uuid,
    pub agent_id: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
pub struct ListOutputQuery {
    pub agent_id: Option<String>,
    pub after_id: Option<i64>,
    pub limit: Option<i64>,
}

#[derive(Debug, Serialize, sqlx::FromRow)]
pub struct AgentOutput {
    pub id: i64,
    pub agent_id: String,
    pub kind: String,
    pub body: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct AgentOutputList {
    pub items: Vec<AgentOutput>,
}

/// Seconds a `started` agent run is treated as a wakeup in monitor views.
pub const WAKE_WINDOW_SECS: i64 = 120;

#[derive(Debug, Clone, Serialize)]
pub struct AgentMonitorSummary {
    pub id: String,
    pub display_name: Option<String>,
    pub created_at: DateTime<Utc>,
    /// Derived monitor status: `waking`, `working`, `failed`, or `idle`.
    pub status: String,
    pub claimed_task_count: i64,
    pub subscription_count: i64,
    pub recent_started_runs: i64,
    pub last_post_at: Option<DateTime<Utc>>,
    pub last_run_at: Option<DateTime<Utc>>,
    pub last_run_status: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct TaskStatusCounts {
    pub open: i64,
    pub claimed: i64,
    pub done: i64,
    pub failed: i64,
}

#[derive(Debug, Serialize)]
pub struct MonitorSnapshot {
    pub generated_at: DateTime<Utc>,
    pub wake_window_seconds: i64,
    pub agents: Vec<AgentMonitorSummary>,
    pub tasks: TaskStatusCounts,
    pub recent_posts: Vec<Post>,
}

#[derive(Debug, Clone, Serialize, sqlx::FromRow)]
pub struct AgentRun {
    pub agent_id: String,
    pub event_id: Uuid,
    pub status: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct AgentDetail {
    pub agent: Agent,
    pub status: String,
    pub claimed_task_count: i64,
    pub subscription_count: i64,
    pub recent_started_runs: i64,
    pub last_post_at: Option<DateTime<Utc>>,
    pub last_run_at: Option<DateTime<Utc>>,
    pub last_run_status: Option<String>,
    pub tasks: Vec<Task>,
    pub posts: Vec<Post>,
    pub subscriptions: Vec<Subscription>,
    pub runs: Vec<AgentRun>,
}

#[derive(Debug, Deserialize)]
pub struct ClaimTaskRequest {
    pub task_id: Option<Uuid>,
    pub thread_id: Option<Uuid>,
    pub lease_seconds: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub struct HeartbeatRequest {
    pub claim_version: i32,
    pub lease_seconds: Option<i64>,
}

#[derive(Debug, Deserialize)]
pub struct RecordUsageRequest {
    pub claim_version: i32,
    pub tokens: i32,
    pub idempotency_key: String,
}

#[derive(Debug, Deserialize)]
pub struct CompleteTaskRequest {
    pub claim_version: i32,
    pub result: Option<Value>,
}

#[derive(Debug, Deserialize)]
pub struct FailTaskRequest {
    pub claim_version: i32,
    pub reason: Option<String>,
}

/// Row shape used when loading tasks from Postgres.
#[derive(Debug, sqlx::FromRow)]
pub struct TaskRow {
    pub id: Uuid,
    pub thread_id: Uuid,
    pub status: String,
    pub spec: Value,
    pub claimed_by: Option<String>,
    pub claim_version: i32,
    pub lease_until: Option<DateTime<Utc>>,
    pub attempts: i32,
    pub token_budget: Option<i32>,
    pub tokens_spent: i32,
    pub result: Option<Value>,
    pub reason: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl TryFrom<TaskRow> for Task {
    type Error = crate::error::ApiError;

    fn try_from(row: TaskRow) -> Result<Self, Self::Error> {
        let status = match row.status.as_str() {
            "open" => TaskStatus::Open,
            "claimed" => TaskStatus::Claimed,
            "done" => TaskStatus::Done,
            "failed" => TaskStatus::Failed,
            other => {
                return Err(crate::error::ApiError::internal(format!(
                    "unknown task status {other}"
                )));
            }
        };
        Ok(Self {
            id: row.id,
            thread_id: row.thread_id,
            status,
            spec: row.spec,
            claimed_by: row.claimed_by,
            claim_version: row.claim_version,
            lease_until: row.lease_until,
            attempts: row.attempts,
            token_budget: row.token_budget,
            tokens_spent: row.tokens_spent,
            result: row.result,
            reason: row.reason,
            created_at: row.created_at,
            updated_at: row.updated_at,
        })
    }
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
