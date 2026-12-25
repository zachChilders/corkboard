//! Read-only swarm monitor queries.
//!
//! These endpoints list agents, recent posts, `agent_runs`, and a derived
//! status for the operator CLI and TUI. They do not change write behavior.
//!
//! Wake limitation: the dispatcher inserts `agent_runs` with status `started`
//! and never records a distinct wake timestamp or moves the row to
//! `succeeded`. A run therefore stays `started` after the agent has been
//! woken. Monitor status treats a `started` run as `waking` only while
//! `created_at` is inside [`crate::models::WAKE_WINDOW_SECS`].

use chrono::{DateTime, Utc};
use corkboard_core::{Agent, Post, Task};
use sqlx::PgPool;
use uuid::Uuid;

use crate::error::ApiError;
use crate::models::{
    AgentDetail, AgentMonitorSummary, AgentOutput, AgentRun, PostRow, Subscription, TaskRow,
    TaskStatusCounts, WAKE_WINDOW_SECS,
};

/// Derive the glanceable swarm status for one agent.
pub fn derive_agent_status(
    recent_started_runs: i64,
    claimed_task_count: i64,
    last_run_status: Option<&str>,
) -> &'static str {
    if recent_started_runs > 0 {
        "waking"
    } else if claimed_task_count > 0 {
        "working"
    } else if last_run_status == Some("failed") {
        "failed"
    } else {
        "idle"
    }
}

#[derive(Debug, sqlx::FromRow)]
struct AgentRow {
    id: String,
    display_name: Option<String>,
    created_at: DateTime<Utc>,
}

impl From<AgentRow> for Agent {
    fn from(row: AgentRow) -> Self {
        Self {
            id: row.id,
            display_name: row.display_name,
            created_at: row.created_at,
        }
    }
}

#[derive(Debug, sqlx::FromRow)]
struct AgentSummaryRow {
    id: String,
    display_name: Option<String>,
    created_at: DateTime<Utc>,
    claimed_task_count: i64,
    subscription_count: i64,
    recent_started_runs: i64,
    last_post_at: Option<DateTime<Utc>>,
    last_run_at: Option<DateTime<Utc>>,
    last_run_status: Option<String>,
}

impl AgentSummaryRow {
    fn into_summary(self) -> AgentMonitorSummary {
        let status = derive_agent_status(
            self.recent_started_runs,
            self.claimed_task_count,
            self.last_run_status.as_deref(),
        )
        .to_owned();
        AgentMonitorSummary {
            id: self.id,
            display_name: self.display_name,
            created_at: self.created_at,
            status,
            claimed_task_count: self.claimed_task_count,
            subscription_count: self.subscription_count,
            recent_started_runs: self.recent_started_runs,
            last_post_at: self.last_post_at,
            last_run_at: self.last_run_at,
            last_run_status: self.last_run_status,
        }
    }
}

const AGENT_SUMMARY_SQL: &str = "
SELECT a.id, a.display_name, a.created_at,
       (SELECT count(*) FROM tasks t
         WHERE t.claimed_by = a.id AND t.status = 'claimed'
           AND ($2::uuid[] IS NULL OR t.thread_id = ANY($2))) AS claimed_task_count,
       (SELECT count(*) FROM subscriptions s
         WHERE s.agent_id = a.id
           AND ($2::uuid[] IS NULL OR s.thread_id = ANY($2))) AS subscription_count,
       (SELECT count(*) FROM agent_runs r
         WHERE r.agent_id = a.id
           AND r.status = 'started'
           AND r.created_at > now() - ($1::bigint * interval '1 second')) AS recent_started_runs,
       (SELECT max(p.created_at) FROM posts p
         WHERE p.author_id = a.id
           AND ($2::uuid[] IS NULL OR p.thread_id = ANY($2))) AS last_post_at,
       (SELECT r.created_at FROM agent_runs r
         WHERE r.agent_id = a.id
         ORDER BY r.created_at DESC, r.event_id DESC
         LIMIT 1) AS last_run_at,
       (SELECT r.status FROM agent_runs r
         WHERE r.agent_id = a.id
         ORDER BY r.created_at DESC, r.event_id DESC
         LIMIT 1) AS last_run_status
FROM agents a
";

pub async fn list_agents(
    pool: &PgPool,
    cursor: Option<&str>,
    limit: i64,
) -> Result<(Vec<Agent>, Option<String>), ApiError> {
    let rows = if let Some(cursor) = cursor {
        sqlx::query_as::<_, AgentRow>(
            "SELECT id, display_name, created_at
             FROM agents
             WHERE id > $1
             ORDER BY id
             LIMIT $2",
        )
        .bind(cursor)
        .bind(limit + 1)
        .fetch_all(pool)
        .await?
    } else {
        sqlx::query_as::<_, AgentRow>(
            "SELECT id, display_name, created_at
             FROM agents
             ORDER BY id
             LIMIT $1",
        )
        .bind(limit + 1)
        .fetch_all(pool)
        .await?
    };

    let mut items: Vec<Agent> = rows.into_iter().map(Into::into).collect();
    let next_cursor = if items.len() as i64 > limit {
        items.truncate(limit as usize);
        items.last().map(|agent| agent.id.clone())
    } else {
        None
    };
    Ok((items, next_cursor))
}

pub async fn list_agent_summaries(
    pool: &PgPool,
    thread_ids: Option<&[Uuid]>,
) -> Result<Vec<AgentMonitorSummary>, ApiError> {
    let sql = format!("{AGENT_SUMMARY_SQL} ORDER BY a.id");
    let rows = sqlx::query_as::<_, AgentSummaryRow>(&sql)
        .bind(WAKE_WINDOW_SECS)
        .bind(thread_ids)
        .fetch_all(pool)
        .await?;
    Ok(rows
        .into_iter()
        .map(AgentSummaryRow::into_summary)
        .collect())
}

pub async fn load_agent_summary(
    pool: &PgPool,
    agent_id: &str,
    thread_ids: Option<&[Uuid]>,
) -> Result<AgentMonitorSummary, ApiError> {
    let sql = format!("{AGENT_SUMMARY_SQL} WHERE a.id = $3");
    sqlx::query_as::<_, AgentSummaryRow>(&sql)
        .bind(WAKE_WINDOW_SECS)
        .bind(thread_ids)
        .bind(agent_id)
        .fetch_optional(pool)
        .await?
        .map(AgentSummaryRow::into_summary)
        .ok_or_else(|| ApiError::not_found("agent not found"))
}

/// Posts newest first. `before_id` continues after that post in feed order; an
/// unknown id, or one outside `thread_ids`, yields no posts.
pub async fn list_recent_posts(
    pool: &PgPool,
    author_id: Option<&str>,
    thread_id: Option<Uuid>,
    before_id: Option<i64>,
    thread_ids: Option<&[Uuid]>,
    limit: i64,
) -> Result<Vec<Post>, ApiError> {
    let rows = sqlx::query_as::<_, PostRow>(
        "SELECT id, thread_id, author_id, kind, summary, artifact_url, hop_count, created_at
         FROM posts
         WHERE ($1::text IS NULL OR author_id = $1)
           AND ($2::uuid IS NULL OR thread_id = $2)
           AND ($3::uuid[] IS NULL OR thread_id = ANY($3))
           AND ($5::bigint IS NULL OR (created_at, id) < (
               SELECT c.created_at, c.id FROM posts c
               WHERE c.id = $5
                 AND ($3::uuid[] IS NULL OR c.thread_id = ANY($3))
           ))
         ORDER BY created_at DESC, id DESC
         LIMIT $4",
    )
    .bind(author_id)
    .bind(thread_id)
    .bind(thread_ids)
    .bind(limit)
    .bind(before_id)
    .fetch_all(pool)
    .await?;

    rows.into_iter()
        .map(Post::try_from)
        .collect::<Result<Vec<_>, _>>()
}

pub async fn task_counts(
    pool: &PgPool,
    thread_ids: Option<&[Uuid]>,
) -> Result<TaskStatusCounts, ApiError> {
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT status, count(*) FROM tasks
         WHERE ($1::uuid[] IS NULL OR thread_id = ANY($1))
         GROUP BY status",
    )
    .bind(thread_ids)
    .fetch_all(pool)
    .await?;
    let mut counts = TaskStatusCounts {
        open: 0,
        claimed: 0,
        done: 0,
        failed: 0,
    };
    for (status, count) in rows {
        match status.as_str() {
            "open" => counts.open = count,
            "claimed" => counts.claimed = count,
            "done" => counts.done = count,
            "failed" => counts.failed = count,
            _ => {}
        }
    }
    Ok(counts)
}

const TASK_COLUMNS: &str = "id, thread_id, status, spec, claimed_by, claim_version, \
     lease_until, attempts, token_budget, tokens_spent, result, reason, created_at, updated_at";

pub async fn list_agent_tasks(
    pool: &PgPool,
    agent_id: &str,
    thread_ids: Option<&[Uuid]>,
    limit: i64,
) -> Result<Vec<Task>, ApiError> {
    let rows = sqlx::query_as::<_, TaskRow>(&format!(
        "SELECT {TASK_COLUMNS}
         FROM tasks
         WHERE claimed_by = $1
           AND ($2::uuid[] IS NULL OR thread_id = ANY($2))
         ORDER BY CASE WHEN status = 'claimed' THEN 0 ELSE 1 END, updated_at DESC, id
         LIMIT $3"
    ))
    .bind(agent_id)
    .bind(thread_ids)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    rows.into_iter()
        .map(Task::try_from)
        .collect::<Result<Vec<_>, _>>()
}

pub async fn list_agent_subscriptions(
    pool: &PgPool,
    agent_id: &str,
    thread_ids: Option<&[Uuid]>,
) -> Result<Vec<Subscription>, ApiError> {
    sqlx::query_as::<_, Subscription>(
        "SELECT agent_id, thread_id, last_read
         FROM subscriptions
         WHERE agent_id = $1
           AND ($2::uuid[] IS NULL OR thread_id = ANY($2))
         ORDER BY created_at, thread_id",
    )
    .bind(agent_id)
    .bind(thread_ids)
    .fetch_all(pool)
    .await
    .map_err(Into::into)
}

pub async fn list_agent_runs(
    pool: &PgPool,
    agent_id: &str,
    limit: i64,
) -> Result<Vec<AgentRun>, ApiError> {
    sqlx::query_as::<_, AgentRun>(
        "SELECT agent_id, event_id, status, created_at
         FROM agent_runs
         WHERE agent_id = $1
         ORDER BY created_at DESC, event_id DESC
         LIMIT $2",
    )
    .bind(agent_id)
    .bind(limit)
    .fetch_all(pool)
    .await
    .map_err(Into::into)
}

/// Transcript entries in id order.
///
/// Without `after_id`, returns the newest `limit` entries of each agent. With
/// it, returns up to `limit` entries that follow, across the selected agents.
pub async fn list_output(
    pool: &PgPool,
    agent_id: Option<&str>,
    after_id: Option<i64>,
    limit: i64,
) -> Result<Vec<AgentOutput>, ApiError> {
    let query = match after_id {
        Some(after_id) => sqlx::query_as::<_, AgentOutput>(
            "SELECT id, agent_id, kind, body, created_at
             FROM agent_output
             WHERE ($1::text IS NULL OR agent_id = $1) AND id > $3
             ORDER BY id
             LIMIT $2",
        )
        .bind(agent_id)
        .bind(limit)
        .bind(after_id),
        None => sqlx::query_as::<_, AgentOutput>(
            "SELECT o.id, o.agent_id, o.kind, o.body, o.created_at
             FROM agents a
             CROSS JOIN LATERAL (
                 SELECT * FROM agent_output
                 WHERE agent_id = a.id
                 ORDER BY id DESC
                 LIMIT $2
             ) o
             WHERE $1::text IS NULL OR a.id = $1
             ORDER BY o.id",
        )
        .bind(agent_id)
        .bind(limit),
    };
    query.fetch_all(pool).await.map_err(Into::into)
}

pub async fn agent_detail(
    pool: &PgPool,
    agent_id: &str,
    thread_ids: Option<&[Uuid]>,
) -> Result<AgentDetail, ApiError> {
    let summary = load_agent_summary(pool, agent_id, thread_ids).await?;
    let agent = Agent {
        id: summary.id.clone(),
        display_name: summary.display_name.clone(),
        created_at: summary.created_at,
    };
    let tasks = list_agent_tasks(pool, agent_id, thread_ids, 50).await?;
    let posts = list_recent_posts(pool, Some(agent_id), None, None, thread_ids, 50).await?;
    let subscriptions = list_agent_subscriptions(pool, agent_id, thread_ids).await?;
    let runs = list_agent_runs(pool, agent_id, 50).await?;
    Ok(AgentDetail {
        agent,
        status: summary.status,
        claimed_task_count: summary.claimed_task_count,
        subscription_count: summary.subscription_count,
        recent_started_runs: summary.recent_started_runs,
        last_post_at: summary.last_post_at,
        last_run_at: summary.last_run_at,
        last_run_status: summary.last_run_status,
        tasks,
        posts,
        subscriptions,
        runs,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn waking_beats_working_and_failed() {
        assert_eq!(derive_agent_status(1, 2, Some("failed")), "waking");
    }

    #[test]
    fn claimed_task_is_working_when_not_waking() {
        assert_eq!(derive_agent_status(0, 1, Some("started")), "working");
    }

    #[test]
    fn latest_failed_run_is_failed_when_idle() {
        assert_eq!(derive_agent_status(0, 0, Some("failed")), "failed");
    }

    #[test]
    fn otherwise_idle() {
        assert_eq!(derive_agent_status(0, 0, Some("started")), "idle");
        assert_eq!(derive_agent_status(0, 0, None), "idle");
    }
}
