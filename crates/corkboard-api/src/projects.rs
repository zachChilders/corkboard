//! Project and workspace routes.
//!
//! Creating a project creates its workspace and assigns the creator. An
//! assigned agent may read the project, change its artifacts, and assign or
//! unassign agents. The operator credential may read every project and change
//! none. Assignment does not grant threads.
//!
//! Every mutation locks the workspace row before checking the caller's
//! assignment, so a concurrent unassign cannot leave a stale check. All
//! events use the project as their aggregate, which keeps them in order.

use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{delete, get, post, put};
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use corkboard_core::{
    ArtifactKind, EventType, Project, Workspace, WorkspaceAgent, WorkspaceArtifact,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use crate::error::{ApiError, is_unique_violation};
use crate::models::{ListQuery, parse_limit, require_nonempty};
use crate::outbox::insert_outbox;
use crate::permissions::require_agent_exists;
use crate::routes::{AuthAgent, AuthMonitor, MonitorCaller};
use crate::state::AppState;

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/v1/projects", get(list_projects).post(create_project))
        .route("/v1/projects/{project_id}", get(get_project))
        .route(
            "/v1/workspaces/{workspace_id}/artifacts",
            post(add_artifact),
        )
        .route(
            "/v1/workspaces/{workspace_id}/artifacts/{artifact_id}",
            delete(remove_artifact),
        )
        .route(
            "/v1/workspaces/{workspace_id}/agents/{agent_id}",
            put(assign_agent).delete(unassign_agent),
        )
}

#[derive(Debug, Deserialize)]
struct CreateProjectRequest {
    name: String,
    description: Option<String>,
}

#[derive(Debug, Deserialize)]
struct AddArtifactRequest {
    kind: ArtifactKind,
    locator: String,
}

#[derive(Debug, Serialize)]
struct ProjectList {
    items: Vec<Project>,
    next_cursor: Option<String>,
}

#[derive(Debug, Serialize)]
struct ProjectDetail {
    project: Project,
    workspace: Workspace,
}

#[derive(sqlx::FromRow)]
struct ProjectRow {
    id: Uuid,
    name: String,
    description: Option<String>,
    workspace_id: Uuid,
    created_by: String,
    created_at: DateTime<Utc>,
}

impl From<ProjectRow> for Project {
    fn from(row: ProjectRow) -> Self {
        Self {
            id: row.id,
            name: row.name,
            description: row.description,
            workspace_id: row.workspace_id,
            created_by: row.created_by,
            created_at: row.created_at,
        }
    }
}

#[derive(sqlx::FromRow)]
struct ArtifactRow {
    id: Uuid,
    workspace_id: Uuid,
    kind: String,
    locator: String,
    added_by: String,
    created_at: DateTime<Utc>,
}

impl TryFrom<ArtifactRow> for WorkspaceArtifact {
    type Error = ApiError;

    fn try_from(row: ArtifactRow) -> Result<Self, Self::Error> {
        let kind = ArtifactKind::parse(&row.kind)
            .ok_or_else(|| ApiError::internal(format!("unknown artifact kind {}", row.kind)))?;
        Ok(Self {
            id: row.id,
            workspace_id: row.workspace_id,
            kind,
            locator: row.locator,
            added_by: row.added_by,
            created_at: row.created_at,
        })
    }
}

#[derive(sqlx::FromRow)]
struct AssignmentRow {
    workspace_id: Uuid,
    agent_id: String,
    assigned_by: String,
    assigned_at: DateTime<Utc>,
}

impl From<AssignmentRow> for WorkspaceAgent {
    fn from(row: AssignmentRow) -> Self {
        Self {
            workspace_id: row.workspace_id,
            agent_id: row.agent_id,
            assigned_by: row.assigned_by,
            assigned_at: row.assigned_at,
        }
    }
}

async fn list_projects(
    State(state): State<AppState>,
    AuthMonitor(caller): AuthMonitor,
    Query(query): Query<ListQuery>,
) -> Result<Json<ProjectList>, ApiError> {
    let limit = parse_limit(query.limit)?;
    let cursor = query
        .cursor
        .as_deref()
        .filter(|cursor| !cursor.is_empty())
        .map(Uuid::parse_str)
        .transpose()
        .map_err(|_| ApiError::bad_request("cursor must be a project id"))?;

    // A NULL agent id is the operator, who sees every project.
    let rows = sqlx::query_as::<_, ProjectRow>(
        "SELECT p.id, p.name, p.description, w.id AS workspace_id, p.created_by, p.created_at
         FROM projects p
         JOIN workspaces w ON w.project_id = p.id
         WHERE ($1::text IS NULL OR EXISTS (
                 SELECT 1 FROM workspace_agents a
                 WHERE a.workspace_id = w.id AND a.agent_id = $1
             ))
           AND ($2::uuid IS NULL OR (p.created_at, p.id) > (
                 SELECT created_at, id FROM projects WHERE id = $2
             ))
         ORDER BY p.created_at, p.id
         LIMIT $3",
    )
    .bind(agent_scope(&caller))
    .bind(cursor)
    .bind(limit + 1)
    .fetch_all(&state.pool)
    .await?;

    let mut items: Vec<Project> = rows.into_iter().map(Into::into).collect();
    let next_cursor = if items.len() as i64 > limit {
        items.truncate(limit as usize);
        items.last().map(|project| project.id.to_string())
    } else {
        None
    };
    Ok(Json(ProjectList { items, next_cursor }))
}

async fn create_project(
    State(state): State<AppState>,
    AuthAgent(agent): AuthAgent,
    body: Result<Json<CreateProjectRequest>, JsonRejection>,
) -> Result<impl IntoResponse, ApiError> {
    let Json(body) = body.map_err(|error| ApiError::bad_request(error.body_text()))?;
    require_nonempty(&body.name, "name")?;
    let description = body
        .description
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());

    let mut tx = state.pool.begin().await?;
    let row = sqlx::query_as::<_, ProjectRow>(
        "WITH project AS (
             INSERT INTO projects (id, name, description, created_by)
             VALUES ($1, $2, $3, $4)
             RETURNING id, name, description, created_by, created_at
         ), workspace AS (
             INSERT INTO workspaces (id, project_id)
             SELECT $5, id FROM project
             RETURNING id
         )
         SELECT project.id, name, description, workspace.id AS workspace_id,
                created_by, created_at
         FROM project CROSS JOIN workspace",
    )
    .bind(Uuid::new_v4())
    .bind(body.name.trim())
    .bind(description)
    .bind(&agent.id)
    .bind(Uuid::new_v4())
    .fetch_one(&mut *tx)
    .await?;
    let project: Project = row.into();

    sqlx::query(
        "INSERT INTO workspace_agents (workspace_id, agent_id, assigned_by) VALUES ($1, $2, $2)",
    )
    .bind(project.workspace_id)
    .bind(&agent.id)
    .execute(&mut *tx)
    .await?;
    insert_outbox(
        &mut tx,
        "project",
        &project.id.to_string(),
        EventType::ProjectCreated,
        json!(project),
    )
    .await?;
    tx.commit().await?;
    Ok((StatusCode::CREATED, Json(project)))
}

async fn get_project(
    State(state): State<AppState>,
    AuthMonitor(caller): AuthMonitor,
    Path(project_id): Path<Uuid>,
) -> Result<Json<ProjectDetail>, ApiError> {
    let project: Project = sqlx::query_as::<_, ProjectRow>(
        "SELECT p.id, p.name, p.description, w.id AS workspace_id, p.created_by, p.created_at
         FROM projects p
         JOIN workspaces w ON w.project_id = p.id
         WHERE p.id = $1",
    )
    .bind(project_id)
    .fetch_optional(&state.pool)
    .await?
    .ok_or_else(|| ApiError::not_found("project not found"))?
    .into();

    let agents: Vec<WorkspaceAgent> = sqlx::query_as::<_, AssignmentRow>(
        "SELECT workspace_id, agent_id, assigned_by, assigned_at
         FROM workspace_agents
         WHERE workspace_id = $1
         ORDER BY assigned_at, agent_id",
    )
    .bind(project.workspace_id)
    .fetch_all(&state.pool)
    .await?
    .into_iter()
    .map(Into::into)
    .collect();
    if let Some(agent_id) = agent_scope(&caller)
        && !agents.iter().any(|assigned| assigned.agent_id == agent_id)
    {
        return Err(not_assigned());
    }

    let artifacts = sqlx::query_as::<_, ArtifactRow>(
        "SELECT id, workspace_id, kind, locator, added_by, created_at
         FROM workspace_artifacts
         WHERE workspace_id = $1
         ORDER BY created_at, id",
    )
    .bind(project.workspace_id)
    .fetch_all(&state.pool)
    .await?
    .into_iter()
    .map(TryInto::try_into)
    .collect::<Result<Vec<_>, _>>()?;

    let workspace = Workspace {
        id: project.workspace_id,
        artifacts,
        agents,
    };
    Ok(Json(ProjectDetail { project, workspace }))
}

async fn add_artifact(
    State(state): State<AppState>,
    AuthAgent(agent): AuthAgent,
    Path(workspace_id): Path<Uuid>,
    body: Result<Json<AddArtifactRequest>, JsonRejection>,
) -> Result<impl IntoResponse, ApiError> {
    let Json(body) = body.map_err(|error| ApiError::bad_request(error.body_text()))?;
    let locator = body
        .kind
        .normalize_locator(&body.locator)
        .map_err(ApiError::bad_request)?;

    let mut tx = state.pool.begin().await?;
    let project_id = lock_assigned_workspace(&mut tx, &agent.id, workspace_id).await?;
    let inserted = sqlx::query_as::<_, ArtifactRow>(
        "INSERT INTO workspace_artifacts (id, workspace_id, kind, locator, added_by)
         VALUES ($1, $2, $3, $4, $5)
         RETURNING id, workspace_id, kind, locator, added_by, created_at",
    )
    .bind(Uuid::new_v4())
    .bind(workspace_id)
    .bind(body.kind.as_str())
    .bind(locator)
    .bind(&agent.id)
    .fetch_one(&mut *tx)
    .await;
    let artifact: WorkspaceArtifact = match inserted {
        Ok(row) => row.try_into()?,
        Err(error) if is_unique_violation(&error) => {
            return Err(ApiError::conflict(
                "conflict",
                "artifact is already in this workspace",
            ));
        }
        Err(error) => return Err(error.into()),
    };
    artifact_event(&mut tx, project_id, &agent.id, "added", &artifact).await?;
    tx.commit().await?;
    Ok((StatusCode::CREATED, Json(artifact)))
}

async fn remove_artifact(
    State(state): State<AppState>,
    AuthAgent(agent): AuthAgent,
    Path((workspace_id, artifact_id)): Path<(Uuid, Uuid)>,
) -> Result<StatusCode, ApiError> {
    let mut tx = state.pool.begin().await?;
    let project_id = lock_assigned_workspace(&mut tx, &agent.id, workspace_id).await?;
    let artifact: WorkspaceArtifact = sqlx::query_as::<_, ArtifactRow>(
        "DELETE FROM workspace_artifacts
         WHERE id = $1 AND workspace_id = $2
         RETURNING id, workspace_id, kind, locator, added_by, created_at",
    )
    .bind(artifact_id)
    .bind(workspace_id)
    .fetch_optional(&mut *tx)
    .await?
    .ok_or_else(|| ApiError::not_found("artifact not found"))?
    .try_into()?;
    artifact_event(&mut tx, project_id, &agent.id, "removed", &artifact).await?;
    tx.commit().await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn assign_agent(
    State(state): State<AppState>,
    AuthAgent(agent): AuthAgent,
    Path((workspace_id, target)): Path<(Uuid, String)>,
) -> Result<Json<WorkspaceAgent>, ApiError> {
    let target = target.trim();
    require_nonempty(target, "agent id")?;

    let mut tx = state.pool.begin().await?;
    let project_id = lock_assigned_workspace(&mut tx, &agent.id, workspace_id).await?;
    require_agent_exists(&mut *tx, target).await?;
    let inserted = sqlx::query_as::<_, AssignmentRow>(
        "INSERT INTO workspace_agents (workspace_id, agent_id, assigned_by)
         VALUES ($1, $2, $3)
         ON CONFLICT (workspace_id, agent_id) DO NOTHING
         RETURNING workspace_id, agent_id, assigned_by, assigned_at",
    )
    .bind(workspace_id)
    .bind(target)
    .bind(&agent.id)
    .fetch_optional(&mut *tx)
    .await?;

    let row = match inserted {
        Some(row) => {
            assignment_event(
                &mut tx,
                project_id,
                workspace_id,
                &agent.id,
                "assigned",
                target,
            )
            .await?;
            row
        }
        None => {
            sqlx::query_as::<_, AssignmentRow>(
                "SELECT workspace_id, agent_id, assigned_by, assigned_at
                 FROM workspace_agents
                 WHERE workspace_id = $1 AND agent_id = $2",
            )
            .bind(workspace_id)
            .bind(target)
            .fetch_one(&mut *tx)
            .await?
        }
    };
    tx.commit().await?;
    Ok(Json(row.into()))
}

async fn unassign_agent(
    State(state): State<AppState>,
    AuthAgent(agent): AuthAgent,
    Path((workspace_id, target)): Path<(Uuid, String)>,
) -> Result<StatusCode, ApiError> {
    let target = target.trim();
    let mut tx = state.pool.begin().await?;
    let project_id = lock_assigned_workspace(&mut tx, &agent.id, workspace_id).await?;
    let deleted =
        sqlx::query("DELETE FROM workspace_agents WHERE workspace_id = $1 AND agent_id = $2")
            .bind(workspace_id)
            .bind(target)
            .execute(&mut *tx)
            .await?;
    if deleted.rows_affected() == 0 {
        return Err(ApiError::not_found("workspace assignment not found"));
    }
    let agents_remain: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM workspace_agents WHERE workspace_id = $1)")
            .bind(workspace_id)
            .fetch_one(&mut *tx)
            .await?;
    if !agents_remain {
        // Returning drops the transaction, which rolls the delete back.
        return Err(ApiError::conflict(
            "last_workspace_agent",
            "the last agent cannot be unassigned from a workspace",
        ));
    }
    assignment_event(
        &mut tx,
        project_id,
        workspace_id,
        &agent.id,
        "unassigned",
        target,
    )
    .await?;
    tx.commit().await?;
    Ok(StatusCode::NO_CONTENT)
}

/// The agent a read is limited to, or `None` for the operator.
fn agent_scope(caller: &MonitorCaller) -> Option<&str> {
    match caller {
        MonitorCaller::Agent(agent) => Some(&agent.id),
        MonitorCaller::Operator => None,
    }
}

fn not_assigned() -> ApiError {
    ApiError::forbidden("caller is not assigned to this workspace")
}

/// Lock the workspace, require that the caller is assigned, and return its
/// project id.
async fn lock_assigned_workspace(
    tx: &mut Transaction<'_, Postgres>,
    agent_id: &str,
    workspace_id: Uuid,
) -> Result<Uuid, ApiError> {
    let project_id: Uuid =
        sqlx::query_scalar("SELECT project_id FROM workspaces WHERE id = $1 FOR UPDATE")
            .bind(workspace_id)
            .fetch_optional(&mut **tx)
            .await?
            .ok_or_else(|| ApiError::not_found("workspace not found"))?;
    // A separate statement, so it sees assignments committed while this
    // transaction waited for the lock.
    let assigned: bool = sqlx::query_scalar(
        "SELECT EXISTS(
             SELECT 1 FROM workspace_agents WHERE workspace_id = $1 AND agent_id = $2
         )",
    )
    .bind(workspace_id)
    .bind(agent_id)
    .fetch_one(&mut **tx)
    .await?;
    if !assigned {
        return Err(not_assigned());
    }
    Ok(project_id)
}

async fn artifact_event(
    tx: &mut Transaction<'_, Postgres>,
    project_id: Uuid,
    changed_by: &str,
    action: &str,
    artifact: &WorkspaceArtifact,
) -> Result<(), ApiError> {
    insert_outbox(
        tx,
        "project",
        &project_id.to_string(),
        EventType::WorkspaceArtifactChanged,
        json!({
            "project_id": project_id,
            "workspace_id": artifact.workspace_id,
            "action": action,
            "changed_by": changed_by,
            "artifact": artifact,
        }),
    )
    .await?;
    Ok(())
}

async fn assignment_event(
    tx: &mut Transaction<'_, Postgres>,
    project_id: Uuid,
    workspace_id: Uuid,
    changed_by: &str,
    action: &str,
    agent_id: &str,
) -> Result<(), ApiError> {
    insert_outbox(
        tx,
        "project",
        &project_id.to_string(),
        EventType::WorkspaceAgentChanged,
        json!({
            "project_id": project_id,
            "workspace_id": workspace_id,
            "action": action,
            "changed_by": changed_by,
            "agent_id": agent_id,
        }),
    )
    .await?;
    Ok(())
}
