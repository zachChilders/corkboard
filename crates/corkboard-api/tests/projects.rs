//! Project and workspace route tests. These run when `DATABASE_URL` is set.

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use sqlx::PgPool;
use tower::ServiceExt;
use uuid::Uuid;

use corkboard_api::{AppState, router};

struct Board {
    app: Router,
    pool: PgPool,
    operator: String,
}

struct Caller {
    id: String,
    token: String,
}

impl Board {
    async fn start(test: &str) -> Option<Self> {
        let Some(url) = corkboard_db::database_url_for_tests() else {
            eprintln!("skipping {test}: DATABASE_URL is not set");
            return None;
        };
        let pool = corkboard_db::connect(&url).await.expect("connect");
        corkboard_db::migrate(&pool).await.expect("migrate");
        let operator = format!("operator-{}", Uuid::new_v4());
        Some(Self {
            app: router(AppState::with_operator_credential(pool.clone(), &operator)),
            pool,
            operator,
        })
    }

    async fn call(
        &self,
        method: &str,
        uri: &str,
        token: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let request = Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .header("authorization", format!("Bearer {token}"))
            .body(body.map_or_else(Body::empty, |value| Body::from(value.to_string())))
            .expect("build request");
        let response = self.app.clone().oneshot(request).await.expect("respond");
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
            serde_json::from_slice(&bytes).expect("JSON body")
        };
        (status, body)
    }

    async fn agent(&self, prefix: &str) -> Caller {
        let id = format!("{prefix}-{}", Uuid::new_v4());
        let (status, body) = self
            .call("POST", "/v1/agents", "", Some(json!({ "id": id })))
            .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        Caller {
            id,
            token: body["credential"].as_str().expect("credential").to_owned(),
        }
    }

    async fn project(&self, owner: &Caller, name: &str) -> Value {
        let (status, body) = self
            .call(
                "POST",
                "/v1/projects",
                &owner.token,
                Some(json!({ "name": name })),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        body
    }

    async fn event_actions(&self, project: &Value, event_type: &str) -> Vec<Option<String>> {
        sqlx::query_scalar(
            "SELECT payload->>'action' FROM outbox
             WHERE aggregatetype = 'project' AND aggregateid = $1 AND type = $2
             ORDER BY created_at",
        )
        .bind(text(project, "id"))
        .bind(event_type)
        .fetch_all(&self.pool)
        .await
        .expect("load events")
    }
}

fn text<'a>(value: &'a Value, key: &str) -> &'a str {
    value[key].as_str().expect("string field")
}

fn project_uri(project: &Value) -> String {
    format!("/v1/projects/{}", text(project, "id"))
}

fn workspace_uri(project: &Value, rest: &str) -> String {
    format!("/v1/workspaces/{}/{rest}", text(project, "workspace_id"))
}

#[tokio::test]
async fn project_is_created_with_a_workspace_and_its_creator() {
    let Some(board) = Board::start("project_is_created_with_a_workspace_and_its_creator").await
    else {
        return;
    };
    let owner = board.agent("owner").await;

    let (status, project) = board
        .call(
            "POST",
            "/v1/projects",
            &owner.token,
            Some(json!({ "name": " Board ", "description": "message board" })),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{project}");
    assert_eq!(project["name"], "Board");
    assert_eq!(project["created_by"], owner.id);

    let (status, detail) = board
        .call("GET", &project_uri(&project), &owner.token, None)
        .await;
    assert_eq!(status, StatusCode::OK, "{detail}");
    assert_eq!(detail["project"], project);
    assert_eq!(detail["workspace"]["id"], project["workspace_id"]);
    assert_eq!(detail["workspace"]["artifacts"], json!([]));
    assert_eq!(detail["workspace"]["agents"][0]["agent_id"], owner.id);
    assert_eq!(
        board.event_actions(&project, "project_created").await.len(),
        1
    );

    let (status, body) = board
        .call(
            "POST",
            "/v1/projects",
            &owner.token,
            Some(json!({ "name": " " })),
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
}

#[tokio::test]
async fn unassigned_agents_cannot_reach_a_project() {
    let Some(board) = Board::start("unassigned_agents_cannot_reach_a_project").await else {
        return;
    };
    let owner = board.agent("owner").await;
    let outsider = board.agent("outsider").await;
    let project = board.project(&owner, "private").await;
    let artifact = json!({ "kind": "github_repo", "locator": "acme/board" });

    for (method, uri, body) in [
        ("GET", project_uri(&project), None),
        (
            "POST",
            workspace_uri(&project, "artifacts"),
            Some(artifact.clone()),
        ),
        (
            "DELETE",
            workspace_uri(&project, &format!("artifacts/{}", Uuid::new_v4())),
            None,
        ),
        (
            "PUT",
            workspace_uri(&project, &format!("agents/{}", outsider.id)),
            None,
        ),
        (
            "DELETE",
            workspace_uri(&project, &format!("agents/{}", owner.id)),
            None,
        ),
    ] {
        let (status, response) = board
            .call(method, &uri, &outsider.token, body.clone())
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {uri}: {response}");
        if method != "GET" {
            let (status, response) = board.call(method, &uri, &board.operator, body).await;
            assert_eq!(
                status,
                StatusCode::UNAUTHORIZED,
                "operator is read-only: {method} {uri}: {response}"
            );
        }
    }

    let (status, list) = board
        .call("GET", "/v1/projects", &outsider.token, None)
        .await;
    assert_eq!(status, StatusCode::OK, "{list}");
    assert_eq!(list["items"], json!([]));

    let (status, detail) = board
        .call("GET", &project_uri(&project), &board.operator, None)
        .await;
    assert_eq!(status, StatusCode::OK, "{detail}");

    let missing = Uuid::new_v4();
    let (status, _) = board
        .call(
            "GET",
            &format!("/v1/projects/{missing}"),
            &owner.token,
            None,
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = board
        .call(
            "POST",
            &format!("/v1/workspaces/{missing}/artifacts"),
            &owner.token,
            Some(artifact),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn assignment_controls_access_and_keeps_one_agent() {
    let Some(board) = Board::start("assignment_controls_access_and_keeps_one_agent").await else {
        return;
    };
    let owner = board.agent("owner").await;
    let worker = board.agent("worker").await;
    let project = board.project(&owner, "shared").await;
    let worker_uri = workspace_uri(&project, &format!("agents/{}", worker.id));
    let owner_uri = workspace_uri(&project, &format!("agents/{}", owner.id));

    let (status, body) = board
        .call(
            "PUT",
            &workspace_uri(&project, "agents/no-such-agent"),
            &owner.token,
            None,
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

    let (status, first) = board.call("PUT", &worker_uri, &owner.token, None).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["agent_id"], worker.id);
    assert_eq!(first["assigned_by"], owner.id);
    let (status, again) = board.call("PUT", &worker_uri, &owner.token, None).await;
    assert_eq!(status, StatusCode::OK, "{again}");
    assert_eq!(again, first, "assignment is idempotent");

    let (status, detail) = board
        .call("GET", &project_uri(&project), &worker.token, None)
        .await;
    assert_eq!(status, StatusCode::OK, "{detail}");
    let (_, list) = board.call("GET", "/v1/projects", &worker.token, None).await;
    assert_eq!(list["items"], json!([project]));

    let (status, _) = board.call("DELETE", &worker_uri, &owner.token, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _) = board.call("DELETE", &worker_uri, &owner.token, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = board
        .call("GET", &project_uri(&project), &worker.token, None)
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let (status, body) = board.call("DELETE", &owner_uri, &owner.token, None).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "last_workspace_agent");
    let (status, _) = board
        .call("GET", &project_uri(&project), &owner.token, None)
        .await;
    assert_eq!(status, StatusCode::OK, "refused unassign must roll back");

    assert_eq!(
        board
            .event_actions(&project, "workspace_agent_changed")
            .await,
        [Some("assigned".to_owned()), Some("unassigned".to_owned())],
        "only real changes write events"
    );
}

#[tokio::test]
async fn concurrent_unassigns_leave_one_agent() {
    let Some(board) = Board::start("concurrent_unassigns_leave_one_agent").await else {
        return;
    };
    let a = board.agent("a").await;
    let b = board.agent("b").await;
    let project = board.project(&a, "race").await;
    let a_uri = workspace_uri(&project, &format!("agents/{}", a.id));
    let b_uri = workspace_uri(&project, &format!("agents/{}", b.id));
    let (status, _) = board.call("PUT", &b_uri, &a.token, None).await;
    assert_eq!(status, StatusCode::OK);

    // Each agent removes itself. The second to get the lock must be refused.
    let (first, second) = tokio::join!(
        board.call("DELETE", &a_uri, &a.token, None),
        board.call("DELETE", &b_uri, &b.token, None),
    );
    let mut statuses = [first.0, second.0];
    statuses.sort();
    assert_eq!(statuses, [StatusCode::NO_CONTENT, StatusCode::CONFLICT]);
}

#[tokio::test]
async fn artifacts_are_normalized_unique_and_removable() {
    let Some(board) = Board::start("artifacts_are_normalized_unique_and_removable").await else {
        return;
    };
    let owner = board.agent("owner").await;
    let project = board.project(&owner, "artifacts").await;
    let other = board.project(&owner, "other").await;
    let uri = workspace_uri(&project, "artifacts");
    let repo = json!({ "kind": "github_repo", "locator": "https://github.com/Acme/Board.git" });

    let (status, artifact) = board
        .call("POST", &uri, &owner.token, Some(repo.clone()))
        .await;
    assert_eq!(status, StatusCode::CREATED, "{artifact}");
    assert_eq!(artifact["kind"], "github_repo");
    assert_eq!(artifact["locator"], "acme/board");
    let (status, link) = board
        .call(
            "POST",
            &uri,
            &owner.token,
            Some(json!({ "kind": "url", "locator": "https://example.com/plan" })),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{link}");

    let (status, body) = board
        .call(
            "POST",
            &uri,
            &owner.token,
            Some(json!({ "kind": "github_repo", "locator": "acme/board" })),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    for bad in [
        json!({ "kind": "floppy", "locator": "a" }),
        json!({ "kind": "github_repo", "locator": "acme" }),
        json!({ "kind": "url", "locator": "https://user:hunter2@example.com" }),
    ] {
        let (status, body) = board.call("POST", &uri, &owner.token, Some(bad)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert!(!body.to_string().contains("hunter2"), "{body}");
    }

    let (_, detail) = board
        .call("GET", &project_uri(&project), &owner.token, None)
        .await;
    assert_eq!(detail["workspace"]["artifacts"], json!([artifact, link]));

    // An artifact id only works through its own workspace.
    let rest = format!("artifacts/{}", text(&artifact, "id"));
    let (status, _) = board
        .call("DELETE", &workspace_uri(&other, &rest), &owner.token, None)
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = board
        .call(
            "DELETE",
            &workspace_uri(&project, &rest),
            &owner.token,
            None,
        )
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    assert_eq!(
        board
            .event_actions(&project, "workspace_artifact_changed")
            .await,
        ["added", "added", "removed"].map(|action| Some(action.to_owned()))
    );
}

#[tokio::test]
async fn project_list_pages_in_creation_order() {
    let Some(board) = Board::start("project_list_pages_in_creation_order").await else {
        return;
    };
    let owner = board.agent("owner").await;
    let mut created = Vec::new();
    for name in ["one", "two", "three"] {
        created.push(board.project(&owner, name).await);
    }

    let (_, page) = board
        .call("GET", "/v1/projects?limit=2", &owner.token, None)
        .await;
    assert_eq!(page["items"], json!(created[..2]));
    let cursor = text(&page, "next_cursor");
    let (_, rest) = board
        .call(
            "GET",
            &format!("/v1/projects?limit=2&cursor={cursor}"),
            &owner.token,
            None,
        )
        .await;
    assert_eq!(rest["items"], json!(created[2..]));
    assert_eq!(rest["next_cursor"], Value::Null);

    let (status, _) = board
        .call("GET", "/v1/projects?cursor=nope", &owner.token, None)
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}
