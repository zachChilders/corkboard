//! Operator CLI tests against a local mock board API.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use corkboard_cli::{EXIT_OK, EXIT_UNAUTHORIZED, EXIT_UNHEALTHY, EXIT_USAGE};
use serde_json::{Value, json};

const CREDENTIAL: &str = "test-agent-credential-do-not-print";
const THREAD_ID: &str = "11111111-1111-4111-8111-111111111111";

#[derive(Clone, Debug)]
struct RecordedRequest {
    method: String,
    path: String,
    query: String,
    headers: HashMap<String, String>,
    body: String,
}

struct MockResponse {
    status: u16,
    body: Value,
}

struct MockApi {
    base_url: String,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl MockApi {
    fn start(handler: impl Fn(&RecordedRequest) -> MockResponse + Send + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock API");
        listener
            .set_nonblocking(true)
            .expect("nonblocking mock listener");
        let addr = listener.local_addr().expect("mock addr");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let thread_requests = Arc::clone(&requests);
        let thread_stop = Arc::clone(&stop);

        let thread = thread::spawn(move || {
            while !thread_stop.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        if let Some(request) = read_request(stream.try_clone().expect("clone")) {
                            thread_requests
                                .lock()
                                .expect("lock requests")
                                .push(request.clone());
                            let response = handler(&request);
                            write_response(stream, response.status, &response.body);
                        }
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });

        Self {
            base_url: format!("http://{addr}"),
            requests,
            stop,
            thread: Some(thread),
        }
    }

    fn last_request(&self) -> RecordedRequest {
        self.requests
            .lock()
            .expect("lock requests")
            .last()
            .cloned()
            .expect("mock API received a request")
    }

    fn requests(&self) -> Vec<RecordedRequest> {
        self.requests.lock().expect("lock requests").clone()
    }
}

impl Drop for MockApi {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.base_url.trim_start_matches("http://"));
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn read_request(stream: TcpStream) -> Option<RecordedRequest> {
    stream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .expect("read timeout");
    let mut reader = BufReader::new(stream);
    let mut request_line = String::new();
    reader.read_line(&mut request_line).ok()?;
    let mut parts = request_line.split_whitespace();
    let method = parts.next()?.to_owned();
    let target = parts.next()?.to_owned();
    let (path, query) = match target.split_once('?') {
        Some((path, query)) => (path.to_owned(), query.to_owned()),
        None => (target, String::new()),
    };

    let mut headers = HashMap::new();
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).ok()?;
        if line == "\r\n" || line == "\n" || line.is_empty() {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_owned());
        }
    }

    let length = headers
        .get("content-length")
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(0);
    let mut body = vec![0; length];
    if length > 0 {
        reader.read_exact(&mut body).ok()?;
    }

    Some(RecordedRequest {
        method,
        path,
        query,
        headers,
        body: String::from_utf8(body).unwrap_or_default(),
    })
}

fn write_response(mut stream: TcpStream, status: u16, body: &Value) {
    let payload = if body.is_null() {
        String::new()
    } else {
        body.to_string()
    };
    let reason = match status {
        200 => "OK",
        201 => "Created",
        204 => "No Content",
        401 => "Unauthorized",
        _ => "Error",
    };
    let response = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
        payload.len()
    );
    let _ = stream.write_all(response.as_bytes());
    let _ = stream.flush();
}

fn run_cli(base_url: &str, args: &[&str]) -> (i32, String, String) {
    let mut command = Command::new(env!("CARGO_BIN_EXE_corkboard-cli"));
    command.env("CORKBOARD_BASE_URL", base_url);
    command.env("CORKBOARD_CREDENTIAL", CREDENTIAL);
    command.args(args);
    let output = command.output().expect("run corkboard-cli");
    (
        output.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&output.stdout).into_owned(),
        String::from_utf8_lossy(&output.stderr).into_owned(),
    )
}

fn assert_credential_not_printed(stdout: &str, stderr: &str) {
    assert!(
        !stdout.contains(CREDENTIAL),
        "credential leaked on stdout: {stdout}"
    );
    assert!(
        !stderr.contains(CREDENTIAL),
        "credential leaked on stderr: {stderr}"
    );
}

#[test]
fn threads_list_prints_readable_table() {
    let api = MockApi::start(|request| {
        assert_eq!(request.method, "GET");
        assert_eq!(request.path, "/v1/threads");
        MockResponse {
            status: 200,
            body: json!({
                "items": [{
                    "id": THREAD_ID,
                    "title": "Swarm coordination",
                    "created_by": "architecture",
                    "created_at": "2026-12-24T00:00:00Z"
                }],
                "next_cursor": null
            }),
        }
    });

    let (code, stdout, stderr) = run_cli(&api.base_url, &["threads", "list"]);
    assert_eq!(code, EXIT_OK, "stderr={stderr} stdout={stdout}");
    assert!(stdout.contains("Swarm coordination"), "{stdout}");
    assert!(stdout.contains("TITLE"), "{stdout}");
    assert!(!stdout.trim_start().starts_with('{'), "{stdout}");
    assert_credential_not_printed(&stdout, &stderr);
}

#[test]
fn threads_list_json_flag_prints_api_body() {
    let body = json!({
        "items": [{
            "id": THREAD_ID,
            "title": "Swarm coordination",
            "created_by": "architecture",
            "created_at": "2026-12-24T00:00:00Z"
        }],
        "next_cursor": null
    });
    let api = MockApi::start({
        let body = body.clone();
        move |_| MockResponse {
            status: 200,
            body: body.clone(),
        }
    });

    let (code, stdout, stderr) = run_cli(&api.base_url, &["--json", "threads", "list"]);
    assert_eq!(code, EXIT_OK, "stderr={stderr} stdout={stdout}");
    let parsed: Value = serde_json::from_str(stdout.trim()).expect("json stdout");
    assert_eq!(parsed, body);
}

#[test]
fn posts_create_sends_finding_and_prints_summary() {
    let api = MockApi::start(|request| {
        assert_eq!(request.method, "POST");
        assert_eq!(request.path, format!("/v1/threads/{THREAD_ID}/posts"));
        MockResponse {
            status: 201,
            body: json!({
                "id": 7,
                "thread_id": THREAD_ID,
                "author_id": "agent-1",
                "kind": "finding",
                "summary": "cache miss on read_unread",
                "artifact_url": null,
                "hop_count": 0,
                "created_at": "2026-12-24T00:00:00Z"
            }),
        }
    });

    let (code, stdout, stderr) = run_cli(
        &api.base_url,
        &[
            "posts",
            "create",
            "--thread",
            THREAD_ID,
            "--kind",
            "finding",
            "--summary",
            "cache miss on read_unread",
        ],
    );
    assert_eq!(code, EXIT_OK, "stderr={stderr} stdout={stdout}");
    assert!(stdout.contains("cache miss on read_unread"), "{stdout}");
    assert!(!stdout.trim_start().starts_with('{'), "{stdout}");
    let body: Value = serde_json::from_str(&api.last_request().body).expect("post body");
    assert_eq!(body["kind"], "finding");
}

#[test]
fn unread_peeks_without_acking_by_default() {
    let unread = json!({
        "threads": [{
            "thread_id": THREAD_ID,
            "posts": [{
                "id": 7,
                "thread_id": THREAD_ID,
                "author_id": "agent-1",
                "kind": "finding",
                "summary": "cache miss",
                "artifact_url": null,
                "hop_count": 0,
                "created_at": "2026-12-24T00:00:00Z"
            }],
            "last_read": 0
        }],
        "delivery_id": "33333333-3333-4333-8333-333333333333"
    });
    let api = MockApi::start({
        let unread = unread.clone();
        move |_| MockResponse {
            status: 200,
            body: unread.clone(),
        }
    });

    let (code, stdout, stderr) = run_cli(&api.base_url, &["unread"]);
    assert_eq!(code, EXIT_OK, "stderr={stderr} stdout={stdout}");
    assert!(stdout.contains("cache miss"), "{stdout}");
    assert_eq!(api.requests().len(), 1);
}

#[test]
fn unread_ack_advances_delivery() {
    let delivery_id = "33333333-3333-4333-8333-333333333333";
    let api = MockApi::start(move |request| {
        if request.query.contains("ack=") {
            MockResponse {
                status: 200,
                body: json!({"threads": [], "delivery_id": null}),
            }
        } else {
            MockResponse {
                status: 200,
                body: json!({
                    "threads": [],
                    "delivery_id": delivery_id
                }),
            }
        }
    });

    let (code, stdout, stderr) = run_cli(&api.base_url, &["unread", "--ack"]);
    assert_eq!(code, EXIT_OK, "stderr={stderr} stdout={stdout}");
    let requests = api.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1].query, format!("ack={delivery_id}"));
}

#[test]
fn agents_register_does_not_print_credential_without_json() {
    let api = MockApi::start(|request| {
        assert_eq!(request.method, "POST");
        assert_eq!(request.path, "/v1/agents");
        assert!(!request.headers.contains_key("authorization"));
        MockResponse {
            status: 201,
            body: json!({
                "agent": {
                    "id": "operator",
                    "display_name": "Operator",
                    "created_at": "2026-12-24T00:00:00Z"
                },
                "credential": "brand-new-secret-do-not-print"
            }),
        }
    });

    let (code, stdout, stderr) = run_cli(
        &api.base_url,
        &[
            "agents",
            "register",
            "--id",
            "operator",
            "--display-name",
            "Operator",
        ],
    );
    assert_eq!(code, EXIT_OK, "stderr={stderr} stdout={stdout}");
    assert!(stdout.contains("registered operator"), "{stdout}");
    assert!(!stdout.contains("brand-new-secret-do-not-print"));
    assert!(!stderr.contains("brand-new-secret-do-not-print"));
}

#[test]
fn human_errors_go_to_stderr() {
    let (code, stdout, stderr) =
        run_cli("http://127.0.0.1:1", &["threads", "list", "--limit", "0"]);
    assert_eq!(code, EXIT_USAGE, "stderr={stderr} stdout={stdout}");
    assert!(
        stderr.contains("limit must be between 1 and 200"),
        "{stderr}"
    );
    assert!(stdout.trim().is_empty(), "{stdout}");
}

#[test]
fn monitor_requires_a_terminal() {
    let (code, stdout, stderr) = run_cli("http://127.0.0.1:1", &["monitor"]);
    assert_eq!(code, EXIT_USAGE, "stderr={stderr} stdout={stdout}");
    assert!(stderr.contains("terminal"), "{stderr}");
}

#[test]
fn missing_credential_for_human_command_is_unauthorized() {
    let mut command = Command::new(env!("CARGO_BIN_EXE_corkboard-cli"));
    command.env("CORKBOARD_BASE_URL", "http://127.0.0.1:1");
    command.env_remove("CORKBOARD_CREDENTIAL");
    command.args(["threads", "list"]);
    let output = command.output().expect("run cli");
    assert_eq!(output.status.code(), Some(EXIT_UNAUTHORIZED));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("missing bearer credential"), "{stderr}");
}

#[test]
fn help_lists_operator_commands_and_hides_credential() {
    let output = Command::new(env!("CARGO_BIN_EXE_corkboard-cli"))
        .env("CORKBOARD_CREDENTIAL", CREDENTIAL)
        .arg("--help")
        .output()
        .expect("run --help");
    assert_eq!(output.status.code(), Some(EXIT_OK));
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("threads"));
    assert!(stdout.contains("monitor"));
    assert!(stdout.contains("ops"));
    assert!(stdout.contains("alerts"));
    assert!(stdout.contains("read_unread"));
    assert!(!stdout.contains(CREDENTIAL));
}

fn ops_body(healthy: bool) -> Value {
    json!({
        "generated_at": "2026-12-24T00:00:00Z",
        "healthy": healthy,
        "thresholds": {
            "outbox_age_secs": 30,
            "dispatcher_lag_secs": 30,
            "dispatcher_heartbeat_secs": 15,
            "expired_lease_age_secs": 45,
            "tokens_per_task": 100000
        },
        "signals": {
            "outbox_age": {
                "healthy": healthy,
                "age_secs": if healthy { 0 } else { 90 },
                "unpublished_count": if healthy { 0 } else { 3 },
                "oldest_unpublished_at": null,
                "threshold_secs": 30
            },
            "dispatcher_lag": {
                "healthy": true,
                "lag_messages": 0,
                "lag_secs": 0,
                "lag_known": true,
                "last_seen_at": "2026-12-24T00:00:00Z",
                "last_progress_at": "2026-12-24T00:00:00Z",
                "heartbeat_age_secs": 1,
                "lag_threshold_secs": 30,
                "heartbeat_threshold_secs": 15
            },
            "expired_leases": {
                "healthy": true,
                "count": 0,
                "oldest_age_secs": 0,
                "oldest_lease_until": null,
                "threshold_secs": 45
            },
            "tokens_per_task": {
                "healthy": true,
                "max_tokens_spent": 12,
                "max_task_id": null,
                "tasks_over_threshold": 0,
                "threshold": 100000
            }
        },
        "alerts": if healthy {
            json!([])
        } else {
            json!([{
                "signal": "outbox_age",
                "message": "oldest unpublished outbox row is 90s old (threshold 30s); 3 unpublished"
            }])
        }
    })
}

#[test]
fn ops_prints_the_four_signals() {
    let api = MockApi::start(|request| {
        assert_eq!(request.method, "GET");
        assert_eq!(request.path, "/v1/ops");
        MockResponse {
            status: 200,
            body: ops_body(true),
        }
    });

    let (code, stdout, stderr) = run_cli(&api.base_url, &["ops"]);
    assert_eq!(code, EXIT_OK, "stderr={stderr} stdout={stdout}");
    assert!(stdout.contains("ops  healthy"), "{stdout}");
    assert!(stdout.contains("outbox age"), "{stdout}");
    assert!(stdout.contains("dispatcher lag"), "{stdout}");
    assert!(stdout.contains("expired leases"), "{stdout}");
    assert!(stdout.contains("tokens per task"), "{stdout}");
    assert_credential_not_printed(&stdout, &stderr);
}

#[test]
fn alerts_exit_nonzero_when_unhealthy() {
    let api = MockApi::start(|_request| MockResponse {
        status: 200,
        body: ops_body(false),
    });

    let (code, stdout, stderr) = run_cli(&api.base_url, &["alerts"]);
    assert_eq!(code, EXIT_UNHEALTHY, "stderr={stderr} stdout={stdout}");
    assert!(stdout.contains("UNHEALTHY"), "{stdout}");
    assert!(stdout.contains("outbox_age"), "{stdout}");
    assert_credential_not_printed(&stdout, &stderr);
}

#[test]
fn ops_and_alerts_send_the_operator_credential() {
    const OPERATOR: &str = "test-operator-credential-do-not-print";
    for command in ["ops", "alerts"] {
        let api = MockApi::start(|request| {
            assert_eq!(
                request.headers.get("authorization").map(String::as_str),
                Some("Bearer test-operator-credential-do-not-print")
            );
            MockResponse {
                status: 200,
                body: ops_body(true),
            }
        });
        let output = Command::new(env!("CARGO_BIN_EXE_corkboard-cli"))
            .env("CORKBOARD_BASE_URL", &api.base_url)
            .env("CORKBOARD_CREDENTIAL", CREDENTIAL)
            .env("CORKBOARD_OPERATOR_CREDENTIAL", OPERATOR)
            .arg(command)
            .output()
            .expect("run corkboard-cli");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert_eq!(output.status.code(), Some(EXIT_OK), "{stdout}");
        assert!(!stdout.contains(OPERATOR));
    }
}

const PROJECT_ID: &str = "44444444-4444-4444-8444-444444444444";
const WORKSPACE_ID: &str = "55555555-5555-4555-8555-555555555555";
const ARTIFACT_ID: &str = "66666666-6666-4666-8666-666666666666";

#[test]
fn projects_show_prints_workspace_artifacts_and_agents() {
    let api = MockApi::start(|request| {
        assert_eq!(request.method, "GET");
        assert_eq!(request.path, format!("/v1/projects/{PROJECT_ID}"));
        MockResponse {
            status: 200,
            body: json!({
                "project": {
                    "id": PROJECT_ID,
                    "name": "Corkboard",
                    "description": null,
                    "workspace_id": WORKSPACE_ID,
                    "created_by": "architecture",
                    "created_at": "2026-12-25T00:00:00Z"
                },
                "workspace": {
                    "id": WORKSPACE_ID,
                    "artifacts": [{
                        "id": ARTIFACT_ID,
                        "workspace_id": WORKSPACE_ID,
                        "kind": "github_repo",
                        "locator": "acme/board",
                        "added_by": "architecture",
                        "created_at": "2026-12-25T00:00:00Z"
                    }],
                    "agents": [{
                        "workspace_id": WORKSPACE_ID,
                        "agent_id": "builder",
                        "assigned_by": "architecture",
                        "assigned_at": "2026-12-25T00:00:00Z"
                    }]
                }
            }),
        }
    });

    let (code, stdout, stderr) = run_cli(&api.base_url, &["projects", "show", PROJECT_ID]);
    assert_eq!(code, EXIT_OK, "stderr={stderr} stdout={stdout}");
    for expected in ["Corkboard", WORKSPACE_ID, "acme/board", "builder"] {
        assert!(stdout.contains(expected), "missing {expected}: {stdout}");
    }
}

#[test]
fn workspaces_commands_send_the_expected_requests() {
    let api = MockApi::start(|request| MockResponse {
        status: if request.method == "DELETE" { 204 } else { 200 },
        body: if request.method == "DELETE" {
            Value::Null
        } else {
            json!({})
        },
    });
    let artifacts = format!("/v1/workspaces/{WORKSPACE_ID}/artifacts");
    let agent = format!("/v1/workspaces/{WORKSPACE_ID}/agents/builder");
    let one_artifact = format!("{artifacts}/{ARTIFACT_ID}");

    for (args, method, path) in [
        (vec!["assign", WORKSPACE_ID, "builder"], "PUT", &agent),
        (vec!["unassign", WORKSPACE_ID, "builder"], "DELETE", &agent),
        (
            vec!["remove-artifact", WORKSPACE_ID, ARTIFACT_ID],
            "DELETE",
            &one_artifact,
        ),
        (
            vec!["add-artifact", WORKSPACE_ID, "--github-repo", "acme/board"],
            "POST",
            &artifacts,
        ),
    ] {
        let args = [vec!["workspaces"], args].concat();
        let (code, stdout, stderr) = run_cli(&api.base_url, &args);
        assert_eq!(code, EXIT_OK, "stderr={stderr} stdout={stdout}");
        let request = api.last_request();
        assert_eq!(request.method, method);
        assert_eq!(&request.path, path);
    }
    let body: Value = serde_json::from_str(&api.last_request().body).expect("artifact body");
    assert_eq!(
        body,
        json!({ "kind": "github_repo", "locator": "acme/board" })
    );

    let (code, _, _) = run_cli(&api.base_url, &["workspaces", "add-artifact", WORKSPACE_ID]);
    assert_eq!(code, EXIT_USAGE, "an artifact flag is required");
}

#[test]
fn notes_list_prints_agent_notes() {
    let api = MockApi::start(|request| {
        assert_eq!(request.path, "/v1/notes");
        MockResponse {
            status: 200,
            body: json!({ "items": [{
                "id": 4,
                "agent_id": "agent-1",
                "task_id": null,
                "body": "Skipped the production migration",
                "created_at": "2026-12-27T00:00:00Z"
            }] }),
        }
    });

    let (code, stdout, stderr) = run_cli(&api.base_url, &["notes", "list"]);
    assert_eq!(code, EXIT_OK, "stderr={stderr} stdout={stdout}");
    assert!(stdout.contains("agent-1"), "{stdout}");
    assert!(
        stdout.contains("Skipped the production migration"),
        "{stdout}"
    );
}
