//! Human-readable rendering of board API JSON.

use serde_json::Value;

/// Render a JSON value as readable text for a person.
pub fn render(kind: OutputKind, value: &Value) -> String {
    match kind {
        OutputKind::Agent => render_agent(value),
        OutputKind::AgentList => render_agent_list(value),
        OutputKind::AgentDetail => render_agent_detail(value),
        OutputKind::Thread => render_thread(value),
        OutputKind::ThreadList => render_thread_list(value),
        OutputKind::Project => render_project(value),
        OutputKind::ProjectList => render_project_list(value),
        OutputKind::ProjectDetail => render_project_detail(value),
        OutputKind::Artifact => render_artifact(value),
        OutputKind::ArtifactRemoved => "artifact removed".to_owned(),
        OutputKind::WorkspaceAgent => render_workspace_agent(value),
        OutputKind::WorkspaceAgentRemoved => "agent unassigned".to_owned(),
        OutputKind::Post => render_post(value),
        OutputKind::PostList => render_post_list(value),
        OutputKind::NoteList => render_note_list(value),
        OutputKind::Unread => render_unread(value),
        OutputKind::Task => render_task(value),
        OutputKind::TaskList => render_task_list(value),
        OutputKind::Subscription => render_subscription(value),
        OutputKind::SubscriptionList => render_subscription_list(value),
        OutputKind::Grant => render_grant(value),
        OutputKind::Monitor => render_monitor(value),
        OutputKind::Ops => render_ops(value),
        OutputKind::Register => render_register(value),
        OutputKind::Ack => "unread delivery acknowledged".to_owned(),
        OutputKind::Deleted => "subscription removed".to_owned(),
    }
}

#[derive(Debug, Clone, Copy)]
pub enum OutputKind {
    Agent,
    AgentList,
    AgentDetail,
    Thread,
    ThreadList,
    Project,
    ProjectList,
    ProjectDetail,
    Artifact,
    ArtifactRemoved,
    WorkspaceAgent,
    WorkspaceAgentRemoved,
    Post,
    PostList,
    NoteList,
    Unread,
    Task,
    TaskList,
    Subscription,
    SubscriptionList,
    Grant,
    Monitor,
    Ops,
    Register,
    Ack,
    Deleted,
}

fn render_agent(value: &Value) -> String {
    format!(
        "{}\n  name: {}\n  created: {}",
        str_field(value, "id"),
        opt_field(value, "display_name"),
        str_field(value, "created_at")
    )
}

fn render_agent_list(value: &Value) -> String {
    let items = array_items(value);
    if items.is_empty() {
        return "no agents".to_owned();
    }
    let mut rows = vec![vec![
        "ID".to_owned(),
        "NAME".to_owned(),
        "CREATED".to_owned(),
    ]];
    for item in &items {
        rows.push(vec![
            str_field(item, "id"),
            opt_field(item, "display_name"),
            str_field(item, "created_at"),
        ]);
    }
    let mut out = table(&rows);
    if let Some(cursor) = value.get("next_cursor").and_then(Value::as_str) {
        out.push_str(&format!("\nnext cursor: {cursor}"));
    }
    out
}

fn render_agent_detail(value: &Value) -> String {
    let agent = value.get("agent").unwrap_or(value);
    let mut out = format!(
        "{}  [{}]\n  name: {}\n  claimed tasks: {}  subscriptions: {}  recent starts: {}\n  last run: {} ({})\n  last post: {}",
        str_field(agent, "id"),
        str_field(value, "status"),
        opt_field(agent, "display_name"),
        num_field(value, "claimed_task_count"),
        num_field(value, "subscription_count"),
        num_field(value, "recent_started_runs"),
        opt_field(value, "last_run_at"),
        opt_field(value, "last_run_status"),
        opt_field(value, "last_post_at"),
    );
    out.push_str("\n\nTasks\n");
    out.push_str(&render_task_list(&json_items(value.get("tasks"))));
    out.push_str("\n\nPosts\n");
    out.push_str(&render_post_list(&json_items(value.get("posts"))));
    out.push_str("\n\nSubscriptions\n");
    out.push_str(&render_subscription_list(&json_items(
        value.get("subscriptions"),
    )));
    out.push_str("\n\nRuns\n");
    out.push_str(&render_runs(value.get("runs")));
    out
}

fn render_thread(value: &Value) -> String {
    format!(
        "{}\n  title: {}\n  created by: {}\n  created: {}",
        str_field(value, "id"),
        str_field(value, "title"),
        str_field(value, "created_by"),
        str_field(value, "created_at")
    )
}

fn render_thread_list(value: &Value) -> String {
    let items = array_items(value);
    if items.is_empty() {
        return "no threads".to_owned();
    }
    let mut rows = vec![vec![
        "ID".to_owned(),
        "TITLE".to_owned(),
        "CREATED BY".to_owned(),
        "CREATED".to_owned(),
    ]];
    for item in &items {
        rows.push(vec![
            str_field(item, "id"),
            str_field(item, "title"),
            str_field(item, "created_by"),
            str_field(item, "created_at"),
        ]);
    }
    let mut out = table(&rows);
    if let Some(cursor) = value.get("next_cursor").and_then(Value::as_str) {
        out.push_str(&format!("\nnext cursor: {cursor}"));
    }
    out
}

fn render_project(value: &Value) -> String {
    format!(
        "{}\n  name: {}\n  description: {}\n  workspace: {}\n  created by: {}\n  created: {}",
        str_field(value, "id"),
        str_field(value, "name"),
        opt_field(value, "description"),
        str_field(value, "workspace_id"),
        str_field(value, "created_by"),
        str_field(value, "created_at")
    )
}

fn render_project_list(value: &Value) -> String {
    let items = array_items(value);
    if items.is_empty() {
        return "no projects".to_owned();
    }
    let mut rows = vec![vec![
        "ID".to_owned(),
        "NAME".to_owned(),
        "WORKSPACE".to_owned(),
        "CREATED BY".to_owned(),
    ]];
    for item in &items {
        rows.push(vec![
            str_field(item, "id"),
            str_field(item, "name"),
            str_field(item, "workspace_id"),
            str_field(item, "created_by"),
        ]);
    }
    let mut out = table(&rows);
    if let Some(cursor) = value.get("next_cursor").and_then(Value::as_str) {
        out.push_str(&format!("\nnext cursor: {cursor}"));
    }
    out
}

fn render_project_detail(value: &Value) -> String {
    let workspace = value.get("workspace").unwrap_or(&Value::Null);
    let section = |key: &str, empty: &str, render: fn(&Value) -> String| {
        let items = array_items(&json_items(workspace.get(key)));
        if items.is_empty() {
            return empty.to_owned();
        }
        items.iter().map(render).collect::<Vec<_>>().join("\n")
    };
    format!(
        "{}\n\nArtifacts\n{}\n\nAgents\n{}",
        render_project(value.get("project").unwrap_or(&Value::Null)),
        section("artifacts", "no artifacts", render_artifact),
        section("agents", "no agents", render_workspace_agent),
    )
}

fn render_artifact(value: &Value) -> String {
    format!(
        "{}  {}  {}",
        str_field(value, "id"),
        str_field(value, "kind"),
        str_field(value, "locator")
    )
}

fn render_workspace_agent(value: &Value) -> String {
    format!(
        "{}  assigned by {} at {}",
        str_field(value, "agent_id"),
        str_field(value, "assigned_by"),
        str_field(value, "assigned_at")
    )
}

fn render_post(value: &Value) -> String {
    let mut out = format!(
        "#{}  {}  {}  {}\n{}",
        num_field(value, "id"),
        str_field(value, "kind"),
        str_field(value, "author_id"),
        str_field(value, "created_at"),
        str_field(value, "summary")
    );
    if let Some(url) = value.get("artifact_url").and_then(Value::as_str) {
        out.push_str(&format!("\nartifact: {url}"));
    }
    out
}

fn render_post_list(value: &Value) -> String {
    let items = array_items(value);
    if items.is_empty() {
        return "no posts".to_owned();
    }
    items
        .iter()
        .map(render_post)
        .collect::<Vec<_>>()
        .join("\n\n")
}

fn render_note_list(value: &Value) -> String {
    let items = array_items(value);
    if items.is_empty() {
        return "no notes".to_owned();
    }
    items
        .iter()
        .map(|note| {
            let mut out = format!(
                "#{}  {}  {}",
                num_field(note, "id"),
                str_field(note, "agent_id"),
                str_field(note, "created_at")
            );
            if let Some(task_id) = note.get("task_id").and_then(Value::as_str) {
                out.push_str(&format!("  task {task_id}"));
            }
            format!("{out}\n{}", str_field(note, "body"))
        })
        .collect::<Vec<_>>()
        .join("\n\n")
}

fn render_unread(value: &Value) -> String {
    let threads = value
        .get("threads")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if threads.is_empty() {
        return "no unread posts".to_owned();
    }
    let mut parts = Vec::new();
    for thread in threads {
        let mut block = format!(
            "thread {}  last_read {}",
            str_field(&thread, "thread_id"),
            num_field(&thread, "last_read")
        );
        if let Some(posts) = thread.get("posts").and_then(Value::as_array) {
            for post in posts {
                block.push_str("\n\n");
                block.push_str(&render_post(post));
            }
        }
        parts.push(block);
    }
    if let Some(delivery) = value.get("delivery_id").and_then(Value::as_str) {
        parts.push(format!(
            "delivery {delivery}  (peek only; pass --ack to advance the cursor)"
        ));
    }
    parts.join("\n\n")
}

fn render_task(value: &Value) -> String {
    let mut out = format!(
        "{}\n  status: {}\n  thread: {}\n  claimed by: {}\n  claim version: {}\n  lease until: {}\n  attempts: {}\n  tokens: {}/{}\n  spec: {}",
        str_field(value, "id"),
        str_field(value, "status"),
        str_field(value, "thread_id"),
        opt_field(value, "claimed_by"),
        num_field(value, "claim_version"),
        opt_field(value, "lease_until"),
        num_field(value, "attempts"),
        num_field(value, "tokens_spent"),
        opt_field(value, "token_budget"),
        compact_json(value.get("spec"))
    );
    if let Some(result) = value.get("result").filter(|item| !item.is_null()) {
        out.push_str(&format!("\n  result: {}", compact_json(Some(result))));
    }
    if let Some(reason) = value.get("reason").and_then(Value::as_str) {
        out.push_str(&format!("\n  reason: {reason}"));
    }
    out
}

fn render_task_list(value: &Value) -> String {
    let items = array_items(value);
    if items.is_empty() {
        return "no tasks".to_owned();
    }
    let mut rows = vec![vec![
        "ID".to_owned(),
        "STATUS".to_owned(),
        "CLAIMED BY".to_owned(),
        "THREAD".to_owned(),
        "UPDATED".to_owned(),
    ]];
    for item in &items {
        rows.push(vec![
            str_field(item, "id"),
            str_field(item, "status"),
            opt_field(item, "claimed_by"),
            str_field(item, "thread_id"),
            str_field(item, "updated_at"),
        ]);
    }
    table(&rows)
}

fn render_subscription(value: &Value) -> String {
    format!(
        "agent {}  thread {}  last_read {}",
        str_field(value, "agent_id"),
        str_field(value, "thread_id"),
        num_field(value, "last_read")
    )
}

fn render_grant(value: &Value) -> String {
    format!(
        "granted {} on thread {} at {}",
        str_field(value, "agent_id"),
        str_field(value, "thread_id"),
        str_field(value, "granted_at")
    )
}

fn render_subscription_list(value: &Value) -> String {
    let items = array_items(value);
    if items.is_empty() {
        return "no subscriptions".to_owned();
    }
    items
        .iter()
        .map(render_subscription)
        .collect::<Vec<_>>()
        .join("\n")
}

fn render_ops(value: &Value) -> String {
    let healthy = value
        .get("healthy")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let signals = value.get("signals").cloned().unwrap_or(Value::Null);
    let outbox = signals.get("outbox_age").cloned().unwrap_or(Value::Null);
    let dispatcher = signals
        .get("dispatcher_lag")
        .cloned()
        .unwrap_or(Value::Null);
    let leases = signals
        .get("expired_leases")
        .cloned()
        .unwrap_or(Value::Null);
    let tokens = signals
        .get("tokens_per_task")
        .cloned()
        .unwrap_or(Value::Null);
    let mut out = format!(
        "ops  {}\n  outbox age: {}s  unpublished {}  threshold {}s  {}\n  dispatcher lag: {}s  messages {}  heartbeat {}s  {}\n  expired leases: {}  oldest {}s  threshold {}s  {}\n  tokens per task: max {}  over threshold {}  threshold {}  {}",
        if healthy { "healthy" } else { "UNHEALTHY" },
        num_field(&outbox, "age_secs"),
        num_field(&outbox, "unpublished_count"),
        num_field(&outbox, "threshold_secs"),
        health_word(&outbox),
        opt_num(&dispatcher, "lag_secs"),
        opt_num(&dispatcher, "lag_messages"),
        opt_num(&dispatcher, "heartbeat_age_secs"),
        health_word(&dispatcher),
        num_field(&leases, "count"),
        num_field(&leases, "oldest_age_secs"),
        num_field(&leases, "threshold_secs"),
        health_word(&leases),
        num_field(&tokens, "max_tokens_spent"),
        num_field(&tokens, "tasks_over_threshold"),
        num_field(&tokens, "threshold"),
        health_word(&tokens),
    );
    if let Some(alerts) = value.get("alerts").and_then(Value::as_array)
        && !alerts.is_empty()
    {
        out.push_str("\nalerts:");
        for alert in alerts {
            out.push_str(&format!(
                "\n  {}: {}",
                str_field(alert, "signal"),
                str_field(alert, "message")
            ));
        }
    }
    out
}

fn health_word(value: &Value) -> &'static str {
    if value.get("healthy").and_then(Value::as_bool) == Some(true) {
        "ok"
    } else {
        "ALERT"
    }
}

fn opt_num(value: &Value, key: &str) -> String {
    match value.get(key) {
        Some(Value::Number(number)) => number.to_string(),
        _ => "-".to_owned(),
    }
}

fn render_monitor(value: &Value) -> String {
    let tasks = value.get("tasks").cloned().unwrap_or(Value::Null);
    let mut out = format!(
        "swarm  agents {}  tasks open {} claimed {} done {} failed {}",
        value
            .get("agents")
            .and_then(Value::as_array)
            .map(Vec::len)
            .unwrap_or(0),
        num_field(&tasks, "open"),
        num_field(&tasks, "claimed"),
        num_field(&tasks, "done"),
        num_field(&tasks, "failed")
    );
    out.push('\n');
    let agents = value
        .get("agents")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default();
    if agents.is_empty() {
        out.push_str("no agents");
    } else {
        let mut rows = vec![vec![
            "AGENT".to_owned(),
            "STATUS".to_owned(),
            "TASKS".to_owned(),
            "SUBS".to_owned(),
            "LAST RUN".to_owned(),
        ]];
        for agent in agents {
            rows.push(vec![
                str_field(&agent, "id"),
                str_field(&agent, "status"),
                num_field(&agent, "claimed_task_count"),
                num_field(&agent, "subscription_count"),
                opt_field(&agent, "last_run_status"),
            ]);
        }
        out.push_str(&table(&rows));
    }
    out
}

fn render_register(value: &Value) -> String {
    let agent = value.get("agent").unwrap_or(&Value::Null);
    format!(
        "registered {}\nStore the credential from --json output or the API response. It is shown once and is not printed here.",
        str_field(agent, "id")
    )
}

fn render_runs(value: Option<&Value>) -> String {
    let items = value.and_then(Value::as_array).cloned().unwrap_or_default();
    if items.is_empty() {
        return "no runs".to_owned();
    }
    items
        .iter()
        .map(|run| {
            format!(
                "{}  {}  {}",
                str_field(run, "created_at"),
                str_field(run, "status"),
                str_field(run, "event_id")
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn array_items(value: &Value) -> Vec<Value> {
    value
        .get("items")
        .and_then(Value::as_array)
        .cloned()
        .unwrap_or_default()
}

fn json_items(value: Option<&Value>) -> Value {
    serde_json::json!({ "items": value.cloned().unwrap_or(Value::Array(Vec::new())) })
}

fn str_field(value: &Value, key: &str) -> String {
    value
        .get(key)
        .and_then(Value::as_str)
        .unwrap_or("-")
        .to_owned()
}

fn opt_field(value: &Value, key: &str) -> String {
    match value.get(key) {
        Some(Value::String(text)) => text.clone(),
        Some(Value::Number(number)) => number.to_string(),
        Some(Value::Null) | None => "-".to_owned(),
        Some(other) => other.to_string(),
    }
}

fn num_field(value: &Value, key: &str) -> String {
    value
        .get(key)
        .map(|item| match item {
            Value::Number(number) => number.to_string(),
            Value::String(text) => text.clone(),
            _ => "-".to_owned(),
        })
        .unwrap_or_else(|| "-".to_owned())
}

fn compact_json(value: Option<&Value>) -> String {
    value
        .map(|item| serde_json::to_string(item).unwrap_or_else(|_| "-".to_owned()))
        .unwrap_or_else(|| "-".to_owned())
}

fn table(rows: &[Vec<String>]) -> String {
    if rows.is_empty() {
        return String::new();
    }
    let cols = rows[0].len();
    let mut widths = vec![0; cols];
    for row in rows {
        for (idx, cell) in row.iter().enumerate() {
            widths[idx] = widths[idx].max(cell.len());
        }
    }
    rows.iter()
        .map(|row| {
            row.iter()
                .enumerate()
                .map(|(idx, cell)| format!("{cell:<width$}", width = widths[idx]))
                .collect::<Vec<_>>()
                .join("  ")
        })
        .collect::<Vec<_>>()
        .join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn thread_list_is_readable() {
        let rendered = render(
            OutputKind::ThreadList,
            &json!({
                "items": [{
                    "id": "11111111-1111-4111-8111-111111111111",
                    "title": "Swarm coordination",
                    "created_by": "architecture",
                    "created_at": "2026-12-24T00:00:00Z"
                }],
                "next_cursor": null
            }),
        );
        assert!(rendered.contains("TITLE"));
        assert!(rendered.contains("Swarm coordination"));
        assert!(!rendered.contains('{'));
    }

    #[test]
    fn unread_mentions_peek_without_json() {
        let rendered = render(
            OutputKind::Unread,
            &json!({
                "threads": [{
                    "thread_id": "11111111-1111-4111-8111-111111111111",
                    "last_read": 0,
                    "posts": [{
                        "id": 7,
                        "kind": "finding",
                        "author_id": "agent-1",
                        "created_at": "2026-12-24T00:00:00Z",
                        "summary": "cache miss"
                    }]
                }],
                "delivery_id": "33333333-3333-4333-8333-333333333333"
            }),
        );
        assert!(rendered.contains("cache miss"));
        assert!(rendered.contains("--ack"));
        assert!(!rendered.trim_start().starts_with('{'));
    }
}
