//! Turn what an agent process prints into `agent_output` rows.
//!
//! Claude Code's `--output-format stream-json` lines are split into thoughts,
//! messages, tool calls, and tool results. Anything else is stored as plain
//! text, one entry per line, so every harness shows something.

use std::io::Write;

use corkboard_core::OutputKind;
use serde_json::Value;
use sqlx::PgPool;
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};

use crate::config::AgentCommand;

/// Entries kept per agent. Older ones are deleted when a run ends.
const KEEP_ENTRIES: i64 = 5_000;
/// Longest stored body, in characters.
const MAX_BODY_CHARS: usize = 16_000;
/// Tool results are often whole files, so they are cut shorter.
const MAX_TOOL_RESULT_CHARS: usize = 2_000;

type Entry = (OutputKind, String);

/// Which stream of the agent process a line came from.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Stream {
    Stdout,
    Stderr,
}

/// Writes one agent's transcript. Without a pool, entries are dropped.
#[derive(Clone)]
pub struct Transcript {
    pool: Option<PgPool>,
    agent_id: String,
    secrets: Vec<String>,
}

impl Transcript {
    pub fn new(pool: Option<PgPool>, agent_id: &str, target: &AgentCommand) -> Self {
        Self {
            pool,
            agent_id: agent_id.to_owned(),
            secrets: secret_values(target),
        }
    }

    /// Record a run lifecycle note.
    pub async fn status(&self, text: impl Into<String>) {
        self.append(vec![(OutputKind::Status, text.into())]).await;
    }

    /// Record `reader` until it closes, echoing it to this process's stream.
    pub async fn capture(self, reader: impl AsyncRead + Unpin, stream: Stream) {
        let mut reader = BufReader::new(reader);
        let mut line = Vec::new();
        loop {
            line.clear();
            match reader.read_until(b'\n', &mut line).await {
                Ok(0) => return,
                Ok(_) => {}
                Err(error) => {
                    eprintln!(
                        "corkboard-dispatcher: read output of {}: {error}",
                        self.agent_id
                    );
                    return;
                }
            }
            // The echo is a convenience; a closed dispatcher stream is not an error.
            let text = String::from_utf8_lossy(&line);
            match stream {
                Stream::Stdout => {
                    std::io::stdout().write_all(&line).ok();
                    self.append(parse_stdout(&text)).await;
                }
                Stream::Stderr => {
                    std::io::stderr().write_all(&line).ok();
                    self.append(plain(OutputKind::Stderr, &text)).await;
                }
            }
        }
    }

    /// Delete this agent's oldest entries beyond the retention limit.
    pub async fn prune(&self) {
        let Some(pool) = &self.pool else { return };
        let result = sqlx::query(
            "DELETE FROM agent_output
             WHERE agent_id = $1 AND id <= (
                 SELECT id FROM agent_output
                 WHERE agent_id = $1
                 ORDER BY id DESC
                 OFFSET $2 LIMIT 1
             )",
        )
        .bind(&self.agent_id)
        .bind(KEEP_ENTRIES)
        .execute(pool)
        .await;
        if let Err(error) = result {
            eprintln!(
                "corkboard-dispatcher: prune output of {}: {error}",
                self.agent_id
            );
        }
    }

    /// Store entries. A failure is logged and the run continues.
    async fn append(&self, entries: Vec<Entry>) {
        let Some(pool) = &self.pool else { return };
        if entries.is_empty() {
            return;
        }
        let entries: Vec<Entry> = entries
            .into_iter()
            .map(|(kind, body)| (kind, clean(kind, &body, &self.secrets)))
            .collect();
        if let Err(error) = store(pool, &self.agent_id, &entries).await {
            eprintln!(
                "corkboard-dispatcher: store output of {}: {error}",
                self.agent_id
            );
        }
    }
}

async fn store(pool: &PgPool, agent_id: &str, entries: &[Entry]) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    for (kind, body) in entries {
        corkboard_db::append_agent_output(&mut tx, agent_id, kind.as_str(), body).await?;
    }
    tx.commit().await
}

fn plain(kind: OutputKind, line: &str) -> Vec<Entry> {
    let line = line.trim_end();
    if line.is_empty() {
        Vec::new()
    } else {
        vec![(kind, line.to_owned())]
    }
}

fn parse_stdout(line: &str) -> Vec<Entry> {
    match serde_json::from_str::<Value>(line) {
        // Claude Code puts both fields on every stream-json event.
        Ok(event) if event["type"].is_string() && event["session_id"].is_string() => {
            parse_claude_event(&event)
        }
        _ => plain(OutputKind::Text, line),
    }
}

fn parse_claude_event(event: &Value) -> Vec<Entry> {
    match event["type"].as_str() {
        Some("assistant" | "user") => event["message"]["content"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(parse_block)
            .filter(|(_, body)| !body.trim().is_empty())
            .collect(),
        // A successful result repeats the last message.
        Some("result") if event["is_error"] == true => {
            let detail = event["result"]
                .as_str()
                .or_else(|| event["subtype"].as_str())
                .unwrap_or("unknown error");
            vec![(OutputKind::Status, format!("agent error: {detail}"))]
        }
        _ => Vec::new(),
    }
}

fn parse_block(block: &Value) -> Option<Entry> {
    match block["type"].as_str()? {
        "thinking" => Some((
            OutputKind::Thinking,
            block["thinking"].as_str()?.trim().to_owned(),
        )),
        "text" => Some((OutputKind::Text, block["text"].as_str()?.trim().to_owned())),
        "tool_use" => {
            let input = &block["input"];
            let argument = ["command", "file_path", "pattern"]
                .iter()
                .find_map(|key| input[key].as_str())
                .map_or_else(|| input.to_string(), ToOwned::to_owned);
            Some((
                OutputKind::Tool,
                format!("{} {argument}", block["name"].as_str()?),
            ))
        }
        "tool_result" => {
            let text = match &block["content"] {
                Value::String(text) => text.clone(),
                Value::Array(parts) => parts
                    .iter()
                    .filter_map(|part| part["text"].as_str())
                    .collect::<Vec<_>>()
                    .join("\n"),
                _ => return None,
            };
            let prefix = if block["is_error"] == true {
                "error: "
            } else {
                ""
            };
            Some((OutputKind::ToolResult, format!("{prefix}{}", text.trim())))
        }
        _ => None,
    }
}

/// Values of configured variables that look like credentials.
fn secret_values(target: &AgentCommand) -> Vec<String> {
    const MARKERS: [&str; 5] = ["CREDENTIAL", "KEY", "PASSWORD", "SECRET", "TOKEN"];
    target
        .env
        .iter()
        .filter(|(name, value)| {
            let name = name.to_ascii_uppercase();
            !value.is_empty() && MARKERS.iter().any(|marker| name.contains(marker))
        })
        .map(|(_, value)| value.clone())
        .collect()
}

/// Redact secrets, drop terminal escapes and control characters, and truncate.
fn clean(kind: OutputKind, body: &str, secrets: &[String]) -> String {
    let mut body = strip_controls(body);
    for secret in secrets {
        body = body.replace(secret, "<redacted>");
    }
    let limit = if kind == OutputKind::ToolResult {
        MAX_TOOL_RESULT_CHARS
    } else {
        MAX_BODY_CHARS
    };
    if let Some((end, _)) = body.char_indices().nth(limit) {
        body.truncate(end);
        body.push_str("… [truncated]");
    }
    body
}

fn strip_controls(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\u{1b}' {
            // CSI sequences such as colors end at the first byte in @..~.
            if chars.next_if_eq(&'[').is_some() {
                chars.by_ref().find(|ch| ('@'..='~').contains(ch));
            }
        } else if ch == '\n' || ch == '\t' || !ch.is_control() {
            out.push(ch);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn event(kind: &str, content: Value) -> String {
        json!({"type": kind, "session_id": "s", "message": {"content": content}}).to_string()
    }

    #[test]
    fn claude_events_become_thoughts_messages_and_tool_calls() {
        let line = event(
            "assistant",
            json!([
                {"type": "thinking", "thinking": "check the tests first", "signature": "x"},
                {"type": "thinking", "thinking": "", "signature": "x"},
                {"type": "text", "text": "Running the tests."},
                {"type": "tool_use", "name": "Bash", "input": {"command": "cargo test"}},
                {"type": "tool_use", "name": "Other", "input": {"a": 1}},
            ]),
        );
        assert_eq!(
            parse_stdout(&line),
            [
                (OutputKind::Thinking, "check the tests first".to_owned()),
                (OutputKind::Text, "Running the tests.".to_owned()),
                (OutputKind::Tool, "Bash cargo test".to_owned()),
                (OutputKind::Tool, r#"Other {"a":1}"#.to_owned()),
            ]
        );

        let line = event(
            "user",
            json!([
                {"type": "tool_result", "content": "ok"},
                {"type": "tool_result", "is_error": true, "content": [{"type": "text", "text": "no"}]},
            ]),
        );
        assert_eq!(
            parse_stdout(&line),
            [
                (OutputKind::ToolResult, "ok".to_owned()),
                (OutputKind::ToolResult, "error: no".to_owned()),
            ]
        );
    }

    #[test]
    fn claude_bookkeeping_is_hidden_but_errors_are_not() {
        let system = json!({"type": "system", "subtype": "init", "session_id": "s"});
        assert!(parse_stdout(&system.to_string()).is_empty());
        let done = json!({"type": "result", "session_id": "s", "is_error": false, "result": "x"});
        assert!(parse_stdout(&done.to_string()).is_empty());
        let failed =
            json!({"type": "result", "session_id": "s", "is_error": true, "result": "no login"});
        assert_eq!(
            parse_stdout(&failed.to_string()),
            [(OutputKind::Status, "agent error: no login".to_owned())]
        );
    }

    #[test]
    fn other_output_is_kept_as_text() {
        for line in ["hello", r#"{"type":"mine","n":1}"#, "42"] {
            assert_eq!(
                parse_stdout(&format!("{line}\n")),
                [(OutputKind::Text, line.to_owned())]
            );
        }
        assert!(parse_stdout("  \n").is_empty());
    }

    #[test]
    fn stored_text_has_no_secrets_escapes_or_nul() {
        let secrets = ["hunter2".to_owned()];
        assert_eq!(
            clean(
                OutputKind::Text,
                "\u{1b}[31mred\u{1b}[0m\0 hunt\u{1b}[1mer2\n",
                &secrets
            ),
            "red <redacted>\n"
        );
        let long = clean(OutputKind::ToolResult, &"é".repeat(3_000), &secrets);
        assert!(long.ends_with("… [truncated]"));
        assert!(long.chars().count() < 2_100);
    }
}
