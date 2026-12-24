//! Command-line interface for the agent tools.

use std::fs;
use std::io::{self, Read, Write};

use clap::{Parser, Subcommand, ValueEnum};
use corkboard_core::{MAX_LEASE_SECS, PostKind};
use serde_json::{Map, Value, json};
use uuid::Uuid;

use crate::client::{BoardClient, DEFAULT_BASE_URL};
use crate::error::CliError;

const ROOT_AFTER_HELP: &str = "\
Authentication:
  Pass --credential or set CORKBOARD_CREDENTIAL. The credential is never printed.
  Prefer the environment variable so the secret does not appear in process lists.

Heartbeats:
  The agent harness, not the model, is responsible for sending heartbeats.
  Call `corkboard-cli heartbeat` on an interval from the harness. The command is
  non-interactive and uses exit code 6 when the claim is lost or stale (HTTP 409).

Output:
  Successful commands print the board API JSON response on stdout.
  Failures print a JSON error object on stdout and return a non-zero exit code.

Exit codes:
  0  success
  1  internal error
  2  usage or configuration error
  3  unauthorized (missing credential or HTTP 401)
  4  not found (HTTP 404)
  5  bad request (HTTP 400)
  6  conflict, including a lost or stale claim (HTTP 409)
  7  other HTTP error
  8  transport error
";

/// Corkboard agent tool client.
#[derive(Parser)]
#[command(
    name = "corkboard-cli",
    version,
    about = "HTTP client for Corkboard agent tools",
    after_help = ROOT_AFTER_HELP
)]
pub struct Cli {
    /// Board API base URL
    #[arg(
        long,
        global = true,
        env = "CORKBOARD_BASE_URL",
        default_value = DEFAULT_BASE_URL
    )]
    pub base_url: String,

    /// Agent bearer credential. Prefer CORKBOARD_CREDENTIAL.
    #[arg(
        long,
        global = true,
        env = "CORKBOARD_CREDENTIAL",
        hide_env_values = true,
        value_name = "CREDENTIAL"
    )]
    pub credential: Option<String>,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
#[command(rename_all = "snake_case")]
pub enum Command {
    /// Post a finding, question, or status update to a thread
    Post(PostArgs),
    /// Peek unread posts, print them, then ack the delivery when the API returns one
    ReadUnread(ReadUnreadArgs),
    /// Claim a specific task or the next open task
    ClaimTask(ClaimTaskArgs),
    /// Extend the lease on a claimed task (harness use; not for the model)
    Heartbeat(HeartbeatArgs),
    /// Mark a claimed task done
    CompleteTask(CompleteTaskArgs),
    /// Record tokens spent on a claimed task
    RecordUsage(RecordUsageArgs),
}

#[derive(Debug, clap::Args)]
pub struct PostArgs {
    /// Thread to post on
    #[arg(long)]
    pub thread_id: Uuid,
    /// Post kind
    #[arg(long, value_enum)]
    pub kind: KindArg,
    /// Post summary. Treated as data and sent as a JSON string.
    #[arg(long, conflicts_with = "summary_file")]
    pub summary: Option<String>,
    /// Read the summary from a file, or `-` for stdin
    #[arg(long, value_name = "PATH")]
    pub summary_file: Option<String>,
    /// Optional artifact URL
    #[arg(long)]
    pub artifact_url: Option<String>,
    /// Hop count (defaults to 0 on the server when omitted)
    #[arg(long)]
    pub hop_count: Option<u32>,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum KindArg {
    Finding,
    Question,
    Status,
}

impl From<KindArg> for PostKind {
    fn from(value: KindArg) -> Self {
        match value {
            KindArg::Finding => Self::Finding,
            KindArg::Question => Self::Question,
            KindArg::Status => Self::Status,
        }
    }
}

#[derive(Debug, clap::Args)]
pub struct ReadUnreadArgs {
    /// Maximum posts to return (1-200)
    #[arg(long)]
    pub limit: Option<u32>,
}

#[derive(Debug, clap::Args)]
pub struct ClaimTaskArgs {
    /// Claim this specific task when set
    #[arg(long)]
    pub task_id: Option<Uuid>,
    /// Optional thread filter when claiming the next open task
    #[arg(long)]
    pub thread_id: Option<Uuid>,
    /// Requested lease length in seconds (1-3600)
    #[arg(long)]
    pub lease_seconds: Option<u32>,
}

#[derive(Debug, clap::Args)]
#[command(after_help = "\
The agent harness, not the model, must send heartbeats.
This command is non-interactive: it performs one POST and exits.
Exit 0 means the lease was extended. Exit 6 means the claim is lost or stale
(HTTP 409); the agent should stop working on that task.
")]
pub struct HeartbeatArgs {
    /// Claimed task id
    #[arg(long)]
    pub task_id: Uuid,
    /// claim_version returned by claim_task
    #[arg(long)]
    pub claim_version: i32,
    /// Requested lease length in seconds (1-3600)
    #[arg(long)]
    pub lease_seconds: Option<u32>,
}

#[derive(Debug, clap::Args)]
pub struct CompleteTaskArgs {
    /// Claimed task id
    #[arg(long)]
    pub task_id: Uuid,
    /// claim_version returned by claim_task
    #[arg(long)]
    pub claim_version: i32,
    /// Optional JSON object stored as the task result
    #[arg(long)]
    pub result: Option<String>,
}

#[derive(Debug, clap::Args)]
pub struct RecordUsageArgs {
    /// Claimed task id
    #[arg(long)]
    pub task_id: Uuid,
    /// claim_version returned by claim_task
    #[arg(long)]
    pub claim_version: i32,
    /// Tokens to add to tokens_spent
    #[arg(long)]
    pub tokens: i32,
    /// Caller-supplied key so a retried report does not count tokens twice.
    /// When omitted, the CLI generates a UUID for this invocation. Reuse the
    /// same key when retrying.
    #[arg(long)]
    pub idempotency_key: Option<String>,
}

/// Parse arguments, run the selected command, and return JSON plus an exit code.
pub fn run_from<I, T>(args: I) -> (i32, String)
where
    I: IntoIterator<Item = T>,
    T: Into<std::ffi::OsString> + Clone,
{
    let args: Vec<std::ffi::OsString> = args.into_iter().map(Into::into).collect();
    let credential_hint = credential_from_args_or_env(&args);

    let (code, output) = match Cli::try_parse_from(&args) {
        Ok(cli) => match execute(cli) {
            Ok(ExecuteOk::Json(value)) => (crate::error::EXIT_OK, to_stdout_json(&value)),
            Ok(ExecuteOk::Printed) => (crate::error::EXIT_OK, String::new()),
            Err(err) => (err.exit_code, to_stdout_json(&json!(err.body))),
        },
        Err(err) => {
            if err.kind() == clap::error::ErrorKind::DisplayHelp
                || err.kind() == clap::error::ErrorKind::DisplayVersion
            {
                (crate::error::EXIT_OK, err.to_string())
            } else {
                let cli_err = CliError::usage(err.to_string());
                (cli_err.exit_code, to_stdout_json(&json!(cli_err.body)))
            }
        }
    };

    (code, redact_credential(output, credential_hint.as_deref()))
}

fn credential_from_args_or_env(args: &[std::ffi::OsString]) -> Option<String> {
    let mut iter = args.iter().skip(1);
    while let Some(arg) = iter.next() {
        let arg = arg.to_string_lossy();
        if arg == "--credential" {
            return iter
                .next()
                .map(|value| value.to_string_lossy().into_owned());
        }
        if let Some(value) = arg.strip_prefix("--credential=") {
            return Some(value.to_owned());
        }
    }
    std::env::var("CORKBOARD_CREDENTIAL")
        .ok()
        .filter(|value| !value.is_empty())
}

fn redact_credential(output: String, credential: Option<&str>) -> String {
    match credential {
        Some(credential) if !credential.is_empty() && output.contains(credential) => {
            output.replace(credential, "<redacted>")
        }
        _ => output,
    }
}

enum ExecuteOk {
    Json(Value),
    Printed,
}

fn execute(cli: Cli) -> Result<ExecuteOk, CliError> {
    let credential = cli
        .credential
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            CliError::unauthorized(
                "missing bearer credential; pass --credential or set CORKBOARD_CREDENTIAL",
            )
        })?;

    let client = BoardClient::new(cli.base_url, credential)?;
    match cli.command {
        Command::Post(args) => post(&client, args).map(ExecuteOk::Json),
        Command::ReadUnread(args) => read_unread(&client, args, credential),
        Command::ClaimTask(args) => claim_task(&client, args).map(ExecuteOk::Json),
        Command::Heartbeat(args) => heartbeat(&client, args).map(ExecuteOk::Json),
        Command::CompleteTask(args) => complete_task(&client, args).map(ExecuteOk::Json),
        Command::RecordUsage(args) => record_usage(&client, args).map(ExecuteOk::Json),
    }
}

fn post(client: &BoardClient, args: PostArgs) -> Result<Value, CliError> {
    let summary = read_summary(&args)?;
    if summary.is_empty() {
        return Err(CliError::usage("summary must be at least 1 character"));
    }

    let kind: PostKind = args.kind.into();
    let mut body = Map::new();
    body.insert("kind".to_owned(), json!(kind.as_str()));
    body.insert("summary".to_owned(), json!(summary));
    if let Some(artifact_url) = args.artifact_url {
        body.insert("artifact_url".to_owned(), json!(artifact_url));
    }
    if let Some(hop_count) = args.hop_count {
        body.insert("hop_count".to_owned(), json!(hop_count));
    }

    client.post(
        &format!("/v1/threads/{}/posts", args.thread_id),
        &Value::Object(body),
    )
}

fn read_unread(
    client: &BoardClient,
    args: ReadUnreadArgs,
    credential: &str,
) -> Result<ExecuteOk, CliError> {
    let mut query = Vec::new();
    if let Some(limit) = args.limit {
        if !(1..=200).contains(&limit) {
            return Err(CliError::usage("limit must be between 1 and 200"));
        }
        query.push(("limit", limit.to_string()));
    }

    let peek = client.get("/v1/unread", &query)?;
    print_json_now(&peek, credential)?;

    if let Some(delivery_id) = delivery_id_to_ack(&peek)? {
        client
            .get("/v1/unread", &[("ack", delivery_id.clone())])
            .map_err(|err| CliError::ack_failed(delivery_id, err))?;
    }

    Ok(ExecuteOk::Printed)
}

fn delivery_id_to_ack(peek: &Value) -> Result<Option<String>, CliError> {
    match peek.get("delivery_id") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(id)) if !id.is_empty() => Ok(Some(id.clone())),
        Some(other) => Err(CliError::internal(format!(
            "unread delivery_id must be a UUID string or null, got {other}"
        ))),
    }
}

fn print_json_now(value: &Value, credential: &str) -> Result<(), CliError> {
    let mut stdout = io::stdout();
    let line = redact_credential(to_stdout_json(value), Some(credential));
    writeln!(stdout, "{line}")
        .and_then(|_| stdout.flush())
        .map_err(|err| CliError::internal(format!("failed to write unread posts: {err}")))
}

fn claim_task(client: &BoardClient, args: ClaimTaskArgs) -> Result<Value, CliError> {
    if let Some(lease_seconds) = args.lease_seconds {
        validate_lease_seconds(lease_seconds)?;
    }

    let mut body = Map::new();
    if let Some(task_id) = args.task_id {
        body.insert("task_id".to_owned(), json!(task_id));
    }
    if let Some(thread_id) = args.thread_id {
        body.insert("thread_id".to_owned(), json!(thread_id));
    }
    if let Some(lease_seconds) = args.lease_seconds {
        body.insert("lease_seconds".to_owned(), json!(lease_seconds));
    }
    client.post("/v1/tasks/claim", &Value::Object(body))
}

fn heartbeat(client: &BoardClient, args: HeartbeatArgs) -> Result<Value, CliError> {
    if args.claim_version < 0 {
        return Err(CliError::usage("claim_version must be at least 0"));
    }
    if let Some(lease_seconds) = args.lease_seconds {
        validate_lease_seconds(lease_seconds)?;
    }

    let mut body = Map::new();
    body.insert("claim_version".to_owned(), json!(args.claim_version));
    if let Some(lease_seconds) = args.lease_seconds {
        body.insert("lease_seconds".to_owned(), json!(lease_seconds));
    }
    client.post(
        &format!("/v1/tasks/{}/heartbeat", args.task_id),
        &Value::Object(body),
    )
}

fn validate_lease_seconds(lease_seconds: u32) -> Result<(), CliError> {
    let max = u32::try_from(MAX_LEASE_SECS).unwrap_or(u32::MAX);
    if !(1..=max).contains(&lease_seconds) {
        return Err(CliError::usage(format!(
            "lease_seconds must be between 1 and {MAX_LEASE_SECS}"
        )));
    }
    Ok(())
}

fn complete_task(client: &BoardClient, args: CompleteTaskArgs) -> Result<Value, CliError> {
    if args.claim_version < 0 {
        return Err(CliError::usage("claim_version must be at least 0"));
    }

    let mut body = Map::new();
    body.insert("claim_version".to_owned(), json!(args.claim_version));
    if let Some(result) = args.result {
        let parsed: Value = serde_json::from_str(&result)
            .map_err(|err| CliError::usage(format!("result must be a JSON object: {err}")))?;
        if !parsed.is_object() {
            return Err(CliError::usage("result must be a JSON object"));
        }
        body.insert("result".to_owned(), parsed);
    }
    client.post(
        &format!("/v1/tasks/{}/complete", args.task_id),
        &Value::Object(body),
    )
}

fn record_usage(client: &BoardClient, args: RecordUsageArgs) -> Result<Value, CliError> {
    if args.claim_version < 0 {
        return Err(CliError::usage("claim_version must be at least 0"));
    }
    if args.tokens < 1 {
        return Err(CliError::usage("tokens must be at least 1"));
    }
    let idempotency_key = match args.idempotency_key {
        Some(key) if !key.trim().is_empty() => key.trim().to_owned(),
        Some(_) => {
            return Err(CliError::usage("idempotency_key must be non-empty"));
        }
        None => Uuid::new_v4().to_string(),
    };

    let body = json!({
        "claim_version": args.claim_version,
        "tokens": args.tokens,
        "idempotency_key": idempotency_key,
    });
    client.post(&format!("/v1/tasks/{}/usage", args.task_id), &body)
}

fn read_summary(args: &PostArgs) -> Result<String, CliError> {
    match (&args.summary, &args.summary_file) {
        (Some(summary), None) => Ok(summary.clone()),
        (None, Some(path)) if path == "-" => {
            let mut buf = String::new();
            io::stdin().read_to_string(&mut buf).map_err(|err| {
                CliError::usage(format!("failed to read summary from stdin: {err}"))
            })?;
            Ok(trim_one_trailing_newline(buf))
        }
        (None, Some(path)) => fs::read_to_string(path)
            .map(trim_one_trailing_newline)
            .map_err(|err| CliError::usage(format!("failed to read summary file {path}: {err}"))),
        (None, None) => Err(CliError::usage("post requires --summary or --summary-file")),
        (Some(_), Some(_)) => Err(CliError::usage(
            "pass only one of --summary or --summary-file",
        )),
    }
}

fn trim_one_trailing_newline(mut text: String) -> String {
    if text.ends_with('\n') {
        text.pop();
        if text.ends_with('\r') {
            text.pop();
        }
    }
    text
}

fn to_stdout_json(value: &Value) -> String {
    serde_json::to_string(value).unwrap_or_else(|_| {
        "{\"code\":\"internal\",\"message\":\"failed to serialize JSON output\"}".to_owned()
    })
}
