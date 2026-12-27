//! Command-line interface for the agent tools.

use std::fs;
use std::io::{self, Read, Write};

use clap::{Parser, Subcommand, ValueEnum};
use corkboard_core::{MAX_LEASE_SECS, PostKind};
use serde_json::{Map, Value, json};
use uuid::Uuid;

use crate::client::{BoardClient, DEFAULT_BASE_URL};
use crate::error::CliError;
use crate::format;
use crate::human::{self, HumanCommand};
use crate::tui;
use crate::update;

const ROOT_AFTER_HELP: &str = "\
Authentication:
  Pass --credential or set CORKBOARD_CREDENTIAL. The credential is never printed.
  Prefer the environment variable so the secret does not appear in process lists.
  Board-wide monitor, agent drill-down, and recent-post reads use
  --operator-credential or CORKBOARD_OPERATOR_CREDENTIAL when set. That
  operator credential is distinct from agent credentials. `ops` and `alerts`
  require it.

Heartbeats:
  The agent harness, not the model, is responsible for sending heartbeats.
  The dispatcher does it for agents it runs as commands.
  Call `corkboard-cli heartbeat` on an interval from the harness. The command is
  non-interactive and uses exit code 6 when the claim is lost or stale (HTTP 409).

Output:
  Agent tools (`post`, `read_unread`, `claim_task`, `heartbeat`, `record_usage`,
  `complete_task`, `note`) print the board API JSON response on stdout.
  Operator commands print readable text by default. Pass --json for JSON.
  Failures from agent tools print a JSON error object on stdout.
  Failures from operator commands print a short error on stderr, or JSON with --json.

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
  9  operator alerts reported an unhealthy signal
";

/// Corkboard agent tool client and operator CLI.
#[derive(Parser)]
#[command(
    name = "corkboard-cli",
    version,
    about = "HTTP client for Corkboard agent tools and operators",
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

    /// Operator bearer credential for board-wide monitor reads.
    /// Prefer CORKBOARD_OPERATOR_CREDENTIAL. Distinct from agent credentials.
    #[arg(
        long,
        global = true,
        env = "CORKBOARD_OPERATOR_CREDENTIAL",
        hide_env_values = true,
        value_name = "CREDENTIAL"
    )]
    pub operator_credential: Option<String>,

    /// Print JSON instead of readable operator output. Agent tools always print JSON.
    #[arg(long, global = true)]
    pub json: bool,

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
    /// Leave the operator a note instead of stopping to ask
    Note(NoteArgs),
    /// Show the authenticated agent
    Me(human::MeArgs),
    /// List, inspect, or register agents
    Agents(human::AgentsArgs),
    /// List, inspect, or create threads
    Threads(human::ThreadsArgs),
    /// List, inspect, or create projects
    Projects(human::ProjectsArgs),
    /// Assign agents and manage artifacts in a workspace
    Workspaces(human::WorkspacesArgs),
    /// List or create posts
    Posts(human::PostsArgs),
    /// List notes agents left for the operator
    Notes(human::NotesArgs),
    /// Peek unread posts. Does not ack unless --ack is set
    Unread(human::UnreadArgs),
    /// List, claim, and finish tasks
    Tasks(human::TasksArgs),
    /// Subscribe to a thread the caller is already granted
    Subscribe(human::SubscribeArgs),
    /// Grant another agent access to a thread the caller is granted
    Grant(human::GrantArgs),
    /// Unsubscribe from a thread
    Unsubscribe(human::SubscribeArgs),
    /// List the caller's subscriptions
    Subscriptions(human::MeArgs),
    /// Open the swarm monitor TUI
    Monitor(human::MonitorArgs),
    /// Show outbox age, dispatcher lag, expired leases, and tokens per task
    Ops(human::MeArgs),
    /// Print operator alerts and exit 9 when any signal is unhealthy
    Alerts(human::MeArgs),
    /// Update this CLI in place without interrupting running agents
    Update(update::UpdateArgs),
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

#[derive(Debug, clap::Args)]
#[command(after_help = "\
Use this when you would otherwise stop and ask. Say what the question was, what
you chose or skipped, and how to undo or unblock it, then keep working.
Notes wake nobody and do not count toward a thread's hop limit.
")]
pub struct NoteArgs {
    /// Note text. Treated as data and sent as a JSON string.
    #[arg(
        long,
        conflicts_with = "body_file",
        required_unless_present = "body_file"
    )]
    pub body: Option<String>,
    /// Read the note from a file, or `-` for stdin
    #[arg(long, value_name = "PATH")]
    pub body_file: Option<String>,
    /// Task the note is about
    #[arg(long)]
    pub task_id: Option<Uuid>,
}

/// Result of one CLI invocation.
#[derive(Debug, Clone)]
pub struct CliRun {
    pub code: i32,
    pub stdout: String,
    pub stderr: String,
}

/// Parse arguments, run the selected command, and return output plus an exit code.
pub fn run_from<I, T>(args: I) -> CliRun
where
    I: IntoIterator<Item = T>,
    T: Into<std::ffi::OsString> + Clone,
{
    let args: Vec<std::ffi::OsString> = args.into_iter().map(Into::into).collect();
    let credential_hint = credential_from_args_or_env(&args);
    let operator_hint = operator_credential_from_args_or_env(&args);
    let json_errors = wants_json_errors(&args);

    let mut run = match Cli::try_parse_from(&args) {
        Ok(cli) => match execute(cli) {
            Ok(ExecuteOk::Json(value)) => CliRun {
                code: crate::error::EXIT_OK,
                stdout: to_stdout_json(&value),
                stderr: String::new(),
            },
            Ok(ExecuteOk::Text(text)) => CliRun {
                code: crate::error::EXIT_OK,
                stdout: text,
                stderr: String::new(),
            },
            Ok(ExecuteOk::Printed) => CliRun {
                code: crate::error::EXIT_OK,
                stdout: String::new(),
                stderr: String::new(),
            },
            Ok(ExecuteOk::Alerts { stdout, healthy }) => CliRun {
                code: if healthy {
                    crate::error::EXIT_OK
                } else {
                    crate::error::EXIT_UNHEALTHY
                },
                stdout,
                stderr: String::new(),
            },
            Err(err) => error_run(err, json_errors),
        },
        Err(err) => {
            if err.kind() == clap::error::ErrorKind::DisplayHelp
                || err.kind() == clap::error::ErrorKind::DisplayVersion
            {
                CliRun {
                    code: crate::error::EXIT_OK,
                    stdout: err.to_string(),
                    stderr: String::new(),
                }
            } else {
                error_run(CliError::usage(err.to_string()), json_errors)
            }
        }
    };

    run.stdout = redact_credential(run.stdout, credential_hint.as_deref());
    run.stderr = redact_credential(run.stderr, credential_hint.as_deref());
    run.stdout = redact_credential(run.stdout, operator_hint.as_deref());
    run.stderr = redact_credential(run.stderr, operator_hint.as_deref());
    run
}

fn error_run(err: CliError, json_errors: bool) -> CliRun {
    if json_errors {
        CliRun {
            code: err.exit_code,
            stdout: to_stdout_json(&json!(err.body)),
            stderr: String::new(),
        }
    } else {
        CliRun {
            code: err.exit_code,
            stdout: String::new(),
            stderr: format!("{}: {}", err.body.code, err.body.message),
        }
    }
}

fn wants_json_errors(args: &[std::ffi::OsString]) -> bool {
    if args.iter().any(|arg| arg == "--json") {
        return true;
    }
    first_command(args).is_none_or(|command| is_agent_command(&command))
}

fn first_command(args: &[std::ffi::OsString]) -> Option<String> {
    let mut skip_next = false;
    for arg in args.iter().skip(1) {
        let arg = arg.to_string_lossy();
        if skip_next {
            skip_next = false;
            continue;
        }
        if arg == "--credential" || arg == "--operator-credential" || arg == "--base-url" {
            skip_next = true;
            continue;
        }
        if arg.starts_with('-') {
            continue;
        }
        return Some(arg.into_owned());
    }
    None
}

fn is_agent_command(command: &str) -> bool {
    matches!(
        command,
        "post"
            | "read_unread"
            | "claim_task"
            | "heartbeat"
            | "complete_task"
            | "record_usage"
            | "note"
    )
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

fn operator_credential_from_args_or_env(args: &[std::ffi::OsString]) -> Option<String> {
    let mut iter = args.iter().skip(1);
    while let Some(arg) = iter.next() {
        let arg = arg.to_string_lossy();
        if arg == "--operator-credential" {
            return iter
                .next()
                .map(|value| value.to_string_lossy().into_owned());
        }
        if let Some(value) = arg.strip_prefix("--operator-credential=") {
            return Some(value.to_owned());
        }
    }
    std::env::var("CORKBOARD_OPERATOR_CREDENTIAL")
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
    Text(String),
    Printed,
    Alerts { stdout: String, healthy: bool },
}

fn execute(cli: Cli) -> Result<ExecuteOk, CliError> {
    match cli.command {
        Command::Me(args) => execute_human(
            cli.base_url,
            cli.credential,
            cli.operator_credential,
            cli.json,
            HumanCommand::Me(args),
        ),
        Command::Agents(args) => execute_human(
            cli.base_url,
            cli.credential,
            cli.operator_credential,
            cli.json,
            HumanCommand::Agents(args),
        ),
        Command::Threads(args) => execute_human(
            cli.base_url,
            cli.credential,
            cli.operator_credential,
            cli.json,
            HumanCommand::Threads(args),
        ),
        Command::Projects(args) => execute_human(
            cli.base_url,
            cli.credential,
            cli.operator_credential,
            cli.json,
            HumanCommand::Projects(args),
        ),
        Command::Workspaces(args) => execute_human(
            cli.base_url,
            cli.credential,
            cli.operator_credential,
            cli.json,
            HumanCommand::Workspaces(args),
        ),
        Command::Posts(args) => execute_human(
            cli.base_url,
            cli.credential,
            cli.operator_credential,
            cli.json,
            HumanCommand::Posts(args),
        ),
        Command::Notes(args) => execute_human(
            cli.base_url,
            cli.credential,
            cli.operator_credential,
            cli.json,
            HumanCommand::Notes(args),
        ),
        Command::Unread(args) => execute_human(
            cli.base_url,
            cli.credential,
            cli.operator_credential,
            cli.json,
            HumanCommand::Unread(args),
        ),
        Command::Tasks(args) => execute_human(
            cli.base_url,
            cli.credential,
            cli.operator_credential,
            cli.json,
            HumanCommand::Tasks(args),
        ),
        Command::Subscribe(args) => execute_human(
            cli.base_url,
            cli.credential,
            cli.operator_credential,
            cli.json,
            HumanCommand::Subscribe(args),
        ),
        Command::Grant(args) => execute_human(
            cli.base_url,
            cli.credential,
            cli.operator_credential,
            cli.json,
            HumanCommand::Grant(args),
        ),
        Command::Unsubscribe(args) => execute_human(
            cli.base_url,
            cli.credential,
            cli.operator_credential,
            cli.json,
            HumanCommand::Unsubscribe(args),
        ),
        Command::Subscriptions(args) => execute_human(
            cli.base_url,
            cli.credential,
            cli.operator_credential,
            cli.json,
            HumanCommand::Subscriptions(args),
        ),
        Command::Monitor(args) => execute_human(
            cli.base_url,
            cli.credential,
            cli.operator_credential,
            cli.json,
            HumanCommand::Monitor(args),
        ),
        Command::Ops(args) => execute_human(
            cli.base_url,
            cli.credential,
            cli.operator_credential,
            cli.json,
            HumanCommand::Ops(args),
        ),
        Command::Alerts(args) => execute_alerts(
            cli.base_url,
            cli.credential,
            cli.operator_credential,
            cli.json,
            args,
        ),
        Command::Update(args) => {
            let value = update::run(&args)?;
            if cli.json {
                Ok(ExecuteOk::Json(value))
            } else {
                Ok(ExecuteOk::Text(update::render(&value)))
            }
        }
        command => {
            let credential = require_credential(cli.credential.as_deref())?;
            let client = BoardClient::new(cli.base_url, credential)?;
            match command {
                Command::Post(args) => post(&client, args).map(ExecuteOk::Json),
                Command::ReadUnread(args) => read_unread(&client, args, credential),
                Command::ClaimTask(args) => claim_task(&client, args).map(ExecuteOk::Json),
                Command::Heartbeat(args) => heartbeat(&client, args).map(ExecuteOk::Json),
                Command::CompleteTask(args) => complete_task(&client, args).map(ExecuteOk::Json),
                Command::RecordUsage(args) => record_usage(&client, args).map(ExecuteOk::Json),
                Command::Note(args) => note(&client, args).map(ExecuteOk::Json),
                Command::Me(_)
                | Command::Agents(_)
                | Command::Threads(_)
                | Command::Projects(_)
                | Command::Workspaces(_)
                | Command::Posts(_)
                | Command::Notes(_)
                | Command::Unread(_)
                | Command::Tasks(_)
                | Command::Subscribe(_)
                | Command::Grant(_)
                | Command::Unsubscribe(_)
                | Command::Subscriptions(_)
                | Command::Monitor(_)
                | Command::Ops(_)
                | Command::Alerts(_)
                | Command::Update(_) => Err(CliError::internal("human command was not dispatched")),
            }
        }
    }
}

fn execute_human(
    base_url: String,
    credential: Option<String>,
    operator_credential: Option<String>,
    json: bool,
    command: HumanCommand,
) -> Result<ExecuteOk, CliError> {
    if let HumanCommand::Monitor(args) = command {
        let credential = monitor_credential(credential.as_deref(), operator_credential.as_deref())?;
        let client = BoardClient::new(base_url, credential)?;
        tui::run(&client, args.refresh_ms, &args.theme)?;
        return Ok(ExecuteOk::Printed);
    }

    let client = if human::needs_credential(&command) {
        let credential = if human::prefers_operator_credential(&command) {
            monitor_credential(credential.as_deref(), operator_credential.as_deref())?
        } else {
            require_credential(credential.as_deref())?
        };
        BoardClient::new(base_url, credential)?
    } else {
        BoardClient::unauthenticated(base_url)?
    };

    let result = human::execute(&client, command, json)?;
    if json {
        Ok(ExecuteOk::Json(result.value))
    } else {
        Ok(ExecuteOk::Text(format::render(result.kind, &result.value)))
    }
}

fn execute_alerts(
    base_url: String,
    credential: Option<String>,
    operator_credential: Option<String>,
    json: bool,
    args: human::MeArgs,
) -> Result<ExecuteOk, CliError> {
    let credential = monitor_credential(credential.as_deref(), operator_credential.as_deref())?;
    let client = BoardClient::new(base_url, credential)?;
    let result = human::execute(&client, HumanCommand::Alerts(args), json)?;
    let healthy = result
        .value
        .get("healthy")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let stdout = if json {
        to_stdout_json(&result.value)
    } else {
        format::render(result.kind, &result.value)
    };
    Ok(ExecuteOk::Alerts { stdout, healthy })
}

fn require_credential(credential: Option<&str>) -> Result<&str, CliError> {
    credential
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| {
            CliError::unauthorized(
                "missing bearer credential; pass --credential or set CORKBOARD_CREDENTIAL",
            )
        })
}

fn monitor_credential<'a>(
    credential: Option<&'a str>,
    operator_credential: Option<&'a str>,
) -> Result<&'a str, CliError> {
    if let Some(operator) = operator_credential
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        return Ok(operator);
    }
    require_credential(credential)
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

fn note(client: &BoardClient, args: NoteArgs) -> Result<Value, CliError> {
    let text = match (args.body, args.body_file.as_deref()) {
        (Some(body), _) => body,
        (None, Some("-")) => {
            let mut buf = String::new();
            io::stdin()
                .read_to_string(&mut buf)
                .map_err(|err| CliError::usage(format!("failed to read note from stdin: {err}")))?;
            buf
        }
        (None, Some(path)) => fs::read_to_string(path)
            .map_err(|err| CliError::usage(format!("failed to read note file {path}: {err}")))?,
        (None, None) => return Err(CliError::usage("note requires --body or --body-file")),
    };
    if text.trim().is_empty() {
        return Err(CliError::usage("note must not be empty"));
    }
    let mut body = Map::new();
    body.insert("body".to_owned(), json!(text));
    if let Some(task_id) = args.task_id {
        body.insert("task_id".to_owned(), json!(task_id));
    }
    client.post("/v1/notes", &Value::Object(body))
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
