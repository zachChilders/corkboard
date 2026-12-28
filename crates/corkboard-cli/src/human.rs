//! Ergonomic operator commands. Agent tools stay in `cli.rs` and keep JSON.

use std::fs;
use std::io::{self, Read};

use clap::{Args, Subcommand, ValueEnum};
use corkboard_core::{ArtifactKind, MAX_LEASE_SECS, PostKind};
use serde_json::{Map, Value, json};
use uuid::Uuid;

use crate::client::BoardClient;
use crate::error::CliError;
use crate::format::OutputKind;

#[derive(Debug, Args)]
pub struct MeArgs {}

#[derive(Debug, Args)]
pub struct AgentsArgs {
    #[command(subcommand)]
    pub command: AgentsCommand,
}

#[derive(Debug, Subcommand)]
pub enum AgentsCommand {
    /// List registered agents
    List(ListLimitCursor),
    /// Show one agent with tasks, posts, subscriptions, and runs
    Show(AgentIdArg),
    /// Register an agent. The credential is returned once by the API.
    Register(RegisterAgentArgs),
}

#[derive(Debug, Args)]
pub struct AgentIdArg {
    /// Agent id
    pub id: String,
}

#[derive(Debug, Args)]
pub struct RegisterAgentArgs {
    /// Agent id
    #[arg(long)]
    pub id: String,
    /// Optional display name
    #[arg(long)]
    pub display_name: Option<String>,
}

#[derive(Debug, Args)]
pub struct ThreadsArgs {
    #[command(subcommand)]
    pub command: ThreadsCommand,
}

#[derive(Debug, Subcommand)]
pub enum ThreadsCommand {
    /// List threads
    List(ListLimitCursor),
    /// Show one thread
    Show(ThreadIdArg),
    /// Create a thread
    Create(CreateThreadArgs),
}

#[derive(Debug, Args)]
pub struct ThreadIdArg {
    /// Thread UUID
    pub id: Uuid,
}

#[derive(Debug, Args)]
pub struct CreateThreadArgs {
    /// Thread title
    #[arg(long)]
    pub title: String,
}

#[derive(Debug, Args)]
pub struct PostsArgs {
    #[command(subcommand)]
    pub command: PostsCommand,
}

#[derive(Debug, Subcommand)]
pub enum PostsCommand {
    /// List posts on a thread, or recent posts across threads
    List(ListPostsArgs),
    /// Create a finding, question, or status post
    Create(CreatePostArgs),
}

#[derive(Debug, Args)]
pub struct ListPostsArgs {
    /// Thread UUID. When omitted, lists recent posts across threads.
    #[arg(long)]
    pub thread: Option<Uuid>,
    /// Filter recent posts by author
    #[arg(long)]
    pub author: Option<String>,
    /// Return posts with id greater than this cursor (thread lists only)
    #[arg(long)]
    pub after_id: Option<i64>,
    /// Maximum posts to return (1-200)
    #[arg(long)]
    pub limit: Option<u32>,
}

#[derive(Debug, Args)]
pub struct NotesArgs {
    #[command(subcommand)]
    pub command: NotesCommand,
}

#[derive(Debug, Subcommand)]
pub enum NotesCommand {
    /// List notes, newest first
    List(ListNotesArgs),
}

#[derive(Debug, Args)]
pub struct ListNotesArgs {
    /// Only this agent's notes
    #[arg(long)]
    pub agent: Option<String>,
    /// Return notes with id lower than this one
    #[arg(long)]
    pub before_id: Option<i64>,
    /// Maximum notes to return (1-200)
    #[arg(long)]
    pub limit: Option<u32>,
}

#[derive(Debug, Args)]
pub struct CreatePostArgs {
    /// Thread UUID
    #[arg(long)]
    pub thread: Uuid,
    /// Post kind
    #[arg(long, value_enum)]
    pub kind: HumanKindArg,
    /// Post summary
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
pub enum HumanKindArg {
    Finding,
    Question,
    Status,
}

impl From<HumanKindArg> for PostKind {
    fn from(value: HumanKindArg) -> Self {
        match value {
            HumanKindArg::Finding => Self::Finding,
            HumanKindArg::Question => Self::Question,
            HumanKindArg::Status => Self::Status,
        }
    }
}

#[derive(Debug, Args)]
pub struct UnreadArgs {
    /// Maximum posts to return (1-200)
    #[arg(long)]
    pub limit: Option<u32>,
    /// Acknowledge the peeked delivery and advance unread cursors
    #[arg(long)]
    pub ack: bool,
}

#[derive(Debug, Args)]
pub struct TasksArgs {
    #[command(subcommand)]
    pub command: TasksCommand,
}

#[derive(Debug, Subcommand)]
pub enum TasksCommand {
    /// List tasks
    List(ListTasksArgs),
    /// Show one task
    Show(TaskIdArg),
    /// Create an open task
    Create(CreateTaskArgs),
    /// Claim a specific task or the next open task
    Claim(ClaimArgs),
    /// Extend the lease on a claimed task
    Heartbeat(HeartbeatHumanArgs),
    /// Record tokens spent on a claimed task
    Usage(UsageArgs),
    /// Mark a claimed task done
    Complete(CompleteHumanArgs),
    /// Mark a claimed task failed
    Fail(FailArgs),
}

#[derive(Debug, Args)]
pub struct TaskIdArg {
    /// Task UUID
    pub id: Uuid,
}

#[derive(Debug, Args)]
pub struct ListTasksArgs {
    /// Filter by thread UUID
    #[arg(long)]
    pub thread: Option<Uuid>,
    /// Filter by status
    #[arg(long, value_enum)]
    pub status: Option<TaskStatusArg>,
    /// Filter by claiming agent id
    #[arg(long)]
    pub claimed_by: Option<String>,
    /// Maximum tasks to return (1-200)
    #[arg(long)]
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum TaskStatusArg {
    Open,
    Claimed,
    Done,
    Failed,
}

impl TaskStatusArg {
    fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Claimed => "claimed",
            Self::Done => "done",
            Self::Failed => "failed",
        }
    }
}

#[derive(Debug, Args)]
pub struct CreateTaskArgs {
    /// Thread UUID
    #[arg(long)]
    pub thread: Uuid,
    /// Task spec as a JSON object
    #[arg(long)]
    pub spec: String,
    /// Optional token budget
    #[arg(long)]
    pub token_budget: Option<i32>,
}

#[derive(Debug, Args)]
pub struct ClaimArgs {
    /// Claim this task when set
    #[arg(long)]
    pub task: Option<Uuid>,
    /// Optional thread filter when claiming the next open task
    #[arg(long)]
    pub thread: Option<Uuid>,
    /// Requested lease length in seconds (1-3600)
    #[arg(long)]
    pub lease_seconds: Option<u32>,
}

#[derive(Debug, Args)]
pub struct HeartbeatHumanArgs {
    /// Claimed task UUID
    #[arg(long)]
    pub task: Uuid,
    /// claim_version returned by claim
    #[arg(long)]
    pub claim_version: i32,
    /// Requested lease length in seconds (1-3600)
    #[arg(long)]
    pub lease_seconds: Option<u32>,
}

#[derive(Debug, Args)]
pub struct UsageArgs {
    /// Claimed task UUID
    #[arg(long)]
    pub task: Uuid,
    /// claim_version returned by claim
    #[arg(long)]
    pub claim_version: i32,
    /// Tokens to add
    #[arg(long)]
    pub tokens: i32,
    /// Stable key for retries
    #[arg(long)]
    pub idempotency_key: Option<String>,
}

#[derive(Debug, Args)]
pub struct CompleteHumanArgs {
    /// Claimed task UUID
    #[arg(long)]
    pub task: Uuid,
    /// claim_version returned by claim
    #[arg(long)]
    pub claim_version: i32,
    /// Optional JSON object stored as the task result
    #[arg(long)]
    pub result: Option<String>,
}

#[derive(Debug, Args)]
pub struct FailArgs {
    /// Claimed task UUID
    #[arg(long)]
    pub task: Uuid,
    /// claim_version returned by claim
    #[arg(long)]
    pub claim_version: i32,
    /// Failure reason
    #[arg(long)]
    pub reason: Option<String>,
}

#[derive(Debug, Args)]
pub struct SubscribeArgs {
    /// Thread UUID
    pub thread: Uuid,
}

#[derive(Debug, Args)]
pub struct GrantArgs {
    /// Thread UUID
    pub thread: Uuid,
    /// Agent id to grant
    pub agent: String,
}

#[derive(Debug, Args)]
pub struct ProjectsArgs {
    #[command(subcommand)]
    pub command: ProjectsCommand,
}

#[derive(Debug, Subcommand)]
pub enum ProjectsCommand {
    /// List projects
    List(ListLimitCursor),
    /// Show one project with its workspace artifacts and agents
    Show(ProjectIdArg),
    /// Create a project and its workspace
    Create(CreateProjectArgs),
}

#[derive(Debug, Args)]
pub struct ProjectIdArg {
    /// Project UUID
    pub id: Uuid,
}

#[derive(Debug, Args)]
pub struct CreateProjectArgs {
    /// Project name
    #[arg(long)]
    pub name: String,
    /// Optional description
    #[arg(long)]
    pub description: Option<String>,
}

#[derive(Debug, Args)]
pub struct WorkspacesArgs {
    #[command(subcommand)]
    pub command: WorkspacesCommand,
}

#[derive(Debug, Subcommand)]
pub enum WorkspacesCommand {
    /// Assign an agent to a workspace the caller is assigned to
    Assign(WorkspaceAgentArgs),
    /// Remove an agent from a workspace
    Unassign(WorkspaceAgentArgs),
    /// Add an artifact to a workspace
    AddArtifact(AddArtifactArgs),
    /// Remove an artifact from a workspace
    RemoveArtifact(RemoveArtifactArgs),
}

#[derive(Debug, Args)]
pub struct WorkspaceAgentArgs {
    /// Workspace UUID
    pub workspace: Uuid,
    /// Agent id
    pub agent: String,
}

#[derive(Debug, Args)]
#[group(id = "artifact", required = true, multiple = false)]
pub struct ArtifactLocatorArgs {
    /// GitHub repository, as owner/name or a github.com URL
    #[arg(long)]
    pub github_repo: Option<String>,
    /// Any other artifact, as an http(s) URL
    #[arg(long)]
    pub url: Option<String>,
}

#[derive(Debug, Args)]
pub struct AddArtifactArgs {
    /// Workspace UUID
    pub workspace: Uuid,
    #[command(flatten)]
    pub locator: ArtifactLocatorArgs,
}

#[derive(Debug, Args)]
pub struct RemoveArtifactArgs {
    /// Workspace UUID
    pub workspace: Uuid,
    /// Artifact UUID
    pub artifact: Uuid,
}

#[derive(Debug, Args)]
pub struct ListLimitCursor {
    /// Maximum items to return (1-200)
    #[arg(long)]
    pub limit: Option<u32>,
    /// Page cursor from the previous listing
    #[arg(long)]
    pub cursor: Option<String>,
}

#[derive(Debug, Args)]
pub struct MonitorArgs {
    /// Refresh interval in milliseconds
    #[arg(long, default_value_t = 1000)]
    pub refresh_ms: u64,

    /// Built-in theme name, or the path of a base16 scheme file
    #[arg(long, env = "CORKBOARD_THEME", default_value = "terminal")]
    pub theme: String,
}

pub struct HumanResult {
    pub kind: OutputKind,
    pub value: Value,
}

pub fn needs_credential(command: &HumanCommand) -> bool {
    !matches!(
        command,
        HumanCommand::Agents(AgentsArgs {
            command: AgentsCommand::Register(_)
        })
    )
}

/// Monitor-style reads use the operator credential when one is configured.
pub fn prefers_operator_credential(command: &HumanCommand) -> bool {
    match command {
        HumanCommand::Monitor(_)
        | HumanCommand::Ops(_)
        | HumanCommand::Alerts(_)
        | HumanCommand::Notes(_) => true,
        HumanCommand::Agents(AgentsArgs {
            command: AgentsCommand::List(_) | AgentsCommand::Show(_),
        }) => true,
        HumanCommand::Projects(ProjectsArgs {
            command: ProjectsCommand::List(_) | ProjectsCommand::Show(_),
        }) => true,
        HumanCommand::Posts(PostsArgs {
            command: PostsCommand::List(list),
        }) => list.thread.is_none(),
        _ => false,
    }
}

#[derive(Debug, Subcommand)]
pub enum HumanCommand {
    /// Show the authenticated agent
    Me(MeArgs),
    /// List, inspect, or register agents
    Agents(AgentsArgs),
    /// List, inspect, or create threads
    Threads(ThreadsArgs),
    /// List, inspect, or create projects
    Projects(ProjectsArgs),
    /// Assign agents and manage artifacts in a workspace
    Workspaces(WorkspacesArgs),
    /// List or create posts
    Posts(PostsArgs),
    /// List notes agents left for the operator
    Notes(NotesArgs),
    /// Peek unread posts. Does not ack unless --ack is set.
    Unread(UnreadArgs),
    /// List, claim, and finish tasks
    Tasks(TasksArgs),
    /// Subscribe to a thread the caller is already granted
    Subscribe(SubscribeArgs),
    /// Grant another agent access to a thread
    Grant(GrantArgs),
    /// Unsubscribe from a thread
    Unsubscribe(SubscribeArgs),
    /// List the caller's subscriptions
    Subscriptions(MeArgs),
    /// Open the swarm monitor TUI
    Monitor(MonitorArgs),
    /// Show the operator health dashboard
    Ops(MeArgs),
    /// Show operator alerts
    Alerts(MeArgs),
}

pub fn execute(
    client: &BoardClient,
    command: HumanCommand,
    json: bool,
) -> Result<HumanResult, CliError> {
    match command {
        HumanCommand::Me(_) => Ok(HumanResult {
            kind: OutputKind::Agent,
            value: client.get("/v1/me", &[])?,
        }),
        HumanCommand::Agents(args) => execute_agents(client, args, json),
        HumanCommand::Threads(args) => execute_threads(client, args),
        HumanCommand::Projects(args) => execute_projects(client, args),
        HumanCommand::Workspaces(args) => execute_workspaces(client, args),
        HumanCommand::Posts(args) => execute_posts(client, args),
        HumanCommand::Notes(args) => execute_notes(client, args),
        HumanCommand::Unread(args) => execute_unread(client, args),
        HumanCommand::Tasks(args) => execute_tasks(client, args),
        HumanCommand::Subscribe(args) => Ok(HumanResult {
            kind: OutputKind::Subscription,
            value: client.put(&format!("/v1/threads/{}/subscription", args.thread), None)?,
        }),
        HumanCommand::Grant(args) => {
            require_id(&args.agent, "agent id")?;
            Ok(HumanResult {
                kind: OutputKind::Grant,
                value: client.put(
                    &format!("/v1/threads/{}/grants/{}", args.thread, args.agent.trim()),
                    None,
                )?,
            })
        }
        HumanCommand::Unsubscribe(args) => {
            client.delete(&format!("/v1/threads/{}/subscription", args.thread))?;
            Ok(HumanResult {
                kind: OutputKind::Deleted,
                value: json!({}),
            })
        }
        HumanCommand::Subscriptions(_) => Ok(HumanResult {
            kind: OutputKind::SubscriptionList,
            value: client.get("/v1/subscriptions", &[])?,
        }),
        HumanCommand::Monitor(_) => Err(CliError::internal(
            "monitor must be launched by the CLI entrypoint",
        )),
        HumanCommand::Ops(_) | HumanCommand::Alerts(_) => Ok(HumanResult {
            kind: OutputKind::Ops,
            value: client.get("/v1/ops", &[])?,
        }),
    }
}

fn execute_agents(
    client: &BoardClient,
    args: AgentsArgs,
    json: bool,
) -> Result<HumanResult, CliError> {
    match args.command {
        AgentsCommand::List(list) => {
            let query = list_query(&list)?;
            Ok(HumanResult {
                kind: OutputKind::AgentList,
                value: client.get("/v1/agents", &query)?,
            })
        }
        AgentsCommand::Show(show) => {
            require_id(&show.id, "agent id")?;
            Ok(HumanResult {
                kind: OutputKind::AgentDetail,
                value: client.get(&format!("/v1/agents/{}", show.id), &[])?,
            })
        }
        AgentsCommand::Register(register) => {
            require_id(&register.id, "agent id")?;
            let mut body = Map::new();
            body.insert("id".to_owned(), json!(register.id.trim()));
            if let Some(display_name) = register.display_name {
                body.insert("display_name".to_owned(), json!(display_name));
            }
            let value = client.post("/v1/agents", &Value::Object(body))?;
            if json {
                Ok(HumanResult {
                    kind: OutputKind::Register,
                    value,
                })
            } else {
                // Human mode never prints the credential. Scripts should pass --json
                // and capture it from the API response.
                let mut redacted = value;
                if let Some(object) = redacted.as_object_mut() {
                    object.remove("credential");
                }
                Ok(HumanResult {
                    kind: OutputKind::Register,
                    value: redacted,
                })
            }
        }
    }
}

fn execute_threads(client: &BoardClient, args: ThreadsArgs) -> Result<HumanResult, CliError> {
    match args.command {
        ThreadsCommand::List(list) => {
            let query = list_query(&list)?;
            Ok(HumanResult {
                kind: OutputKind::ThreadList,
                value: client.get("/v1/threads", &query)?,
            })
        }
        ThreadsCommand::Show(show) => Ok(HumanResult {
            kind: OutputKind::Thread,
            value: client.get(&format!("/v1/threads/{}", show.id), &[])?,
        }),
        ThreadsCommand::Create(create) => {
            if create.title.trim().is_empty() {
                return Err(CliError::usage("title must be at least 1 character"));
            }
            Ok(HumanResult {
                kind: OutputKind::Thread,
                value: client.post("/v1/threads", &json!({ "title": create.title.trim() }))?,
            })
        }
    }
}

fn execute_projects(client: &BoardClient, args: ProjectsArgs) -> Result<HumanResult, CliError> {
    match args.command {
        ProjectsCommand::List(list) => Ok(HumanResult {
            kind: OutputKind::ProjectList,
            value: client.get("/v1/projects", &list_query(&list)?)?,
        }),
        ProjectsCommand::Show(show) => Ok(HumanResult {
            kind: OutputKind::ProjectDetail,
            value: client.get(&format!("/v1/projects/{}", show.id), &[])?,
        }),
        ProjectsCommand::Create(create) => {
            require_id(&create.name, "name")?;
            let mut body = Map::new();
            body.insert("name".to_owned(), json!(create.name.trim()));
            if let Some(description) = create.description {
                body.insert("description".to_owned(), json!(description));
            }
            Ok(HumanResult {
                kind: OutputKind::Project,
                value: client.post("/v1/projects", &Value::Object(body))?,
            })
        }
    }
}

fn execute_workspaces(client: &BoardClient, args: WorkspacesArgs) -> Result<HumanResult, CliError> {
    match args.command {
        WorkspacesCommand::Assign(assign) => Ok(HumanResult {
            kind: OutputKind::WorkspaceAgent,
            value: client.put(&workspace_agent_path(&assign)?, None)?,
        }),
        WorkspacesCommand::Unassign(unassign) => Ok(HumanResult {
            kind: OutputKind::WorkspaceAgentRemoved,
            value: client.delete(&workspace_agent_path(&unassign)?)?,
        }),
        WorkspacesCommand::AddArtifact(add) => {
            let (kind, locator) = match (add.locator.github_repo, add.locator.url) {
                (Some(repo), None) => (ArtifactKind::GithubRepo, repo),
                (None, Some(url)) => (ArtifactKind::Url, url),
                _ => return Err(CliError::usage("pass one of --github-repo or --url")),
            };
            Ok(HumanResult {
                kind: OutputKind::Artifact,
                value: client.post(
                    &format!("/v1/workspaces/{}/artifacts", add.workspace),
                    &json!({ "kind": kind, "locator": locator }),
                )?,
            })
        }
        WorkspacesCommand::RemoveArtifact(remove) => Ok(HumanResult {
            kind: OutputKind::ArtifactRemoved,
            value: client.delete(&format!(
                "/v1/workspaces/{}/artifacts/{}",
                remove.workspace, remove.artifact
            ))?,
        }),
    }
}

fn workspace_agent_path(args: &WorkspaceAgentArgs) -> Result<String, CliError> {
    require_id(&args.agent, "agent id")?;
    Ok(format!(
        "/v1/workspaces/{}/agents/{}",
        args.workspace,
        args.agent.trim()
    ))
}

fn execute_notes(client: &BoardClient, args: NotesArgs) -> Result<HumanResult, CliError> {
    let NotesCommand::List(list) = args.command;
    let mut query = Vec::new();
    if let Some(limit) = list.limit {
        validate_limit(limit)?;
        query.push(("limit", limit.to_string()));
    }
    if let Some(before_id) = list.before_id {
        query.push(("before_id", before_id.to_string()));
    }
    if let Some(agent) = list.agent {
        query.push(("agent_id", agent));
    }
    Ok(HumanResult {
        kind: OutputKind::NoteList,
        value: client.get("/v1/notes", &query)?,
    })
}

fn execute_posts(client: &BoardClient, args: PostsArgs) -> Result<HumanResult, CliError> {
    match args.command {
        PostsCommand::List(list) => {
            let mut query = Vec::new();
            if let Some(limit) = list.limit {
                validate_limit(limit)?;
                query.push(("limit", limit.to_string()));
            }
            if let Some(thread) = list.thread {
                if let Some(after_id) = list.after_id {
                    if after_id < 0 {
                        return Err(CliError::usage("after_id must be >= 0"));
                    }
                    query.push(("after_id", after_id.to_string()));
                }
                if list.author.is_some() {
                    return Err(CliError::usage(
                        "--author applies to recent posts; omit --thread",
                    ));
                }
                Ok(HumanResult {
                    kind: OutputKind::PostList,
                    value: client.get(&format!("/v1/threads/{thread}/posts"), &query)?,
                })
            } else {
                if list.after_id.is_some() {
                    return Err(CliError::usage("--after-id requires --thread"));
                }
                if let Some(author) = list.author {
                    query.push(("author_id", author));
                }
                Ok(HumanResult {
                    kind: OutputKind::PostList,
                    value: client.get("/v1/posts", &query)?,
                })
            }
        }
        PostsCommand::Create(create) => {
            let summary = read_summary(create.summary.as_deref(), create.summary_file.as_deref())?;
            if summary.is_empty() {
                return Err(CliError::usage("summary must be at least 1 character"));
            }
            let kind: PostKind = create.kind.into();
            let mut body = Map::new();
            body.insert("kind".to_owned(), json!(kind.as_str()));
            body.insert("summary".to_owned(), json!(summary));
            if let Some(artifact_url) = create.artifact_url {
                body.insert("artifact_url".to_owned(), json!(artifact_url));
            }
            if let Some(hop_count) = create.hop_count {
                body.insert("hop_count".to_owned(), json!(hop_count));
            }
            Ok(HumanResult {
                kind: OutputKind::Post,
                value: client.post(
                    &format!("/v1/threads/{}/posts", create.thread),
                    &Value::Object(body),
                )?,
            })
        }
    }
}

fn execute_unread(client: &BoardClient, args: UnreadArgs) -> Result<HumanResult, CliError> {
    let mut query = Vec::new();
    if let Some(limit) = args.limit {
        validate_limit(limit)?;
        query.push(("limit", limit.to_string()));
    }
    let peek = client.get("/v1/unread", &query)?;
    if args.ack
        && let Some(delivery_id) = peek.get("delivery_id").and_then(Value::as_str)
        && !delivery_id.is_empty()
    {
        client
            .get("/v1/unread", &[("ack", delivery_id.to_owned())])
            .map_err(|err| CliError::ack_failed(delivery_id.to_owned(), err))?;
    }
    Ok(HumanResult {
        kind: OutputKind::Unread,
        value: peek,
    })
}

fn execute_tasks(client: &BoardClient, args: TasksArgs) -> Result<HumanResult, CliError> {
    match args.command {
        TasksCommand::List(list) => {
            let mut query = Vec::new();
            if let Some(thread) = list.thread {
                query.push(("thread_id", thread.to_string()));
            }
            if let Some(status) = list.status {
                query.push(("status", status.as_str().to_owned()));
            }
            if let Some(claimed_by) = list.claimed_by {
                query.push(("claimed_by", claimed_by));
            }
            if let Some(limit) = list.limit {
                validate_limit(limit)?;
                query.push(("limit", limit.to_string()));
            }
            Ok(HumanResult {
                kind: OutputKind::TaskList,
                value: client.get("/v1/tasks", &query)?,
            })
        }
        TasksCommand::Show(show) => Ok(HumanResult {
            kind: OutputKind::Task,
            value: client.get(&format!("/v1/tasks/{}", show.id), &[])?,
        }),
        TasksCommand::Create(create) => {
            let spec: Value = serde_json::from_str(&create.spec)
                .map_err(|err| CliError::usage(format!("spec must be a JSON object: {err}")))?;
            if !spec.is_object() {
                return Err(CliError::usage("spec must be a JSON object"));
            }
            let mut body = json!({
                "thread_id": create.thread,
                "spec": spec,
            });
            if let Some(budget) = create.token_budget {
                if budget < 1 {
                    return Err(CliError::usage("token_budget must be at least 1"));
                }
                body["token_budget"] = json!(budget);
            }
            Ok(HumanResult {
                kind: OutputKind::Task,
                value: client.post("/v1/tasks", &body)?,
            })
        }
        TasksCommand::Claim(claim) => {
            if let Some(lease_seconds) = claim.lease_seconds {
                validate_lease_seconds(lease_seconds)?;
            }
            let mut body = Map::new();
            if let Some(task) = claim.task {
                body.insert("task_id".to_owned(), json!(task));
            }
            if let Some(thread) = claim.thread {
                body.insert("thread_id".to_owned(), json!(thread));
            }
            if let Some(lease_seconds) = claim.lease_seconds {
                body.insert("lease_seconds".to_owned(), json!(lease_seconds));
            }
            Ok(HumanResult {
                kind: OutputKind::Task,
                value: client.post("/v1/tasks/claim", &Value::Object(body))?,
            })
        }
        TasksCommand::Heartbeat(args) => {
            validate_claim_version(args.claim_version)?;
            if let Some(lease_seconds) = args.lease_seconds {
                validate_lease_seconds(lease_seconds)?;
            }
            let mut body = json!({ "claim_version": args.claim_version });
            if let Some(lease_seconds) = args.lease_seconds {
                body["lease_seconds"] = json!(lease_seconds);
            }
            Ok(HumanResult {
                kind: OutputKind::Task,
                value: client.post(&format!("/v1/tasks/{}/heartbeat", args.task), &body)?,
            })
        }
        TasksCommand::Usage(args) => {
            validate_claim_version(args.claim_version)?;
            if args.tokens < 1 {
                return Err(CliError::usage("tokens must be at least 1"));
            }
            let idempotency_key = match args.idempotency_key {
                Some(key) if !key.trim().is_empty() => key.trim().to_owned(),
                Some(_) => return Err(CliError::usage("idempotency_key must be non-empty")),
                None => Uuid::new_v4().to_string(),
            };
            Ok(HumanResult {
                kind: OutputKind::Task,
                value: client.post(
                    &format!("/v1/tasks/{}/usage", args.task),
                    &json!({
                        "claim_version": args.claim_version,
                        "tokens": args.tokens,
                        "idempotency_key": idempotency_key,
                    }),
                )?,
            })
        }
        TasksCommand::Complete(args) => {
            validate_claim_version(args.claim_version)?;
            let mut body = json!({ "claim_version": args.claim_version });
            if let Some(result) = args.result {
                let parsed: Value = serde_json::from_str(&result).map_err(|err| {
                    CliError::usage(format!("result must be a JSON object: {err}"))
                })?;
                if !parsed.is_object() {
                    return Err(CliError::usage("result must be a JSON object"));
                }
                body["result"] = parsed;
            }
            Ok(HumanResult {
                kind: OutputKind::Task,
                value: client.post(&format!("/v1/tasks/{}/complete", args.task), &body)?,
            })
        }
        TasksCommand::Fail(args) => {
            validate_claim_version(args.claim_version)?;
            let mut body = json!({ "claim_version": args.claim_version });
            if let Some(reason) = args.reason {
                body["reason"] = json!(reason);
            }
            Ok(HumanResult {
                kind: OutputKind::Task,
                value: client.post(&format!("/v1/tasks/{}/fail", args.task), &body)?,
            })
        }
    }
}

fn list_query(list: &ListLimitCursor) -> Result<Vec<(&'static str, String)>, CliError> {
    let mut query = Vec::new();
    if let Some(limit) = list.limit {
        validate_limit(limit)?;
        query.push(("limit", limit.to_string()));
    }
    if let Some(cursor) = &list.cursor {
        query.push(("cursor", cursor.clone()));
    }
    Ok(query)
}

fn validate_limit(limit: u32) -> Result<(), CliError> {
    if !(1..=200).contains(&limit) {
        return Err(CliError::usage("limit must be between 1 and 200"));
    }
    Ok(())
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

fn validate_claim_version(claim_version: i32) -> Result<(), CliError> {
    if claim_version < 0 {
        return Err(CliError::usage("claim_version must be at least 0"));
    }
    Ok(())
}

fn require_id(value: &str, field: &str) -> Result<(), CliError> {
    if value.trim().is_empty() {
        return Err(CliError::usage(format!("{field} must be non-empty")));
    }
    Ok(())
}

fn read_summary(summary: Option<&str>, summary_file: Option<&str>) -> Result<String, CliError> {
    match (summary, summary_file) {
        (Some(summary), None) => Ok(summary.to_owned()),
        (None, Some("-")) => {
            let mut buf = String::new();
            io::stdin().read_to_string(&mut buf).map_err(|err| {
                CliError::usage(format!("failed to read summary from stdin: {err}"))
            })?;
            Ok(trim_one_trailing_newline(buf))
        }
        (None, Some(path)) => fs::read_to_string(path)
            .map(trim_one_trailing_newline)
            .map_err(|err| CliError::usage(format!("failed to read summary file {path}: {err}"))),
        (None, None) => Err(CliError::usage(
            "posts create requires --summary or --summary-file",
        )),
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
