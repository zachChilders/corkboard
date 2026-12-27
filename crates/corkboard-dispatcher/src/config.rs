//! Environment configuration for the dispatcher process.

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

use serde::Deserialize;

use crate::BOARD_EVENTS_TOPIC;
use crate::error::DispatchError;

/// Default Kafka bootstrap servers for a process running on the host.
///
/// Docker Compose publishes Kafka on `localhost:9092`. Processes inside the
/// Compose network should set `KAFKA_BOOTSTRAP_SERVERS=kafka:19092`.
pub const DEFAULT_KAFKA_BOOTSTRAP_SERVERS: &str = "localhost:9092";

/// Default Kafka consumer group for the dispatcher.
pub const DEFAULT_CONSUMER_GROUP: &str = "corkboard-dispatcher";

/// Default window used to collapse a burst of events into one wakeup.
pub const DEFAULT_BATCH_WINDOW: Duration = Duration::from_millis(1000);

/// Default runs in a row without progress before an agent is left stopped.
pub const DEFAULT_MAX_IDLE_RUNS: u32 = 3;

/// Default longest run of one agent command.
pub const DEFAULT_RUN_TIMEOUT: Duration = Duration::from_secs(2 * 60 * 60);

/// Per-agent Grok Bot routine webhook.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct AgentWebhook {
    /// Routine webhook URL copied from the Bot's routine panel.
    pub url: String,
    /// Value of the `Authorization` header, typically `Bearer <key>`.
    ///
    /// The operator copies this from the routine. The dispatcher never
    /// invents a credential.
    pub authorization: String,
}

/// Local process that runs one agent.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AgentCommand {
    /// Program followed by its arguments. No shell is involved.
    pub command: Vec<String>,
    /// Working directory. Defaults to the dispatcher's.
    #[serde(default)]
    pub cwd: Option<PathBuf>,
    /// Extra environment variables, such as `CORKBOARD_CREDENTIAL`.
    #[serde(default)]
    pub env: HashMap<String, String>,
    /// Start the agent again when a run ends with work left. Defaults to true.
    #[serde(default = "enabled")]
    pub restart: bool,
}

fn enabled() -> bool {
    true
}

/// How the dispatcher keeps agent commands going.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunPolicy {
    /// Runs in a row without progress before the agent is left stopped. Zero
    /// never restarts an agent.
    pub max_idle_runs: u32,
    /// Kill a run that lasts longer than this. `None` never does.
    pub run_timeout: Option<Duration>,
    /// Wait before restarting after a run that made no progress.
    pub idle_delay: Duration,
}

impl Default for RunPolicy {
    fn default() -> Self {
        Self {
            max_idle_runs: DEFAULT_MAX_IDLE_RUNS,
            run_timeout: Some(DEFAULT_RUN_TIMEOUT),
            // Shorter than the lease renewed when a run ends, so a claim
            // survives the wait.
            idle_delay: Duration::from_secs(30),
        }
    }
}

/// Runtime settings loaded from the environment.
#[derive(Debug, Clone)]
pub struct DispatcherConfig {
    /// Postgres URL. Required (`DATABASE_URL`).
    pub database_url: String,
    /// Kafka bootstrap servers (`KAFKA_BOOTSTRAP_SERVERS`).
    pub kafka_bootstrap_servers: String,
    /// Topic that carries board events (`KAFKA_TOPIC`).
    pub kafka_topic: String,
    /// Consumer group (`KAFKA_CONSUMER_GROUP` or `CORKBOARD_DISPATCHER_GROUP`).
    pub consumer_group: String,
    /// How long to collect events for one agent before waking.
    pub batch_window: Duration,
    /// Per-agent webhook map from `CORKBOARD_WAKE_WEBHOOKS`.
    pub wake_webhooks: HashMap<String, AgentWebhook>,
    /// Per-agent command map from `CORKBOARD_WAKE_COMMANDS`.
    pub wake_commands: HashMap<String, AgentCommand>,
    /// Restart and timeout rules for agents run as commands.
    pub run_policy: RunPolicy,
}

impl DispatcherConfig {
    /// Load configuration from environment variables.
    ///
    /// | Variable | Default |
    /// | --- | --- |
    /// | `DATABASE_URL` | required |
    /// | `KAFKA_BOOTSTRAP_SERVERS` | [`DEFAULT_KAFKA_BOOTSTRAP_SERVERS`] |
    /// | `KAFKA_TOPIC` | [`BOARD_EVENTS_TOPIC`] |
    /// | `KAFKA_CONSUMER_GROUP` | [`DEFAULT_CONSUMER_GROUP`] |
    /// | `CORKBOARD_DISPATCHER_GROUP` | same as `KAFKA_CONSUMER_GROUP` if set |
    /// | `CORKBOARD_DISPATCHER_BATCH_WINDOW_MS` | 1000 |
    /// | `CORKBOARD_WAKE_WEBHOOKS` | unset |
    /// | `CORKBOARD_WAKE_COMMANDS` | unset |
    /// | `CORKBOARD_MAX_IDLE_RUNS` | [`DEFAULT_MAX_IDLE_RUNS`] |
    /// | `CORKBOARD_RUN_TIMEOUT_SECS` | [`DEFAULT_RUN_TIMEOUT`] |
    ///
    /// With both wake maps unset, wakeups are only logged.
    pub fn from_env() -> Result<Self, DispatchError> {
        let database_url = std::env::var("DATABASE_URL").map_err(|_| {
            DispatchError::Config("DATABASE_URL is required to run the dispatcher".to_owned())
        })?;
        if database_url.is_empty() {
            return Err(DispatchError::Config(
                "DATABASE_URL must not be empty".to_owned(),
            ));
        }

        let kafka_bootstrap_servers = std::env::var("KAFKA_BOOTSTRAP_SERVERS")
            .unwrap_or_else(|_| DEFAULT_KAFKA_BOOTSTRAP_SERVERS.to_owned());
        if kafka_bootstrap_servers.is_empty() {
            return Err(DispatchError::Config(
                "KAFKA_BOOTSTRAP_SERVERS must not be empty".to_owned(),
            ));
        }

        let kafka_topic =
            std::env::var("KAFKA_TOPIC").unwrap_or_else(|_| BOARD_EVENTS_TOPIC.to_owned());
        if kafka_topic.is_empty() {
            return Err(DispatchError::Config(
                "KAFKA_TOPIC must not be empty".to_owned(),
            ));
        }

        let consumer_group = std::env::var("CORKBOARD_DISPATCHER_GROUP")
            .or_else(|_| std::env::var("KAFKA_CONSUMER_GROUP"))
            .unwrap_or_else(|_| DEFAULT_CONSUMER_GROUP.to_owned());
        if consumer_group.is_empty() {
            return Err(DispatchError::Config(
                "consumer group must not be empty".to_owned(),
            ));
        }

        let wake_webhooks = wake_webhooks_from_env()?;
        let wake_commands = match std::env::var("CORKBOARD_WAKE_COMMANDS") {
            Ok(value) if !value.trim().is_empty() => parse_wake_commands(&value)?,
            _ => HashMap::new(),
        };
        if let Some(agent_id) = wake_commands
            .keys()
            .find(|agent_id| wake_webhooks.contains_key(*agent_id))
        {
            return Err(DispatchError::Config(format!(
                "agent {agent_id} is in both CORKBOARD_WAKE_WEBHOOKS and CORKBOARD_WAKE_COMMANDS"
            )));
        }

        Ok(Self {
            database_url,
            kafka_bootstrap_servers,
            kafka_topic,
            consumer_group,
            batch_window: duration_ms_from_env(
                "CORKBOARD_DISPATCHER_BATCH_WINDOW_MS",
                DEFAULT_BATCH_WINDOW,
            )?,
            wake_webhooks,
            wake_commands,
            run_policy: run_policy_from(|name| std::env::var(name).ok())?,
        })
    }
}

fn run_policy_from(var: impl Fn(&str) -> Option<String>) -> Result<RunPolicy, DispatchError> {
    let number = |name: &str| match var(name) {
        Some(value) if !value.trim().is_empty() => {
            value.trim().parse::<u32>().map(Some).map_err(|_| {
                DispatchError::Config(format!("{name} must be an unsigned integer, got {value}"))
            })
        }
        _ => Ok(None),
    };
    let mut policy = RunPolicy::default();
    if let Some(runs) = number("CORKBOARD_MAX_IDLE_RUNS")? {
        policy.max_idle_runs = runs;
    }
    if let Some(secs) = number("CORKBOARD_RUN_TIMEOUT_SECS")? {
        policy.run_timeout = (secs > 0).then(|| Duration::from_secs(secs.into()));
    }
    Ok(policy)
}

fn duration_ms_from_env(name: &str, default: Duration) -> Result<Duration, DispatchError> {
    match std::env::var(name) {
        Err(_) => Ok(default),
        Ok(value) => {
            let millis: u64 = value.parse().map_err(|_| {
                DispatchError::Config(format!(
                    "{name} must be an unsigned integer number of milliseconds"
                ))
            })?;
            Ok(Duration::from_millis(millis))
        }
    }
}

fn wake_webhooks_from_env() -> Result<HashMap<String, AgentWebhook>, DispatchError> {
    match std::env::var("CORKBOARD_WAKE_WEBHOOKS") {
        Err(_) => Ok(HashMap::new()),
        Ok(value) if value.trim().is_empty() => Ok(HashMap::new()),
        Ok(value) => {
            let parsed: HashMap<String, AgentWebhook> =
                serde_json::from_str(&value).map_err(|error| {
                    DispatchError::Config(format!(
                        "CORKBOARD_WAKE_WEBHOOKS must be a JSON object of agent_id to {{url, authorization}}: {error}"
                    ))
                })?;
            for (agent_id, webhook) in &parsed {
                if agent_id.is_empty() {
                    return Err(DispatchError::Config(
                        "CORKBOARD_WAKE_WEBHOOKS keys must be non-empty agent ids".to_owned(),
                    ));
                }
                if webhook.url.is_empty() {
                    return Err(DispatchError::Config(format!(
                        "CORKBOARD_WAKE_WEBHOOKS url for {agent_id} must not be empty"
                    )));
                }
                if webhook.authorization.is_empty() {
                    return Err(DispatchError::Config(format!(
                        "CORKBOARD_WAKE_WEBHOOKS authorization for {agent_id} must not be empty"
                    )));
                }
            }
            Ok(parsed)
        }
    }
}

fn parse_wake_commands(value: &str) -> Result<HashMap<String, AgentCommand>, DispatchError> {
    let parsed: HashMap<String, AgentCommand> = serde_json::from_str(value).map_err(|error| {
        DispatchError::Config(format!(
            "CORKBOARD_WAKE_COMMANDS must be a JSON object of agent_id to {{command, cwd?, env?, restart?}}: {error}"
        ))
    })?;
    for (agent_id, target) in &parsed {
        if agent_id.is_empty() {
            return Err(DispatchError::Config(
                "CORKBOARD_WAKE_COMMANDS keys must be non-empty agent ids".to_owned(),
            ));
        }
        if target.command.first().is_none_or(String::is_empty) {
            return Err(DispatchError::Config(format!(
                "CORKBOARD_WAKE_COMMANDS command for {agent_id} must name a program"
            )));
        }
    }
    Ok(parsed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn webhook_json_requires_url_and_authorization() {
        let parsed: HashMap<String, AgentWebhook> = serde_json::from_str(
            r#"{"agent-1":{"url":"https://example.test/hook","authorization":"Bearer test-key"}}"#,
        )
        .unwrap();
        assert_eq!(parsed["agent-1"].url, "https://example.test/hook");
        assert_eq!(parsed["agent-1"].authorization, "Bearer test-key");
    }

    #[test]
    fn run_policy_reads_overrides() {
        assert_eq!(run_policy_from(|_| None).unwrap(), RunPolicy::default());
        let policy = run_policy_from(|name| {
            Some(
                if name == "CORKBOARD_MAX_IDLE_RUNS" {
                    "5"
                } else {
                    "0"
                }
                .to_owned(),
            )
        })
        .unwrap();
        assert_eq!(policy.max_idle_runs, 5);
        assert_eq!(policy.run_timeout, None);
        assert!(run_policy_from(|_| Some("-1".to_owned())).is_err());
    }

    #[test]
    fn command_json_requires_a_program() {
        let parsed = parse_wake_commands(r#"{"agent-1":{"command":["agent","run"]}}"#).unwrap();
        assert_eq!(parsed["agent-1"].command, ["agent", "run"]);
        assert!(parsed["agent-1"].restart);
        assert!(parse_wake_commands(r#"{"agent-1":{"command":[]}}"#).is_err());
        assert!(parse_wake_commands(r#"{"agent-1":{"command":[""]}}"#).is_err());
    }
}
