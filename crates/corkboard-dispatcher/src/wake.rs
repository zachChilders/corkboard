//! Wake adapters that start an agent run.
//!
//! Local agents are started as processes; see [`CommandWakeAdapter`].
//!
//! Grok Bots are woken by messages, not Kubernetes Jobs. The documented way
//! to start a run from another service is a routine webhook: POST to the
//! routine URL with the `Authorization: Bearer <key>` header copied from the
//! Bot's routine panel. A `200` means a run started. See
//! <https://docs.grok.com/grok-bot/routine-triggers>.
//!
//! Each Bot routine has its own URL and key. The operator must supply those
//! values; this crate does not invent credentials. When neither webhooks nor
//! commands are configured, [`LoggingWakeAdapter`] records the intent to wake.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex};

use corkboard_tasks::UnfinishedWork;
use serde::Serialize;
use sqlx::PgPool;
use uuid::Uuid;

use crate::command::CommandWakeAdapter;
use crate::config::{AgentCommand, AgentWebhook, RunPolicy};
use crate::error::DispatchError;

/// One wakeup for a subscribed agent after a batch window.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct WakeRequest {
    /// Corkboard agent id (`agents.id`).
    pub agent_id: String,
    /// Threads that had activity in this batch.
    pub thread_ids: Vec<Uuid>,
    /// Outbox event ids recorded for this agent in this batch.
    pub event_ids: Vec<Uuid>,
    /// Operator prompts for this agent, oldest first. Omitted from JSON when empty.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub prompts: Vec<String>,
    /// Work the agent can claim or has yet to finish. Set for agents run as
    /// commands, and omitted from JSON when there is none.
    #[serde(skip_serializing_if = "UnfinishedWork::is_empty")]
    pub unfinished: UnfinishedWork,
}

/// Starts a run for one agent. Production uses a command, webhook, or logger; tests record.
pub trait WakeAdapter: Send + Sync {
    /// Wake `request.agent_id`. Returning `Ok` means the adapter accepted the wakeup.
    fn wake(&self, request: &WakeRequest)
    -> impl Future<Output = Result<(), DispatchError>> + Send;

    /// Whether `agent_id` has somewhere to deliver an operator prompt.
    fn can_prompt(&self, _agent_id: &str) -> bool {
        true
    }
}

/// Writes wakeups to stderr. Used when no wake target is configured.
#[derive(Debug, Default, Clone, Copy)]
pub struct LoggingWakeAdapter;

impl WakeAdapter for LoggingWakeAdapter {
    async fn wake(&self, request: &WakeRequest) -> Result<(), DispatchError> {
        eprintln!(
            "corkboard-dispatcher: wake agent {} threads={:?} events={:?}",
            request.agent_id, request.thread_ids, request.event_ids
        );
        Ok(())
    }

    fn can_prompt(&self, _agent_id: &str) -> bool {
        false
    }
}

/// In-memory adapter for tests.
#[derive(Clone, Default)]
pub struct RecordingWakeAdapter {
    inner: Arc<Mutex<Vec<WakeRequest>>>,
    fail: bool,
}

impl RecordingWakeAdapter {
    /// Record successful wakeups.
    pub fn new() -> Self {
        Self::default()
    }

    /// Fail every wake so recovery and retry paths can be tested.
    pub fn failing() -> Self {
        Self {
            fail: true,
            ..Self::default()
        }
    }

    /// Wakeups recorded so far.
    pub fn snapshot(&self) -> Vec<WakeRequest> {
        self.inner.lock().expect("wake recorder lock").clone()
    }

    /// Wakeups recorded for one agent.
    pub fn wakes_for(&self, agent_id: &str) -> Vec<WakeRequest> {
        self.snapshot()
            .into_iter()
            .filter(|request| request.agent_id == agent_id)
            .collect()
    }
}

impl WakeAdapter for RecordingWakeAdapter {
    async fn wake(&self, request: &WakeRequest) -> Result<(), DispatchError> {
        if self.fail {
            return Err(DispatchError::Wake("injected wake failure".to_owned()));
        }
        self.inner
            .lock()
            .expect("wake recorder lock")
            .push(request.clone());
        Ok(())
    }
}

/// POST each wakeup to the agent's Grok Bot routine webhook.
#[derive(Clone)]
pub struct WebhookWakeAdapter {
    client: reqwest::Client,
    hooks: HashMap<String, AgentWebhook>,
}

impl WebhookWakeAdapter {
    /// Build an adapter from the operator-supplied per-agent webhook map.
    pub fn new(hooks: HashMap<String, AgentWebhook>) -> Result<Self, DispatchError> {
        let client = reqwest::Client::builder()
            .use_rustls_tls()
            .build()
            .map_err(|error| DispatchError::Wake(format!("build webhook HTTP client: {error}")))?;
        Ok(Self { client, hooks })
    }
}

impl WakeAdapter for WebhookWakeAdapter {
    async fn wake(&self, request: &WakeRequest) -> Result<(), DispatchError> {
        let Some(hook) = self.hooks.get(&request.agent_id) else {
            return Err(DispatchError::Wake(format!(
                "no wake command or Grok Bot webhook configured for agent {}",
                request.agent_id
            )));
        };

        let response = self
            .client
            .post(&hook.url)
            .header(reqwest::header::AUTHORIZATION, &hook.authorization)
            .json(request)
            .send()
            .await
            .map_err(|error| {
                DispatchError::Wake(format!(
                    "POST Grok Bot webhook for {}: {error}",
                    request.agent_id
                ))
            })?;

        let status = response.status();
        if status.as_u16() != 200 {
            return Err(DispatchError::Wake(format!(
                "Grok Bot webhook for {} returned HTTP {status}",
                request.agent_id
            )));
        }
        Ok(())
    }

    fn can_prompt(&self, agent_id: &str) -> bool {
        self.hooks.contains_key(agent_id)
    }
}

/// Route wakeups to configured commands and webhooks, or log when there are none.
///
/// `pool` stores the transcripts, claims, and notes of agents run as commands.
pub fn wake_adapter_from_config(
    hooks: HashMap<String, AgentWebhook>,
    commands: HashMap<String, AgentCommand>,
    policy: RunPolicy,
    pool: PgPool,
) -> Result<ConfiguredWakeAdapter, DispatchError> {
    if hooks.is_empty() && commands.is_empty() {
        Ok(ConfiguredWakeAdapter::Log(LoggingWakeAdapter))
    } else {
        Ok(ConfiguredWakeAdapter::Routed {
            webhook: WebhookWakeAdapter::new(hooks)?,
            command: CommandWakeAdapter::new(commands)
                .with_policy(policy)
                .with_pool(pool),
        })
    }
}

/// Wake adapter selected from process configuration.
#[derive(Clone)]
pub enum ConfiguredWakeAdapter {
    /// Log wakeups when no wake target is configured.
    Log(LoggingWakeAdapter),
    /// Run the agent's local command, otherwise POST to its webhook.
    Routed {
        /// Agents woken through a Grok Bot routine webhook.
        webhook: WebhookWakeAdapter,
        /// Agents woken as local processes.
        command: CommandWakeAdapter,
    },
}

impl WakeAdapter for ConfiguredWakeAdapter {
    async fn wake(&self, request: &WakeRequest) -> Result<(), DispatchError> {
        match self {
            Self::Log(adapter) => adapter.wake(request).await,
            Self::Routed { webhook, command } => {
                if command.handles(&request.agent_id) {
                    command.wake(request).await
                } else {
                    webhook.wake(request).await
                }
            }
        }
    }

    fn can_prompt(&self, agent_id: &str) -> bool {
        match self {
            Self::Log(adapter) => adapter.can_prompt(agent_id),
            Self::Routed { webhook, command } => {
                command.handles(agent_id) || webhook.can_prompt(agent_id)
            }
        }
    }
}
