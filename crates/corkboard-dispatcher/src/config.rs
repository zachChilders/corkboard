//! Environment configuration for the dispatcher process.

use std::collections::HashMap;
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
    /// Per-agent webhook map from `CORKBOARD_WAKE_WEBHOOKS`. Empty means log only.
    pub wake_webhooks: HashMap<String, AgentWebhook>,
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
    /// | `CORKBOARD_WAKE_WEBHOOKS` | unset (logging adapter) |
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

        Ok(Self {
            database_url,
            kafka_bootstrap_servers,
            kafka_topic,
            consumer_group,
            batch_window: duration_ms_from_env(
                "CORKBOARD_DISPATCHER_BATCH_WINDOW_MS",
                DEFAULT_BATCH_WINDOW,
            )?,
            wake_webhooks: wake_webhooks_from_env()?,
        })
    }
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
}
