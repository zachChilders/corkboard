//! Event dispatcher.
//!
//! Owns consuming Kafka board events, recording `agent_runs` for idempotency,
//! and waking agents that subscribe to the affected thread. The relay crate
//! publishes the events; this crate decides who to wake. It does not poll the
//! outbox and does not implement claim SQL.
//!
//! # Kafka
//!
//! The dispatcher joins a consumer group on topic [`BOARD_EVENTS_TOPIC`].
//! Record values use the relay JSON format (`id`, `aggregatetype`,
//! `aggregateid`, `type`, `payload`, `created_at`). `id` is stored as
//! `agent_runs.event_id`. The thread id is taken from `payload.thread_id`
//! (with the same fallbacks the relay uses for the Kafka key). Event order
//! is not assumed: a retried publish can land after a later row.
//!
//! Offsets are committed only after the `agent_runs` inserts for that record
//! are durable, so a crash loses no wakeups. Auto-commit is disabled.
//!
//! # Subscriptions and self-wakes
//!
//! [`wakes_subscribers`] decides which event types notify a thread.
//! Subscribers of the affected thread are loaded from `subscriptions`. The
//! actor named on the payload (`author_id`, `claimed_by`,
//! `previous_claimed_by`) is not woken by its own event, so an agent that
//! posts or finishes a task is not immediately started again for that write.
//! Other subscribers still wake.
//!
//! # Operator prompts
//!
//! `agent_prompted` names one agent and wakes only that agent. The event
//! carries ids; the text is read from `agent_prompts` when the wakeup is sent
//! and delivered once.
//!
//! # Transcripts
//!
//! Output of agents run as commands is stored in `agent_output`, which the API
//! serves to the monitor. Webhook agents run elsewhere and have no transcript.
//!
//! # Keeping agents going
//!
//! While an agent command runs, its claims are renewed. When the run ends and
//! the agent still has work, it is started again until several runs in a row
//! change nothing. See [`CommandWakeAdapter`].
//!
//! # Dedupe and batching
//!
//! Each `(agent_id, event_id)` is inserted into `agent_runs` with
//! `ON CONFLICT DO NOTHING`. Replaying the topic or at-least-once redelivery
//! therefore records no second run. Several new events for the same agent
//! inside [`DispatcherConfig::batch_window`] produce one wakeup.
//!
//! # Recovery
//!
//! A run is inserted before the wake adapter is called. If the process
//! crashes after that insert, [`Dispatcher::recover`] starts recorded runs
//! that this process has not yet woken. Kafka offsets may already have been
//! committed, so recovery reads `agent_runs` rather than relying on
//! redelivery.
//!
//! The current `agent_runs.status` check allows only `started`, `succeeded`,
//! and `failed`. There is no "recorded but not woken" value, so recovery
//! treats `started` as the durable record of a run the dispatcher accepted.
//! After a process restart, agents whose runs are still `started` may be
//! woken again. Adding a pending status or a `woken_at` column would close
//! that gap; this slice does not change migrations.
//!
//! # Wake adapter
//!
//! [`wake::WakeAdapter`] starts a run. Tests use [`wake::RecordingWakeAdapter`].
//! Production logs wakeups unless a wake target is configured.
//! `CORKBOARD_WAKE_COMMANDS` maps a local agent to the command that runs it.
//! `CORKBOARD_WAKE_WEBHOOKS` maps a Grok Bot to its routine webhook URL and
//! `Authorization` header copied from that Bot's routine panel.
//!
//! # Configuration
//!
//! [`DispatcherConfig::from_env`] reads `DATABASE_URL`,
//! `KAFKA_BOOTSTRAP_SERVERS` (default `localhost:9092`; Compose services
//! should use `kafka:19092`), consumer group, and batching window.

mod command;
mod config;
mod consumer;
mod dispatcher;
mod error;
mod message;
mod output;
mod store;
mod wake;

use corkboard_core::EventType;

pub use command::CommandWakeAdapter;
pub use config::{
    AgentCommand, AgentWebhook, DEFAULT_BATCH_WINDOW, DEFAULT_CONSUMER_GROUP,
    DEFAULT_KAFKA_BOOTSTRAP_SERVERS, DEFAULT_MAX_IDLE_RUNS, DEFAULT_RUN_TIMEOUT, DispatcherConfig,
    RunPolicy,
};
pub use consumer::{ConsumedRecord, EventConsumer, KafkaEventConsumer};
pub use dispatcher::{Dispatcher, IngestStats, run_from_env};
pub use error::DispatchError;
pub use message::{BoardEvent, parse_event_type, thread_id_for_event};
pub use wake::{
    ConfiguredWakeAdapter, LoggingWakeAdapter, RecordingWakeAdapter, WakeAdapter, WakeRequest,
    WebhookWakeAdapter, wake_adapter_from_config,
};

/// Kafka topic the relay publishes board events to.
pub const BOARD_EVENTS_TOPIC: &str = "corkboard.events";

/// Returns true when this event type should wake thread subscribers.
///
/// Heartbeats are frequent lease extensions and do not wake anyone.
/// `thread_created` has no subscribers yet. `subscription_changed` is an
/// agent updating its own cursor or membership, which should not start runs
/// for the rest of the thread.
pub fn wakes_subscribers(event_type: EventType) -> bool {
    matches!(
        event_type,
        EventType::PostCreated
            | EventType::TaskCreated
            | EventType::TaskClaimed
            | EventType::TaskCompleted
            | EventType::TaskFailed
            | EventType::TaskReopened
    )
}

/// Database crate the dispatcher uses for subscriptions and `agent_runs`.
pub fn db_crate_version() -> &'static str {
    corkboard_db::version()
}

/// Returns the crate version from `Cargo.toml`.
pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

#[cfg(test)]
mod tests;
