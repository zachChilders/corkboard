//! Consume board events, record `agent_runs`, batch, wake, and recover.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use corkboard_core::{EventType, OutputKind};
use serde_json::Value;
use sqlx::PgPool;
use tokio::time::Instant;
use uuid::Uuid;

use crate::config::DispatcherConfig;
use crate::consumer::{ConsumedRecord, EventConsumer};
use crate::error::DispatchError;
use crate::message::{BoardEvent, thread_id_for_event};
use crate::store::{
    mark_prompts_delivered, record_progress, record_run, started_runs, subscribers_for_thread,
    undelivered_prompts,
};
use crate::wake::{WakeAdapter, WakeRequest};
use crate::wakes_subscribers;

/// Minimum time between `dispatcher_progress` writes.
const PROGRESS_INTERVAL: Duration = Duration::from_secs(1);

/// Outcome of ingesting one board event.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IngestStats {
    /// `agent_runs` rows inserted for this event.
    pub recorded: usize,
    /// Subscribers skipped because this `(agent_id, event_id)` already existed.
    pub duplicates: usize,
}

#[derive(Debug, Default)]
struct PendingWake {
    thread_ids: HashSet<Uuid>,
    event_ids: HashSet<Uuid>,
    first_seen: Option<Instant>,
}

/// Dispatcher bound to a pool and a wake adapter.
pub struct Dispatcher<W> {
    pool: PgPool,
    wake: W,
    batch_window: Duration,
    pending: HashMap<String, PendingWake>,
    /// Runs this process has already woken. Recovery uses this so a live
    /// process does not re-wake a run it already started. After a crash the
    /// set is empty, so recorded `started` rows are woken again.
    woken: HashSet<(String, Uuid)>,
    consumer_group: String,
    topic: String,
    last_event_id: Option<Uuid>,
    last_report: Option<Instant>,
    /// A record was committed since the last progress report.
    progressed: bool,
}

impl<W: WakeAdapter> Dispatcher<W> {
    /// Build a dispatcher from process configuration.
    pub fn new(pool: PgPool, wake: W, config: &DispatcherConfig) -> Self {
        let mut dispatcher = Self::with_batch_window(pool, wake, config.batch_window);
        dispatcher.consumer_group = config.consumer_group.clone();
        dispatcher.topic = config.kafka_topic.clone();
        dispatcher
    }

    /// Build a dispatcher with an explicit batching window.
    pub fn with_batch_window(pool: PgPool, wake: W, batch_window: Duration) -> Self {
        Self {
            pool,
            wake,
            batch_window,
            pending: HashMap::new(),
            woken: HashSet::new(),
            consumer_group: crate::DEFAULT_CONSUMER_GROUP.to_owned(),
            topic: crate::BOARD_EVENTS_TOPIC.to_owned(),
            last_event_id: None,
            last_report: None,
            progressed: false,
        }
    }

    /// Record subscribers for `event` and queue wakeups. Does not wake yet.
    ///
    /// Event order is ignored: each event independently selects current
    /// subscribers and inserts `agent_runs`. Replaying the same `event.id`
    /// inserts nothing and queues nothing.
    pub async fn ingest(
        &mut self,
        event: &BoardEvent,
        kafka_key: Option<&str>,
    ) -> Result<IngestStats, DispatchError> {
        let Some(event_type) = event.parsed_type() else {
            return Ok(IngestStats::default());
        };
        if event_type == EventType::AgentPrompted {
            return self.ingest_prompt(event).await;
        }
        if !wakes_subscribers(event_type) {
            return Ok(IngestStats::default());
        }
        let Some(thread_id) = thread_id_for_event(event, kafka_key) else {
            eprintln!(
                "corkboard-dispatcher: skipping event {} with no thread id",
                event.id
            );
            return Ok(IngestStats::default());
        };

        let actor = event.actor_id();
        let subscribers = subscribers_for_thread(&self.pool, thread_id).await?;
        let mut stats = IngestStats::default();

        for agent_id in subscribers {
            if actor.is_some_and(|actor_id| actor_id == agent_id) {
                continue;
            }
            if record_run(&self.pool, &agent_id, event.id).await? {
                stats.recorded += 1;
                self.queue_wake(&agent_id, thread_id, event.id);
            } else {
                stats.duplicates += 1;
            }
        }

        Ok(stats)
    }

    /// Queue a wakeup for the one agent an operator prompted.
    ///
    /// Anyone holding the operator credential can prompt any registered agent.
    /// One with no wake target gets a note in its transcript instead of the
    /// wake failure that would stop the dispatcher.
    async fn ingest_prompt(&mut self, event: &BoardEvent) -> Result<IngestStats, DispatchError> {
        let mut stats = IngestStats::default();
        let Some(agent_id) = event.payload.get("agent_id").and_then(Value::as_str) else {
            eprintln!(
                "corkboard-dispatcher: skipping prompt {} with no agent id",
                event.id
            );
            return Ok(stats);
        };
        if !self.wake.can_prompt(agent_id) {
            let mut tx = self.pool.begin().await?;
            corkboard_db::append_agent_output(
                &mut tx,
                agent_id,
                OutputKind::Status.as_str(),
                "prompt not delivered: the dispatcher has no wake command or webhook for this agent",
            )
            .await?;
            tx.commit().await?;
            return Ok(stats);
        }
        if record_run(&self.pool, agent_id, event.id).await? {
            stats.recorded += 1;
            self.queue_wake(agent_id, Uuid::nil(), event.id);
        } else {
            stats.duplicates += 1;
        }
        Ok(stats)
    }

    /// Attach undelivered prompts, wake the agent, and mark them delivered.
    async fn deliver(&self, request: &mut WakeRequest) -> Result<(), DispatchError> {
        let prompts = undelivered_prompts(&self.pool, &request.event_ids).await?;
        let (ids, bodies): (Vec<Uuid>, Vec<String>) = prompts.into_iter().unzip();
        request.prompts = bodies;
        self.wake.wake(request).await?;
        if !ids.is_empty() {
            mark_prompts_delivered(&self.pool, &ids).await?;
        }
        Ok(())
    }

    /// Wake agents whose batch window has elapsed.
    pub async fn flush_due(&mut self) -> Result<usize, DispatchError> {
        self.flush_due_at(Instant::now()).await
    }

    /// Wake every queued agent, ignoring the batch window.
    pub async fn flush_all(&mut self) -> Result<usize, DispatchError> {
        let agents: Vec<String> = self.pending.keys().cloned().collect();
        self.flush_agents(agents).await
    }

    /// Start runs that were recorded (`agent_runs.status = 'started'`) but
    /// not woken by this process.
    ///
    /// Call this on startup. A crash after the insert and before the wake
    /// leaves `started` rows and an empty in-memory queue; this pass starts
    /// those runs. Because the schema has no "recorded but not woken"
    /// status, a process restart also re-wakes agents whose runs are still
    /// `started` from earlier successful wakes.
    pub async fn recover(&mut self) -> Result<usize, DispatchError> {
        let rows = started_runs(&self.pool).await?;
        for (agent_id, event_id) in rows {
            if self.woken.contains(&(agent_id.clone(), event_id)) {
                continue;
            }
            self.queue_wake(&agent_id, Uuid::nil(), event_id);
        }
        self.flush_all().await
    }

    /// Consume until Ctrl-C. Offsets are committed only after `agent_runs`
    /// writes for that record are durable.
    pub async fn run<C: EventConsumer>(&mut self, consumer: &mut C) -> Result<(), DispatchError> {
        self.recover().await?;
        self.report_progress(consumer).await;
        loop {
            tokio::select! {
                received = consumer.recv() => {
                    match received? {
                        Some(record) => self.handle_record(consumer, record).await?,
                        None => {
                            self.flush_due().await?;
                            self.report_progress(consumer).await;
                        }
                    }
                }
                _ = tokio::time::sleep(self.next_flush_wait()) => {
                    self.flush_due().await?;
                    self.report_progress(consumer).await;
                }
                _ = tokio::signal::ctrl_c() => {
                    eprintln!("corkboard-dispatcher: shutting down");
                    self.flush_all().await?;
                    return Ok(());
                }
            }
        }
    }

    /// Ingest one consumed record, then commit its offset.
    ///
    /// The offset is committed only after [`Self::ingest`] returns, which is
    /// after the `agent_runs` inserts for that record are durable. Wakeups
    /// may still be sitting in the batch window; recovery covers a crash
    /// after the commit and before the wake.
    pub async fn process_consumed<C: EventConsumer>(
        &mut self,
        consumer: &mut C,
        record: ConsumedRecord,
    ) -> Result<(), DispatchError> {
        self.ingest(&record.event, record.key.as_deref()).await?;
        consumer.commit(&record).await?;
        self.last_event_id = Some(record.event.id);
        self.progressed = true;
        self.flush_due().await?;
        self.report_progress(consumer).await;
        Ok(())
    }

    /// Write heartbeat and lag for `GET /v1/ops`. Failures are logged so a
    /// metrics write cannot stop wakeups. Runs at most once per
    /// [`PROGRESS_INTERVAL`] so lag reads do not slow down each record.
    async fn report_progress<C: EventConsumer>(&mut self, consumer: &mut C) {
        if self
            .last_report
            .is_some_and(|at| at.elapsed() < PROGRESS_INTERVAL)
        {
            return;
        }
        let lag_messages = match consumer.lag_messages().await {
            Ok(lag) => lag,
            Err(error) => {
                eprintln!("corkboard-dispatcher: lag read failed: {error}");
                None
            }
        };
        if let Err(error) = record_progress(
            &self.pool,
            &self.consumer_group,
            &self.topic,
            self.last_event_id,
            lag_messages,
            self.progressed,
        )
        .await
        {
            eprintln!("corkboard-dispatcher: progress update failed: {error}");
        } else {
            self.progressed = false;
        }
        self.last_report = Some(Instant::now());
    }

    async fn handle_record<C: EventConsumer>(
        &mut self,
        consumer: &mut C,
        record: ConsumedRecord,
    ) -> Result<(), DispatchError> {
        self.process_consumed(consumer, record).await
    }

    async fn flush_due_at(&mut self, now: Instant) -> Result<usize, DispatchError> {
        let due: Vec<String> = self
            .pending
            .iter()
            .filter(|(_, pending)| match pending.first_seen {
                Some(first_seen) => now.saturating_duration_since(first_seen) >= self.batch_window,
                None => true,
            })
            .map(|(agent_id, _)| agent_id.clone())
            .collect();
        self.flush_agents(due).await
    }

    async fn flush_agents(&mut self, agents: Vec<String>) -> Result<usize, DispatchError> {
        let mut woken = 0;
        for agent_id in agents {
            let Some(pending) = self.pending.remove(&agent_id) else {
                continue;
            };
            if pending.event_ids.is_empty() {
                continue;
            }
            let mut thread_ids: Vec<Uuid> = pending
                .thread_ids
                .into_iter()
                .filter(|thread_id| !thread_id.is_nil())
                .collect();
            thread_ids.sort();
            let mut event_ids: Vec<Uuid> = pending.event_ids.into_iter().collect();
            event_ids.sort();
            let mut request = WakeRequest {
                agent_id: agent_id.clone(),
                thread_ids,
                event_ids: event_ids.clone(),
                prompts: Vec::new(),
                unfinished: Default::default(),
            };
            match self.deliver(&mut request).await {
                Ok(()) => {
                    for event_id in event_ids {
                        self.woken.insert((agent_id.clone(), event_id));
                    }
                    woken += 1;
                }
                Err(error) => {
                    self.pending
                        .insert(agent_id, pending_from_request(&request));
                    return Err(error);
                }
            }
        }
        Ok(woken)
    }

    fn queue_wake(&mut self, agent_id: &str, thread_id: Uuid, event_id: Uuid) {
        let pending = self.pending.entry(agent_id.to_owned()).or_default();
        if pending.first_seen.is_none() {
            pending.first_seen = Some(Instant::now());
        }
        if !thread_id.is_nil() {
            pending.thread_ids.insert(thread_id);
        }
        pending.event_ids.insert(event_id);
    }

    fn next_flush_wait(&self) -> Duration {
        let now = Instant::now();
        self.pending
            .values()
            .filter_map(|pending| pending.first_seen)
            .map(|first_seen| {
                self.batch_window
                    .saturating_sub(now.saturating_duration_since(first_seen))
            })
            .min()
            .unwrap_or(Duration::from_millis(250))
    }
}

fn pending_from_request(request: &WakeRequest) -> PendingWake {
    PendingWake {
        thread_ids: request.thread_ids.iter().copied().collect(),
        event_ids: request.event_ids.iter().copied().collect(),
        first_seen: Some(Instant::now()),
    }
}

/// Connect, migrate, and run the dispatcher until Ctrl-C.
pub async fn run_from_env() -> Result<(), DispatchError> {
    let config = DispatcherConfig::from_env()?;
    let pool = corkboard_db::connect(&config.database_url)
        .await
        .map_err(DispatchError::Database)?;
    corkboard_db::migrate(&pool)
        .await
        .map_err(|error| DispatchError::Config(format!("apply migrations: {error}")))?;
    let wake = crate::wake::wake_adapter_from_config(
        config.wake_webhooks.clone(),
        config.wake_commands.clone(),
        config.run_policy,
        pool.clone(),
    )?;
    let mut consumer = crate::consumer::KafkaEventConsumer::connect(
        &config.kafka_bootstrap_servers,
        &config.consumer_group,
        &config.kafka_topic,
    )?;
    eprintln!(
        "corkboard-dispatcher consuming {} as group {} via {}",
        config.kafka_topic, config.consumer_group, config.kafka_bootstrap_servers
    );
    Dispatcher::new(pool, wake, &config)
        .run(&mut consumer)
        .await
}
