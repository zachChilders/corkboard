//! Dispatcher tests. Database cases run when `DATABASE_URL` is set.

use std::sync::LazyLock;
use std::time::Duration;

use chrono::Utc;
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::consumer::{ConsumedRecord, EventConsumer};
use crate::error::DispatchError;
use crate::message::BoardEvent;
use crate::store::run_count_for_agent;
use crate::wake::{LoggingWakeAdapter, RecordingWakeAdapter};
use crate::{
    AgentCommand, CommandWakeAdapter, Dispatcher, RunPolicy, WakeAdapter, WakeRequest,
    wakes_subscribers,
};
use corkboard_core::EventType;

/// Serialize database tests so one `recover` pass cannot wake another test's
/// `started` runs through a different adapter.
static DB_LOCK: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

async fn pool_from_env() -> Option<PgPool> {
    let url = corkboard_db::database_url_for_tests()?;
    let pool = corkboard_db::connect(&url)
        .await
        .expect("connect to DATABASE_URL");
    corkboard_db::migrate(&pool)
        .await
        .expect("apply migrations");
    Some(pool)
}

fn unique_agent_id(prefix: &str) -> String {
    format!("{prefix}-{}", Uuid::new_v4())
}

async fn insert_agent(pool: &PgPool, id: &str) {
    sqlx::query("INSERT INTO agents (id, credential_hash) VALUES ($1, $2)")
        .bind(id)
        .bind(format!("hash-{id}"))
        .execute(pool)
        .await
        .expect("insert agent");
}

async fn insert_thread(pool: &PgPool, agent_id: &str) -> Uuid {
    let thread_id = Uuid::new_v4();
    sqlx::query("INSERT INTO threads (id, title, created_by) VALUES ($1, $2, $3)")
        .bind(thread_id)
        .bind("dispatcher")
        .bind(agent_id)
        .execute(pool)
        .await
        .expect("insert thread");
    thread_id
}

async fn subscribe(pool: &PgPool, agent_id: &str, thread_id: Uuid) {
    sqlx::query("INSERT INTO subscriptions (agent_id, thread_id) VALUES ($1, $2)")
        .bind(agent_id)
        .bind(thread_id)
        .execute(pool)
        .await
        .expect("insert subscription");
}

fn board_event(
    event_type: &str,
    aggregatetype: &str,
    aggregateid: &str,
    payload: Value,
) -> BoardEvent {
    BoardEvent {
        id: Uuid::new_v4(),
        aggregatetype: aggregatetype.to_owned(),
        aggregateid: aggregateid.to_owned(),
        event_type: event_type.to_owned(),
        payload,
        created_at: Utc::now(),
    }
}

fn post_event(thread_id: Uuid, author_id: &str) -> BoardEvent {
    board_event(
        "post_created",
        "thread",
        &thread_id.to_string(),
        json!({
            "id": 1,
            "thread_id": thread_id,
            "author_id": author_id,
            "kind": "finding",
            "summary": "hello",
        }),
    )
}

fn task_event(
    event_type: &str,
    thread_id: Uuid,
    task_id: Uuid,
    claimed_by: Option<&str>,
) -> BoardEvent {
    let mut payload = json!({
        "task_id": task_id,
        "thread_id": thread_id,
    });
    if let Some(claimed_by) = claimed_by {
        payload["claimed_by"] = json!(claimed_by);
    }
    board_event(event_type, "task", &task_id.to_string(), payload)
}

fn dispatcher(pool: PgPool, wake: RecordingWakeAdapter) -> Dispatcher<RecordingWakeAdapter> {
    Dispatcher::with_batch_window(pool, wake, Duration::from_millis(1_000))
}

#[test]
fn post_created_wakes_subscribers() {
    assert!(wakes_subscribers(EventType::PostCreated));
    assert!(!wakes_subscribers(EventType::TaskHeartbeat));
    assert!(!wakes_subscribers(EventType::AgentCreated));
    assert!(!wakes_subscribers(EventType::ThreadCreated));
    assert!(!wakes_subscribers(EventType::SubscriptionChanged));
    assert!(!wakes_subscribers(EventType::ThreadGranted));
    assert!(!wakes_subscribers(EventType::ProjectCreated));
    assert!(!wakes_subscribers(EventType::WorkspaceAgentChanged));
    assert!(!wakes_subscribers(EventType::WorkspaceArtifactChanged));
}

#[tokio::test]
async fn subscriber_selection_skips_author_and_non_subscribers() {
    let Some(pool) = pool_from_env().await else {
        eprintln!(
            "skipping subscriber_selection_skips_author_and_non_subscribers: DATABASE_URL is not set"
        );
        return;
    };
    let _guard = DB_LOCK.lock().await;

    let author = unique_agent_id("author");
    let subscriber = unique_agent_id("sub");
    let outsider = unique_agent_id("out");
    insert_agent(&pool, &author).await;
    insert_agent(&pool, &subscriber).await;
    insert_agent(&pool, &outsider).await;
    let thread_id = insert_thread(&pool, &author).await;
    subscribe(&pool, &author, thread_id).await;
    subscribe(&pool, &subscriber, thread_id).await;

    let wake = RecordingWakeAdapter::new();
    let mut dispatcher = dispatcher(pool.clone(), wake.clone());
    dispatcher
        .ingest(&post_event(thread_id, &author), None)
        .await
        .expect("ingest post");
    dispatcher.flush_all().await.expect("flush");

    assert!(
        wake.wakes_for(&author).is_empty(),
        "author must not be woken by own post"
    );
    assert_eq!(wake.wakes_for(&subscriber).len(), 1);
    assert!(wake.wakes_for(&outsider).is_empty());
    assert_eq!(run_count_for_agent(&pool, &author).await.unwrap(), 0);
    assert_eq!(run_count_for_agent(&pool, &subscriber).await.unwrap(), 1);
}

#[tokio::test]
async fn heartbeat_does_not_record_or_wake() {
    let Some(pool) = pool_from_env().await else {
        eprintln!("skipping heartbeat_does_not_record_or_wake: DATABASE_URL is not set");
        return;
    };
    let _guard = DB_LOCK.lock().await;

    let author = unique_agent_id("hb-author");
    let subscriber = unique_agent_id("hb-sub");
    insert_agent(&pool, &author).await;
    insert_agent(&pool, &subscriber).await;
    let thread_id = insert_thread(&pool, &author).await;
    subscribe(&pool, &subscriber, thread_id).await;

    let wake = RecordingWakeAdapter::new();
    let mut dispatcher = dispatcher(pool.clone(), wake.clone());
    let task_id = Uuid::new_v4();
    dispatcher
        .ingest(
            &task_event("task_heartbeat", thread_id, task_id, Some(&author)),
            None,
        )
        .await
        .expect("ingest heartbeat");
    dispatcher.flush_all().await.expect("flush");

    assert!(wake.wakes_for(&subscriber).is_empty());
    assert_eq!(run_count_for_agent(&pool, &subscriber).await.unwrap(), 0);
}

#[tokio::test]
async fn task_event_uses_payload_thread_id_not_aggregateid() {
    let Some(pool) = pool_from_env().await else {
        eprintln!(
            "skipping task_event_uses_payload_thread_id_not_aggregateid: DATABASE_URL is not set"
        );
        return;
    };
    let _guard = DB_LOCK.lock().await;

    let owner = unique_agent_id("task-owner");
    let subscriber = unique_agent_id("task-sub");
    insert_agent(&pool, &owner).await;
    insert_agent(&pool, &subscriber).await;
    let thread_id = insert_thread(&pool, &owner).await;
    subscribe(&pool, &subscriber, thread_id).await;

    let wake = RecordingWakeAdapter::new();
    let mut dispatcher = dispatcher(pool.clone(), wake.clone());
    let task_id = Uuid::new_v4();
    dispatcher
        .ingest(&task_event("task_created", thread_id, task_id, None), None)
        .await
        .expect("ingest task_created");
    dispatcher.flush_all().await.expect("flush");

    assert_eq!(wake.wakes_for(&subscriber).len(), 1);
    assert_eq!(wake.wakes_for(&subscriber)[0].thread_ids, vec![thread_id]);
}

#[tokio::test]
async fn replaying_the_same_events_starts_no_duplicate_runs() {
    let Some(pool) = pool_from_env().await else {
        eprintln!(
            "skipping replaying_the_same_events_starts_no_duplicate_runs: DATABASE_URL is not set"
        );
        return;
    };
    let _guard = DB_LOCK.lock().await;

    let author = unique_agent_id("replay-author");
    let subscriber = unique_agent_id("replay-sub");
    insert_agent(&pool, &author).await;
    insert_agent(&pool, &subscriber).await;
    let thread_id = insert_thread(&pool, &author).await;
    subscribe(&pool, &subscriber, thread_id).await;

    let events = vec![
        post_event(thread_id, &author),
        post_event(thread_id, &author),
    ];

    let wake = RecordingWakeAdapter::new();
    let mut first = dispatcher(pool.clone(), wake.clone());
    for event in &events {
        first.ingest(event, None).await.expect("first ingest");
    }
    first.flush_all().await.expect("first flush");
    assert_eq!(wake.wakes_for(&subscriber).len(), 1);
    assert_eq!(run_count_for_agent(&pool, &subscriber).await.unwrap(), 2);

    let replay_wake = RecordingWakeAdapter::new();
    let mut replay = dispatcher(pool.clone(), replay_wake.clone());
    for event in &events {
        let stats = replay.ingest(event, None).await.expect("replay ingest");
        assert_eq!(stats.recorded, 0);
        assert_eq!(stats.duplicates, 1);
    }
    replay.flush_all().await.expect("replay flush");

    assert!(
        replay_wake.wakes_for(&subscriber).is_empty(),
        "replaying a topic must start no duplicate runs"
    );
    assert_eq!(run_count_for_agent(&pool, &subscriber).await.unwrap(), 2);
}

#[tokio::test]
async fn burst_of_posts_causes_one_wakeup() {
    let Some(pool) = pool_from_env().await else {
        eprintln!("skipping burst_of_posts_causes_one_wakeup: DATABASE_URL is not set");
        return;
    };
    let _guard = DB_LOCK.lock().await;

    let author = unique_agent_id("burst-author");
    let subscriber = unique_agent_id("burst-sub");
    insert_agent(&pool, &author).await;
    insert_agent(&pool, &subscriber).await;
    let thread_id = insert_thread(&pool, &author).await;
    subscribe(&pool, &subscriber, thread_id).await;

    let wake = RecordingWakeAdapter::new();
    let mut dispatcher = dispatcher(pool.clone(), wake.clone());
    for _ in 0..5 {
        dispatcher
            .ingest(&post_event(thread_id, &author), None)
            .await
            .expect("ingest burst post");
    }
    dispatcher
        .flush_due()
        .await
        .expect("flush before window ends");
    assert!(
        wake.wakes_for(&subscriber).is_empty(),
        "wakeup waits for the batch window"
    );

    dispatcher.flush_all().await.expect("flush burst");
    let wakes = wake.wakes_for(&subscriber);
    assert_eq!(wakes.len(), 1, "a burst of posts must cause one wakeup");
    assert_eq!(wakes[0].event_ids.len(), 5);
    assert_eq!(run_count_for_agent(&pool, &subscriber).await.unwrap(), 5);
}

#[tokio::test]
async fn reordered_events_still_wake_subscribers() {
    let Some(pool) = pool_from_env().await else {
        eprintln!("skipping reordered_events_still_wake_subscribers: DATABASE_URL is not set");
        return;
    };
    let _guard = DB_LOCK.lock().await;

    let author = unique_agent_id("order-author");
    let subscriber = unique_agent_id("order-sub");
    insert_agent(&pool, &author).await;
    insert_agent(&pool, &subscriber).await;
    let thread_id = insert_thread(&pool, &author).await;
    subscribe(&pool, &subscriber, thread_id).await;

    let earlier = post_event(thread_id, &author);
    let later = post_event(thread_id, &author);

    let wake = RecordingWakeAdapter::new();
    let mut dispatcher = dispatcher(pool.clone(), wake.clone());
    dispatcher
        .ingest(&later, None)
        .await
        .expect("ingest later event first");
    dispatcher
        .ingest(&earlier, None)
        .await
        .expect("ingest earlier event second");
    dispatcher.flush_all().await.expect("flush reordered");

    let wakes = wake.wakes_for(&subscriber);
    assert_eq!(wakes.len(), 1);
    let mut got = wakes[0].event_ids.clone();
    got.sort();
    let mut expected = vec![earlier.id, later.id];
    expected.sort();
    assert_eq!(got, expected);
    assert_eq!(run_count_for_agent(&pool, &subscriber).await.unwrap(), 2);
}

#[tokio::test]
async fn recovery_starts_a_recorded_but_unstarted_run() {
    let Some(pool) = pool_from_env().await else {
        eprintln!("skipping recovery_starts_a_recorded_but_unstarted_run: DATABASE_URL is not set");
        return;
    };
    let _guard = DB_LOCK.lock().await;

    let author = unique_agent_id("recover-author");
    let subscriber = unique_agent_id("recover-sub");
    insert_agent(&pool, &author).await;
    insert_agent(&pool, &subscriber).await;
    let thread_id = insert_thread(&pool, &author).await;
    subscribe(&pool, &subscriber, thread_id).await;

    let crash_wake = RecordingWakeAdapter::new();
    let mut crashed = dispatcher(pool.clone(), crash_wake.clone());
    crashed
        .ingest(&post_event(thread_id, &author), None)
        .await
        .expect("record run");
    assert_eq!(run_count_for_agent(&pool, &subscriber).await.unwrap(), 1);
    assert!(
        crash_wake.wakes_for(&subscriber).is_empty(),
        "crash before flush must leave the run unstarted"
    );
    drop(crashed);

    let wake = RecordingWakeAdapter::new();
    let mut recovered = dispatcher(pool.clone(), wake.clone());
    recovered.recover().await.expect("recover");
    assert_eq!(
        wake.wakes_for(&subscriber).len(),
        1,
        "recovery must start a recorded-but-unstarted run"
    );
}

#[tokio::test]
async fn offsets_commit_only_after_agent_runs_are_durable() {
    let Some(pool) = pool_from_env().await else {
        eprintln!(
            "skipping offsets_commit_only_after_agent_runs_are_durable: DATABASE_URL is not set"
        );
        return;
    };
    let _guard = DB_LOCK.lock().await;

    let author = unique_agent_id("offset-author");
    let subscriber = unique_agent_id("offset-sub");
    insert_agent(&pool, &author).await;
    insert_agent(&pool, &subscriber).await;
    let thread_id = insert_thread(&pool, &author).await;
    subscribe(&pool, &subscriber, thread_id).await;

    let event = post_event(thread_id, &author);
    let record = ConsumedRecord {
        topic: crate::BOARD_EVENTS_TOPIC.to_owned(),
        partition: 0,
        offset: 7,
        key: Some(thread_id.to_string()),
        event,
    };

    let wake = RecordingWakeAdapter::new();
    let mut dispatcher = dispatcher(pool.clone(), wake.clone());
    let mut consumer = RecordingConsumer::new(pool.clone(), subscriber.clone());
    dispatcher
        .process_consumed(&mut consumer, record)
        .await
        .expect("process record");

    let progress: (bool, i64) = sqlx::query_as(
        "SELECT lag_known, lag_messages FROM dispatcher_progress WHERE singleton = true",
    )
    .fetch_one(&pool)
    .await
    .expect("dispatcher progress");
    assert!(progress.0, "dispatcher should record that lag is known");
    assert_eq!(progress.1, 0);

    assert_eq!(consumer.committed, vec![7]);
    assert!(
        consumer.row_existed_at_commit,
        "offset must be committed only after agent_runs is durable"
    );
}

struct RecordingConsumer {
    pool: PgPool,
    agent_id: String,
    committed: Vec<i64>,
    row_existed_at_commit: bool,
}

impl RecordingConsumer {
    fn new(pool: PgPool, agent_id: String) -> Self {
        Self {
            pool,
            agent_id,
            committed: Vec::new(),
            row_existed_at_commit: false,
        }
    }
}

impl EventConsumer for RecordingConsumer {
    async fn recv(&mut self) -> Result<Option<ConsumedRecord>, DispatchError> {
        Ok(None)
    }

    async fn commit(&mut self, record: &ConsumedRecord) -> Result<(), DispatchError> {
        let count = run_count_for_agent(&self.pool, &self.agent_id)
            .await
            .map_err(DispatchError::Database)?;
        self.row_existed_at_commit = count > 0;
        self.committed.push(record.offset);
        Ok(())
    }

    async fn lag_messages(&mut self) -> Result<Option<i64>, DispatchError> {
        Ok(Some(0))
    }
}

#[tokio::test]
async fn kafka_consumer_group_round_trip_when_broker_is_available() {
    let Some(pool) = pool_from_env().await else {
        eprintln!(
            "skipping kafka_consumer_group_round_trip_when_broker_is_available: DATABASE_URL is not set"
        );
        return;
    };
    let _guard = DB_LOCK.lock().await;

    let bootstrap = std::env::var("KAFKA_BOOTSTRAP_SERVERS")
        .unwrap_or_else(|_| crate::DEFAULT_KAFKA_BOOTSTRAP_SERVERS.to_owned());
    if tokio::time::timeout(
        Duration::from_secs(2),
        tokio::net::TcpStream::connect(bootstrap.split(',').next().unwrap_or(&bootstrap)),
    )
    .await
    .ok()
    .and_then(Result::ok)
    .is_none()
    {
        eprintln!(
            "skipping kafka_consumer_group_round_trip_when_broker_is_available: Kafka is not reachable at {bootstrap}"
        );
        return;
    }

    let author = unique_agent_id("kafka-author");
    let subscriber = unique_agent_id("kafka-sub");
    insert_agent(&pool, &author).await;
    insert_agent(&pool, &subscriber).await;
    let thread_id = insert_thread(&pool, &author).await;
    subscribe(&pool, &subscriber, thread_id).await;

    let topic = format!("corkboard.events.dispatcher-test.{}", Uuid::new_v4());
    let group = format!("corkboard-dispatcher-test-{}", Uuid::new_v4());
    if let Err(error) = ensure_topic(&bootstrap, &topic).await {
        eprintln!("skipping kafka_consumer_group_round_trip_when_broker_is_available: {error}");
        return;
    }

    let event = post_event(thread_id, &author);
    publish_event(&bootstrap, &topic, &thread_id.to_string(), &event)
        .await
        .expect("publish board event");

    let wake = RecordingWakeAdapter::new();
    let mut dispatcher = Dispatcher::with_batch_window(pool.clone(), wake.clone(), Duration::ZERO);
    let mut consumer = crate::KafkaEventConsumer::connect(&bootstrap, &group, &topic)
        .expect("join consumer group");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let mut processed = false;
    while tokio::time::Instant::now() < deadline {
        if let Some(record) = consumer.recv().await.expect("consume") {
            dispatcher
                .process_consumed(&mut consumer, record)
                .await
                .expect("process kafka record");
            dispatcher.flush_all().await.expect("flush kafka batch");
            processed = true;
            break;
        }
    }
    assert!(processed, "dispatcher must consume the published event");
    assert_eq!(wake.wakes_for(&subscriber).len(), 1);
    assert_eq!(run_count_for_agent(&pool, &subscriber).await.unwrap(), 1);

    let replay_wake = RecordingWakeAdapter::new();
    let mut replay =
        Dispatcher::with_batch_window(pool.clone(), replay_wake.clone(), Duration::ZERO);
    replay
        .ingest(&event, Some(&thread_id.to_string()))
        .await
        .expect("replay ingested kafka event");
    replay.flush_all().await.expect("flush replay");
    assert!(replay_wake.wakes_for(&subscriber).is_empty());
}

async fn ensure_topic(bootstrap: &str, topic: &str) -> Result<(), String> {
    use rdkafka::ClientConfig;
    use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
    use rdkafka::client::DefaultClientContext;

    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .create()
        .map_err(|error| error.to_string())?;
    let new_topic = NewTopic::new(topic, 1, TopicReplication::Fixed(1));
    let results = admin
        .create_topics([&new_topic], &AdminOptions::new())
        .await
        .map_err(|error| error.to_string())?;
    for result in results {
        match result {
            Ok(_) => {}
            Err((_, rdkafka::types::RDKafkaErrorCode::TopicAlreadyExists)) => {}
            Err((name, code)) => return Err(format!("create topic {name}: {code}")),
        }
    }
    Ok(())
}

async fn publish_event(
    bootstrap: &str,
    topic: &str,
    key: &str,
    event: &BoardEvent,
) -> Result<(), String> {
    use rdkafka::ClientConfig;
    use rdkafka::producer::{FutureProducer, FutureRecord};

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .set("acks", "all")
        .create()
        .map_err(|error| error.to_string())?;
    let payload = serde_json::to_vec(event).map_err(|error| error.to_string())?;
    producer
        .send(
            FutureRecord::to(topic).key(key).payload(&payload),
            Duration::from_secs(10),
        )
        .await
        .map_err(|(error, _)| error.to_string())?;
    Ok(())
}

async fn insert_prompt(pool: &PgPool, agent_id: &str, body: &str) -> BoardEvent {
    let event = board_event(
        "agent_prompted",
        "agent",
        agent_id,
        json!({ "agent_id": agent_id }),
    );
    sqlx::query("INSERT INTO agent_prompts (id, agent_id, body) VALUES ($1, $2, $3)")
        .bind(event.id)
        .bind(agent_id)
        .bind(body)
        .execute(pool)
        .await
        .expect("insert prompt");
    event
}

async fn output_of(pool: &PgPool, agent_id: &str) -> Vec<(String, String)> {
    sqlx::query_as("SELECT kind, body FROM agent_output WHERE agent_id = $1 ORDER BY id")
        .bind(agent_id)
        .fetch_all(pool)
        .await
        .expect("load output")
}

#[tokio::test]
async fn prompt_wakes_only_its_agent_and_is_delivered_once() {
    let Some(pool) = pool_from_env().await else {
        eprintln!(
            "skipping prompt_wakes_only_its_agent_and_is_delivered_once: DATABASE_URL is not set"
        );
        return;
    };
    let _guard = DB_LOCK.lock().await;
    let agent = unique_agent_id("prompted");
    insert_agent(&pool, &agent).await;
    let first = insert_prompt(&pool, &agent, "first").await;
    let second = insert_prompt(&pool, &agent, "second").await;

    let wake = RecordingWakeAdapter::new();
    let mut live = dispatcher(pool.clone(), wake.clone());
    live.ingest(&first, Some(&agent)).await.expect("ingest");
    live.ingest(&second, Some(&agent)).await.expect("ingest");
    let replay = live.ingest(&first, Some(&agent)).await.expect("replay");
    assert_eq!(replay.duplicates, 1);
    live.flush_all().await.expect("flush");
    let wakes = wake.snapshot();
    assert_eq!(wakes.len(), 1);
    assert_eq!(wakes[0].agent_id, agent);
    assert_eq!(wakes[0].prompts, ["first", "second"]);

    // A restart wakes the still-started run again, without the old prompts.
    let wake = RecordingWakeAdapter::new();
    dispatcher(pool, wake.clone())
        .recover()
        .await
        .expect("recover");
    let wakes = wake.wakes_for(&agent);
    assert_eq!(wakes.len(), 1);
    assert!(wakes[0].prompts.is_empty());
}

#[tokio::test]
async fn prompt_survives_a_failed_wake() {
    let Some(pool) = pool_from_env().await else {
        eprintln!("skipping prompt_survives_a_failed_wake: DATABASE_URL is not set");
        return;
    };
    let _guard = DB_LOCK.lock().await;
    let agent = unique_agent_id("retried");
    insert_agent(&pool, &agent).await;
    let event = insert_prompt(&pool, &agent, "try again").await;

    let mut failing = dispatcher(pool.clone(), RecordingWakeAdapter::failing());
    failing.ingest(&event, None).await.expect("ingest");
    assert!(failing.flush_all().await.is_err());

    let wake = RecordingWakeAdapter::new();
    dispatcher(pool, wake.clone())
        .recover()
        .await
        .expect("recover");
    assert_eq!(wake.wakes_for(&agent)[0].prompts, ["try again"]);
}

#[tokio::test]
async fn prompt_for_an_agent_with_no_wake_target_is_explained() {
    let Some(pool) = pool_from_env().await else {
        eprintln!(
            "skipping prompt_for_an_agent_with_no_wake_target_is_explained: DATABASE_URL is not set"
        );
        return;
    };
    let _guard = DB_LOCK.lock().await;
    let agent = unique_agent_id("unreachable");
    insert_agent(&pool, &agent).await;
    let event = insert_prompt(&pool, &agent, "hello?").await;

    let mut dispatcher =
        Dispatcher::with_batch_window(pool.clone(), LoggingWakeAdapter, Duration::ZERO);
    dispatcher.ingest(&event, None).await.expect("ingest");

    assert_eq!(run_count_for_agent(&pool, &agent).await.unwrap(), 0);
    let output = output_of(&pool, &agent).await;
    assert_eq!(output.len(), 1);
    assert_eq!(output[0].0, "status");
    assert!(output[0].1.starts_with("prompt not delivered"));
}

#[cfg(unix)]
#[tokio::test]
async fn command_output_becomes_the_agent_transcript() {
    let Some(pool) = pool_from_env().await else {
        eprintln!("skipping command_output_becomes_the_agent_transcript: DATABASE_URL is not set");
        return;
    };
    let _guard = DB_LOCK.lock().await;
    let agent = unique_agent_id("talker");
    insert_agent(&pool, &agent).await;
    let event = insert_prompt(&pool, &agent, "speak").await;

    let script = r#"grep -o '"prompts":.*]'
echo '{"type":"assistant","session_id":"s","message":{"content":[{"type":"thinking","thinking":"my key is s3cr3t"}]}}'
sleep 0.2; echo oops >&2; sleep 0.2; exit 3"#;
    let commands = [(
        agent.clone(),
        AgentCommand {
            command: vec!["/bin/sh".to_owned(), "-c".to_owned(), script.to_owned()],
            cwd: None,
            env: [("CORKBOARD_CREDENTIAL".to_owned(), "s3cr3t".to_owned())].into(),
            restart: true,
        },
    )];
    let wake = CommandWakeAdapter::new(commands.into()).with_pool(pool.clone());
    let mut dispatcher = Dispatcher::with_batch_window(pool.clone(), wake, Duration::ZERO);
    dispatcher.ingest(&event, None).await.expect("ingest");
    dispatcher.flush_all().await.expect("flush");

    let output = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let output = output_of(&pool, &agent).await;
            if output
                .last()
                .is_some_and(|(_, body)| body.starts_with("run failed"))
            {
                return output;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("run ends");
    let output: Vec<(&str, &str)> = output
        .iter()
        .map(|(kind, body)| (kind.as_str(), body.as_str()))
        .collect();
    assert_eq!(
        output,
        [
            ("status", "run started"),
            ("text", r#""prompts":["speak"]"#),
            ("thinking", "my key is <redacted>"),
            ("stderr", "oops"),
            ("status", "run failed: exit status: 3"),
        ]
    );
}

/// An agent whose command is `script`, granted a thread with `tasks` open tasks.
async fn worker(
    pool: &PgPool,
    script: &str,
    tasks: usize,
    restart: bool,
    policy: RunPolicy,
) -> (String, Vec<Uuid>, CommandWakeAdapter) {
    let agent_id = unique_agent_id("worker");
    insert_agent(pool, &agent_id).await;
    let thread_id = insert_thread(pool, &agent_id).await;
    sqlx::query("INSERT INTO thread_grants (agent_id, thread_id) VALUES ($1, $2)")
        .bind(&agent_id)
        .bind(thread_id)
        .execute(pool)
        .await
        .expect("grant thread");
    let mut task_ids = Vec::new();
    for _ in 0..tasks {
        let task_id = Uuid::new_v4();
        sqlx::query("INSERT INTO tasks (id, thread_id, spec) VALUES ($1, $2, '{}')")
            .bind(task_id)
            .bind(thread_id)
            .execute(pool)
            .await
            .expect("insert task");
        task_ids.push(task_id);
    }
    let commands = [(
        agent_id.clone(),
        AgentCommand {
            command: vec!["/bin/sh".to_owned(), "-c".to_owned(), script.to_owned()],
            cwd: None,
            env: Default::default(),
            restart,
        },
    )];
    let wake = CommandWakeAdapter::new(commands.into())
        .with_policy(policy)
        .with_pool(pool.clone());
    (agent_id, task_ids, wake)
}

fn quick_policy() -> RunPolicy {
    RunPolicy {
        idle_delay: Duration::from_millis(100),
        ..RunPolicy::default()
    }
}

fn wake_request(agent_id: &str) -> WakeRequest {
    WakeRequest {
        agent_id: agent_id.to_owned(),
        thread_ids: Vec::new(),
        event_ids: Vec::new(),
        prompts: Vec::new(),
        unfinished: Default::default(),
    }
}

async fn output_count(pool: &PgPool, agent_id: &str, body: &str) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM agent_output WHERE agent_id = $1 AND body = $2")
        .bind(agent_id)
        .bind(body)
        .fetch_one(pool)
        .await
        .expect("count output")
}

async fn notes(pool: &PgPool, agent_id: &str) -> Vec<String> {
    sqlx::query_scalar("SELECT body FROM agent_notes WHERE agent_id = $1 ORDER BY id")
        .bind(agent_id)
        .fetch_all(pool)
        .await
        .expect("read notes")
}

async fn wait_until_idle(wake: &CommandWakeAdapter) {
    tokio::time::timeout(Duration::from_secs(20), async {
        while !wake.is_idle() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("agent stops");
}

#[tokio::test]
async fn agent_restarts_until_its_tasks_are_finished() {
    let Some(pool) = pool_from_env().await else {
        eprintln!("skipping agent_restarts_until_its_tasks_are_finished: DATABASE_URL is not set");
        return;
    };
    // Each run lasts until the test finishes one task, like an agent that
    // stops after every task.
    let (agent_id, tasks, wake) =
        worker(&pool, "cat; echo; sleep 0.6", 4, true, quick_policy()).await;
    wake.wake(&wake_request(&agent_id)).await.expect("wake");
    for (finished, task_id) in tasks.iter().enumerate() {
        tokio::time::timeout(Duration::from_secs(10), async {
            while output_count(&pool, &agent_id, "run started").await <= finished as i64 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("agent is started again");
        sqlx::query("UPDATE tasks SET status = 'done' WHERE id = $1")
            .bind(task_id)
            .execute(&pool)
            .await
            .expect("finish task");
    }
    wait_until_idle(&wake).await;

    assert!(notes(&pool, &agent_id).await.is_empty());
    let first_input: String = sqlx::query_scalar(
        "SELECT body FROM agent_output WHERE agent_id = $1 AND kind = 'text' ORDER BY id LIMIT 1",
    )
    .bind(&agent_id)
    .fetch_one(&pool)
    .await
    .expect("read wakeup");
    let first_input: Value = serde_json::from_str(&first_input).expect("wakeup JSON");
    assert_eq!(
        first_input["unfinished"]["open"].as_array().unwrap().len(),
        4
    );
}

#[tokio::test]
async fn agent_that_makes_no_progress_is_stopped_with_one_note() {
    let Some(pool) = pool_from_env().await else {
        eprintln!(
            "skipping agent_that_makes_no_progress_is_stopped_with_one_note: DATABASE_URL is not set"
        );
        return;
    };
    let (agent_id, _, wake) =
        worker(&pool, "echo 'Should I proceed?'", 1, true, quick_policy()).await;
    wake.wake(&wake_request(&agent_id)).await.expect("wake");
    wait_until_idle(&wake).await;
    assert_eq!(output_count(&pool, &agent_id, "run started").await, 3);
    assert_eq!(notes(&pool, &agent_id).await.len(), 1);

    // An unrelated event runs it once more, without repeating the note.
    wake.wake(&wake_request(&agent_id)).await.expect("wake");
    wait_until_idle(&wake).await;
    assert_eq!(output_count(&pool, &agent_id, "run started").await, 4);
    assert_eq!(notes(&pool, &agent_id).await.len(), 1);

    // A prompt gives it a fresh set of runs.
    let mut prompted = wake_request(&agent_id);
    prompted.prompts.push("yes, proceed".to_owned());
    wake.wake(&prompted).await.expect("wake");
    wait_until_idle(&wake).await;
    assert_eq!(output_count(&pool, &agent_id, "run started").await, 7);
}

#[tokio::test]
async fn agent_with_restart_off_runs_once() {
    let Some(pool) = pool_from_env().await else {
        eprintln!("skipping agent_with_restart_off_runs_once: DATABASE_URL is not set");
        return;
    };
    let (agent_id, _, wake) = worker(&pool, "true", 1, false, quick_policy()).await;
    wake.wake(&wake_request(&agent_id)).await.expect("wake");
    wait_until_idle(&wake).await;
    assert_eq!(output_count(&pool, &agent_id, "run started").await, 1);
    assert!(notes(&pool, &agent_id).await.is_empty());
}

#[tokio::test]
async fn running_agent_keeps_its_claim_and_a_hung_run_is_stopped() {
    let Some(pool) = pool_from_env().await else {
        eprintln!(
            "skipping running_agent_keeps_its_claim_and_a_hung_run_is_stopped: DATABASE_URL is not set"
        );
        return;
    };
    let policy = RunPolicy {
        max_idle_runs: 0,
        run_timeout: Some(Duration::from_secs(1)),
        ..RunPolicy::default()
    };
    let (agent_id, tasks, wake) = worker(&pool, "exec sleep 600", 1, true, policy).await;
    sqlx::query(
        "UPDATE tasks SET status = 'claimed', claimed_by = $2, claim_version = 1,
             lease_until = now() + interval '5 seconds'
         WHERE id = $1",
    )
    .bind(tasks[0])
    .bind(&agent_id)
    .execute(&pool)
    .await
    .expect("claim task");

    wake.wake(&wake_request(&agent_id)).await.expect("wake");
    wait_until_idle(&wake).await;

    let renewed: bool = sqlx::query_scalar(
        "SELECT lease_until > now() + interval '30 seconds' FROM tasks WHERE id = $1",
    )
    .bind(tasks[0])
    .fetch_one(&pool)
    .await
    .expect("read lease");
    assert!(renewed);
    assert_eq!(
        output_count(&pool, &agent_id, "run timed out and was stopped").await,
        1
    );
}
