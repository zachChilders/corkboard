//! Relay tests. Database cases run when `DATABASE_URL` is set.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use sqlx::PgPool;
use uuid::Uuid;

use crate::error::RelayError;
use crate::message::PublishedEvent;
use crate::publisher::EventPublisher;
use crate::{KafkaPublisher, Relay, is_unpublished};
use corkboard_core::{EventType, OutboxEvent};

#[derive(Clone, Default)]
struct RecordingPublisher {
    inner: Arc<Mutex<Recorder>>,
    delay: Duration,
    fail: bool,
}

#[derive(Default)]
struct Recorder {
    published: Vec<(String, PublishedEvent)>,
}

impl RecordingPublisher {
    fn new() -> Self {
        Self::default()
    }

    fn failing() -> Self {
        Self {
            fail: true,
            ..Self::default()
        }
    }

    fn with_delay(delay: Duration) -> Self {
        Self {
            delay,
            ..Self::default()
        }
    }

    fn snapshot(&self) -> Vec<(String, PublishedEvent)> {
        self.inner.lock().expect("recorder lock").published.clone()
    }

    fn counts_by_id(&self) -> HashMap<Uuid, usize> {
        let mut counts = HashMap::new();
        for (_, event) in self.snapshot() {
            *counts.entry(event.id).or_insert(0) += 1;
        }
        counts
    }
}

impl EventPublisher for RecordingPublisher {
    async fn publish(&self, key: &str, event: &PublishedEvent) -> Result<(), RelayError> {
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        if self.fail {
            return Err(RelayError::Kafka("injected publish failure".to_owned()));
        }
        self.inner
            .lock()
            .expect("recorder lock")
            .published
            .push((key.to_owned(), event.clone()));
        Ok(())
    }
}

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

async fn insert_unpublished(
    pool: &PgPool,
    aggregatetype: &str,
    aggregateid: &str,
    event_type: &str,
    payload: Value,
) -> Uuid {
    let id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO outbox (id, aggregatetype, aggregateid, type, payload)
         VALUES ($1, $2, $3, $4, $5)",
    )
    .bind(id)
    .bind(aggregatetype)
    .bind(aggregateid)
    .bind(event_type)
    .bind(payload)
    .execute(pool)
    .await
    .expect("insert unpublished outbox row");
    id
}

async fn insert_published_at(pool: &PgPool, published_at_sql: &str) -> Uuid {
    let id = Uuid::new_v4();
    sqlx::query(&format!(
        "INSERT INTO outbox (id, aggregatetype, aggregateid, type, payload, published_at)
         VALUES ($1, 'thread', $2, 'post_created', '{{}}'::jsonb, {published_at_sql})"
    ))
    .bind(id)
    .bind(Uuid::new_v4().to_string())
    .execute(pool)
    .await
    .expect("insert published outbox row");
    id
}

async fn published_at(pool: &PgPool, id: Uuid) -> Option<chrono::DateTime<chrono::Utc>> {
    sqlx::query_scalar("SELECT published_at FROM outbox WHERE id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
        .expect("load published_at")
}

async fn publish_attempts(pool: &PgPool, id: Uuid) -> i32 {
    sqlx::query_scalar("SELECT publish_attempts FROM outbox WHERE id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
        .expect("load publish_attempts")
}

async fn row_exists(pool: &PgPool, id: Uuid) -> bool {
    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM outbox WHERE id = $1)")
        .bind(id)
        .fetch_one(pool)
        .await
        .expect("row exists")
}

#[test]
fn unpublished_when_published_at_is_missing() {
    let event = OutboxEvent {
        id: Uuid::nil(),
        aggregate_type: "thread".to_owned(),
        aggregate_id: "t".to_owned(),
        event_type: EventType::PostCreated,
        payload: json!({}),
        created_at: chrono::Utc::now(),
        published_at: None,
    };
    assert!(is_unpublished(&event));
}

fn test_relay(
    pool: PgPool,
    publisher: RecordingPublisher,
    ids: Vec<Uuid>,
) -> Relay<RecordingPublisher> {
    Relay::with_settings(
        pool,
        publisher,
        32,
        Duration::from_secs(7 * 24 * 60 * 60),
        Duration::from_millis(10),
    )
    .restrict_to_ids(ids)
}

#[tokio::test]
async fn marks_published_only_after_successful_publish() {
    let Some(pool) = pool_from_env().await else {
        eprintln!(
            "skipping marks_published_only_after_successful_publish: DATABASE_URL is not set"
        );
        return;
    };

    let thread_id = Uuid::new_v4();
    let id = insert_unpublished(
        &pool,
        "thread",
        &thread_id.to_string(),
        "post_created",
        json!({"thread_id": thread_id, "summary": "ok"}),
    )
    .await;

    let publisher = RecordingPublisher::new();
    let relay = test_relay(pool.clone(), publisher.clone(), vec![id]);
    let stats = relay.poll_once().await.expect("poll");
    assert_eq!(stats.published, 1);
    assert_eq!(stats.failed, 0);

    let published = publisher.snapshot();
    assert_eq!(published.len(), 1);
    assert_eq!(published[0].0, thread_id.to_string());
    assert_eq!(published[0].1.id, id);
    assert_eq!(published[0].1.event_type, "post_created");
    assert!(published_at(&pool, id).await.is_some());
}

#[tokio::test]
async fn publish_failure_leaves_row_unpublished_and_increments_attempts() {
    let Some(pool) = pool_from_env().await else {
        eprintln!(
            "skipping publish_failure_leaves_row_unpublished_and_increments_attempts: DATABASE_URL is not set"
        );
        return;
    };

    let thread_id = Uuid::new_v4();
    let id = insert_unpublished(
        &pool,
        "thread",
        &thread_id.to_string(),
        "thread_created",
        json!({"id": thread_id}),
    )
    .await;

    let relay = test_relay(pool.clone(), RecordingPublisher::failing(), vec![id]);
    let stats = relay.poll_once().await.expect("poll");
    assert_eq!(stats.published, 0);
    assert_eq!(stats.failed, 1);
    assert!(published_at(&pool, id).await.is_none());
    assert_eq!(publish_attempts(&pool, id).await, 1);
}

#[tokio::test]
async fn retries_after_publish_failure() {
    let Some(pool) = pool_from_env().await else {
        eprintln!("skipping retries_after_publish_failure: DATABASE_URL is not set");
        return;
    };

    let thread_id = Uuid::new_v4();
    let id = insert_unpublished(
        &pool,
        "task",
        &Uuid::new_v4().to_string(),
        "task_claimed",
        json!({"thread_id": thread_id}),
    )
    .await;

    let failing = test_relay(pool.clone(), RecordingPublisher::failing(), vec![id]);
    failing.poll_once().await.expect("failing poll");
    assert!(published_at(&pool, id).await.is_none());

    let publisher = RecordingPublisher::new();
    let relay = test_relay(pool.clone(), publisher.clone(), vec![id]);
    let stats = relay.poll_once().await.expect("retry poll");
    assert_eq!(stats.published, 1);
    assert!(published_at(&pool, id).await.is_some());
    assert_eq!(publisher.snapshot().len(), 1);
    assert_eq!(publisher.snapshot()[0].0, thread_id.to_string());
}

#[tokio::test]
async fn concurrent_relays_do_not_publish_the_same_row_twice() {
    let Some(pool) = pool_from_env().await else {
        eprintln!(
            "skipping concurrent_relays_do_not_publish_the_same_row_twice: DATABASE_URL is not set"
        );
        return;
    };

    let mut ids = Vec::new();
    for _ in 0..12 {
        let thread_id = Uuid::new_v4();
        ids.push(
            insert_unpublished(
                &pool,
                "thread",
                &thread_id.to_string(),
                "post_created",
                json!({"thread_id": thread_id}),
            )
            .await,
        );
    }

    let publisher_a = RecordingPublisher::with_delay(Duration::from_millis(40));
    let publisher_b = RecordingPublisher::with_delay(Duration::from_millis(40));
    let relay_a = Relay::with_settings(
        pool.clone(),
        publisher_a.clone(),
        4,
        Duration::from_secs(60),
        Duration::from_millis(10),
    )
    .restrict_to_ids(ids.clone());
    let relay_b = Relay::with_settings(
        pool.clone(),
        publisher_b.clone(),
        4,
        Duration::from_secs(60),
        Duration::from_millis(10),
    )
    .restrict_to_ids(ids.clone());

    let drain = |relay: Relay<RecordingPublisher>| async move {
        for _ in 0..20 {
            let stats = relay.poll_once().await.expect("concurrent poll");
            if stats.locked == 0 {
                break;
            }
        }
    };

    tokio::join!(drain(relay_a), drain(relay_b));

    let mut counts = publisher_a.counts_by_id();
    for (id, count) in publisher_b.counts_by_id() {
        *counts.entry(id).or_insert(0) += count;
    }

    for id in &ids {
        assert_eq!(
            counts.get(id).copied().unwrap_or(0),
            1,
            "row {id} must be published exactly once while both relays run"
        );
        assert!(
            published_at(&pool, *id).await.is_some(),
            "row {id} must be marked published"
        );
    }
    assert_eq!(counts.len(), ids.len());
}

#[tokio::test]
async fn retention_deletes_only_expired_published_rows() {
    let Some(pool) = pool_from_env().await else {
        eprintln!(
            "skipping retention_deletes_only_expired_published_rows: DATABASE_URL is not set"
        );
        return;
    };

    let expired = insert_published_at(&pool, "now() - interval '8 days'").await;
    let recent = insert_published_at(&pool, "now() - interval '1 hour'").await;
    let unpublished = insert_unpublished(
        &pool,
        "thread",
        &Uuid::new_v4().to_string(),
        "post_created",
        json!({}),
    )
    .await;

    let relay = Relay::with_settings(
        pool.clone(),
        RecordingPublisher::new(),
        32,
        Duration::from_secs(7 * 24 * 60 * 60),
        Duration::from_millis(10),
    );
    let deleted = relay.cleanup_once().await.expect("cleanup");
    assert!(deleted >= 1, "expired published row must be deleted");
    assert!(!row_exists(&pool, expired).await);
    assert!(row_exists(&pool, recent).await);
    assert!(row_exists(&pool, unpublished).await);
}

#[tokio::test]
async fn kafka_publish_round_trip_when_broker_is_available() {
    let Some(pool) = pool_from_env().await else {
        eprintln!(
            "skipping kafka_publish_round_trip_when_broker_is_available: DATABASE_URL is not set"
        );
        return;
    };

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
            "skipping kafka_publish_round_trip_when_broker_is_available: Kafka is not reachable at {bootstrap}"
        );
        return;
    }
    let topic = format!("corkboard.events.relay-test.{}", Uuid::new_v4());
    let publisher = match KafkaPublisher::connect(&bootstrap, &topic).await {
        Ok(publisher) => publisher,
        Err(error) => {
            eprintln!("skipping kafka_publish_round_trip_when_broker_is_available: {error}");
            return;
        }
    };

    let thread_id = Uuid::new_v4();
    let id = insert_unpublished(
        &pool,
        "thread",
        &thread_id.to_string(),
        "post_created",
        json!({"thread_id": thread_id, "summary": "kafka"}),
    )
    .await;

    let relay = Relay::with_settings(
        pool.clone(),
        publisher,
        8,
        Duration::from_secs(60),
        Duration::from_millis(10),
    )
    .restrict_to_ids(vec![id]);
    let stats = relay.poll_once().await.expect("kafka poll");
    assert_eq!(stats.published, 1);
    assert!(published_at(&pool, id).await.is_some());

    let consumed = consume_one(&bootstrap, &topic)
        .await
        .expect("consume published Kafka record");
    assert_eq!(consumed.0, thread_id.to_string());
    let event: PublishedEvent = serde_json::from_slice(&consumed.1).expect("published JSON");
    assert_eq!(event.id, id);
    assert_eq!(event.event_type, "post_created");
    assert_eq!(event.aggregateid, thread_id.to_string());
}

async fn consume_one(bootstrap: &str, topic: &str) -> Result<(String, Vec<u8>), String> {
    use rdkafka::Message;
    use rdkafka::consumer::{BaseConsumer, Consumer};

    let consumer: BaseConsumer = rdkafka::ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .set(
            "group.id",
            format!("corkboard-relay-test-{}", Uuid::new_v4()),
        )
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .create()
        .map_err(|error| error.to_string())?;
    consumer
        .subscribe(&[topic])
        .map_err(|error| error.to_string())?;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while tokio::time::Instant::now() < deadline {
        match consumer.poll(Duration::from_millis(250)) {
            Some(Ok(message)) => {
                let key = message
                    .key()
                    .map(|bytes| String::from_utf8_lossy(bytes).into_owned())
                    .unwrap_or_default();
                let payload = message.payload().unwrap_or_default().to_vec();
                return Ok((key, payload));
            }
            Some(Err(error)) => return Err(error.to_string()),
            None => tokio::task::yield_now().await,
        }
    }
    Err("timed out waiting for Kafka record".to_owned())
}
