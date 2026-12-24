//! Kafka consumer group and the trait tests use as a double.

use std::future::Future;
use std::time::Duration;

use rdkafka::ClientConfig;
use rdkafka::Message;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};

use crate::error::DispatchError;
use crate::message::BoardEvent;

/// One record read from `corkboard.events`.
#[derive(Debug, Clone)]
pub struct ConsumedRecord {
    /// Kafka topic.
    pub topic: String,
    /// Partition.
    pub partition: i32,
    /// Offset of this record.
    pub offset: i64,
    /// Record key, which the relay sets to the thread id.
    pub key: Option<String>,
    /// Parsed JSON body.
    pub event: BoardEvent,
}

/// Reads board events and commits offsets after durable processing.
pub trait EventConsumer: Send {
    /// Wait for the next record. `Ok(None)` means the poll timed out.
    fn recv(
        &mut self,
    ) -> impl Future<Output = Result<Option<ConsumedRecord>, DispatchError>> + Send;

    /// Commit `record` only after the matching `agent_runs` writes are durable.
    fn commit(
        &mut self,
        record: &ConsumedRecord,
    ) -> impl Future<Output = Result<(), DispatchError>> + Send;

    /// Kafka consumer lag in messages, when the consumer can measure it.
    ///
    /// Test doubles return `Ok(None)`. The Kafka consumer returns the sum of
    /// `high watermark - position` across assigned partitions.
    fn lag_messages(&mut self) -> impl Future<Output = Result<Option<i64>, DispatchError>> + Send {
        async { Ok(None) }
    }
}

/// Kafka consumer group for `corkboard.events`.
pub struct KafkaEventConsumer {
    consumer: StreamConsumer,
}

impl KafkaEventConsumer {
    /// Join `group_id` and subscribe to `topic`. Auto-commit is disabled.
    pub fn connect(
        bootstrap_servers: &str,
        group_id: &str,
        topic: &str,
    ) -> Result<Self, DispatchError> {
        let consumer: StreamConsumer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("group.id", group_id)
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("auto.offset.reset", "earliest")
            .create()
            .map_err(|error| DispatchError::Kafka(format!("create Kafka consumer: {error}")))?;
        consumer
            .subscribe(&[topic])
            .map_err(|error| DispatchError::Kafka(format!("subscribe to {topic}: {error}")))?;
        Ok(Self { consumer })
    }
}

impl EventConsumer for KafkaEventConsumer {
    async fn recv(&mut self) -> Result<Option<ConsumedRecord>, DispatchError> {
        match tokio::time::timeout(Duration::from_millis(250), self.consumer.recv()).await {
            Err(_) => Ok(None),
            Ok(Err(error)) => Err(DispatchError::Kafka(format!(
                "Kafka consume failed: {error}"
            ))),
            Ok(Ok(message)) => {
                let payload = message.payload().unwrap_or_default();
                let event = BoardEvent::from_slice(payload)?;
                let key = message
                    .key()
                    .map(|bytes| String::from_utf8_lossy(bytes).into_owned());
                Ok(Some(ConsumedRecord {
                    topic: message.topic().to_owned(),
                    partition: message.partition(),
                    offset: message.offset(),
                    key,
                    event,
                }))
            }
        }
    }

    async fn commit(&mut self, record: &ConsumedRecord) -> Result<(), DispatchError> {
        let mut offsets = TopicPartitionList::new();
        offsets
            .add_partition_offset(
                &record.topic,
                record.partition,
                Offset::Offset(record.offset + 1),
            )
            .map_err(|error| DispatchError::Kafka(format!("build Kafka offset list: {error}")))?;
        self.consumer
            .commit(&offsets, CommitMode::Sync)
            .map_err(|error| DispatchError::Kafka(format!("commit Kafka offset: {error}")))?;
        Ok(())
    }

    async fn lag_messages(&mut self) -> Result<Option<i64>, DispatchError> {
        kafka_lag_messages(&self.consumer)
    }
}

fn kafka_lag_messages(consumer: &StreamConsumer) -> Result<Option<i64>, DispatchError> {
    let assignment = consumer
        .assignment()
        .map_err(|error| DispatchError::Kafka(format!("read Kafka assignment: {error}")))?;
    if assignment.count() == 0 {
        return Ok(None);
    }
    let positions = consumer
        .position()
        .map_err(|error| DispatchError::Kafka(format!("read Kafka position: {error}")))?;
    let mut lag = 0_i64;
    for element in assignment.elements() {
        let (_low, high) = consumer
            .fetch_watermarks(element.topic(), element.partition(), Duration::from_secs(1))
            .map_err(|error| DispatchError::Kafka(format!("read Kafka watermarks: {error}")))?;
        let position = positions
            .find_partition(element.topic(), element.partition())
            .and_then(|partition| match partition.offset() {
                Offset::Offset(offset) => Some(offset),
                _ => None,
            })
            .unwrap_or(0);
        if high > position {
            lag = lag.saturating_add(high - position);
        }
    }
    Ok(Some(lag))
}
