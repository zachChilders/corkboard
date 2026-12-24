//! Kafka publisher and the trait tests use as a double.

use std::future::Future;
use std::time::Duration;

use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::producer::{FutureProducer, FutureRecord};

use crate::error::RelayError;
use crate::message::PublishedEvent;

/// Publishes one outbox event. Production uses Kafka; tests use a double.
pub trait EventPublisher: Send + Sync {
    /// Publish `event` to the board events topic with Kafka key `key`.
    ///
    /// The relay marks the outbox row published only after this returns `Ok`.
    fn publish(
        &self,
        key: &str,
        event: &PublishedEvent,
    ) -> impl Future<Output = Result<(), RelayError>> + Send;
}

/// Kafka producer for `corkboard.events`.
#[derive(Clone)]
pub struct KafkaPublisher {
    producer: FutureProducer,
    topic: String,
}

impl KafkaPublisher {
    /// Connect a producer and ensure `topic` exists.
    pub async fn connect(bootstrap_servers: &str, topic: &str) -> Result<Self, RelayError> {
        ensure_topic(bootstrap_servers, topic).await?;

        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", bootstrap_servers)
            .set("acks", "all")
            .set("message.timeout.ms", "10000")
            .create()
            .map_err(|error| RelayError::Kafka(format!("create Kafka producer: {error}")))?;

        Ok(Self {
            producer,
            topic: topic.to_owned(),
        })
    }
}

impl EventPublisher for KafkaPublisher {
    async fn publish(&self, key: &str, event: &PublishedEvent) -> Result<(), RelayError> {
        let payload = serde_json::to_vec(event)?;
        let record = FutureRecord::to(&self.topic).key(key).payload(&payload);
        self.producer
            .send(record, Duration::from_secs(10))
            .await
            .map_err(|(error, _)| RelayError::Kafka(format!("Kafka publish failed: {error}")))?;
        Ok(())
    }
}

async fn ensure_topic(bootstrap_servers: &str, topic: &str) -> Result<(), RelayError> {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", bootstrap_servers)
        .create()
        .map_err(|error| RelayError::Kafka(format!("create Kafka admin client: {error}")))?;

    let new_topic = NewTopic::new(topic, 1, TopicReplication::Fixed(1));
    let results = admin
        .create_topics([&new_topic], &AdminOptions::new())
        .await
        .map_err(|error| RelayError::Kafka(format!("create Kafka topic {topic}: {error}")))?;

    for result in results {
        match result {
            Ok(_) => {}
            Err((name, rdkafka::types::RDKafkaErrorCode::TopicAlreadyExists)) => {
                let _ = name;
            }
            Err((name, code)) => {
                return Err(RelayError::Kafka(format!(
                    "create Kafka topic {name}: {code}"
                )));
            }
        }
    }
    Ok(())
}
