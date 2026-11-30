#![doc = include_str!("../README.md")]

mod consume;
mod messaging;
mod partitioner;
mod registry;
mod tracker;

use std::borrow::Cow;
use std::fmt::{self, Debug};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use omnia::{Connect, FromEnv};
use rand::random_range;
use rdkafka::consumer::Consumer;
use rdkafka::producer::{DeliveryResult, Producer, ProducerContext, ThreadedProducer};
use rdkafka::{ClientConfig, ClientContext, Message as _};
use tracing::instrument;

use crate::consume::{KafkaConsumer, KafkaContext, Shared};
use crate::partitioner::Partitioner;
use crate::registry::Registry;

// How long a produce retries before it fails delivery.
const MESSAGE_TIMEOUT: &str = "120000";
// How long shutdown waits for queued produces to reach the broker.
const PRODUCER_FLUSH: Duration = Duration::from_secs(10);

/// Kafka backend client with producer, optional consumer, and optional schema registry.
#[derive(Clone)]
pub struct Client {
    inner: Arc<Inner>,
}

impl Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client").finish_non_exhaustive()
    }
}

impl Connect for Client {
    type ConnectOptions = ConnectOptions;

    #[instrument]
    async fn connect_with(options: Self::ConnectOptions) -> Result<Self> {
        ensure!(
            options.username.is_some() == options.password.is_some(),
            "KAFKA_USERNAME and KAFKA_PASSWORD must be set together"
        );

        let mut config = ClientConfig::from(&options);
        let subscription = options.consumer.map(ConsumerOptions::subscription).transpose()?;

        let shared = Shared::new();
        let producer = config
            .clone()
            .set("message.timeout.ms", MESSAGE_TIMEOUT)
            .create_with_context(DeliveryContext {
                shared: Arc::clone(&shared),
                partitioner: Partitioner::new(options.partitioner),
            })
            .context("issue creating producer")?;

        let topic_prefix = options.topic_prefix.unwrap_or_default();
        let registry = options.registry.map(Registry::new).transpose()?;

        let consumer = if let Some((topics, group)) = subscription {
            config.set("group.id", group);
            // the tracker stores resolved offsets for librdkafka to auto-commit
            config.set("enable.auto.offset.store", "false");
            config.set("enable.auto.commit", "true");
            config.set("auto.commit.interval.ms", options.commit_interval_ms.to_string());
            // 64 KiB so one partition's fetch cannot fill the backlog before the next
            config.set("max.partition.fetch.bytes", "65536");

            let consumer: KafkaConsumer = config
                .create_with_context(KafkaContext::new(Arc::clone(&shared)))
                .context("issue creating consumer")?;

            let prefixed: Vec<String> =
                topics.iter().map(|topic| format!("{topic_prefix}{topic}")).collect();
            let topics = prefixed.iter().map(String::as_str).collect::<Vec<_>>();
            consumer.subscribe(&topics).context("issue subscribing to topics")?;
            tracing::debug!("subscribed to topics: {topics:?}");

            let consumer = Arc::new(consumer);
            shared.set_consumer(&consumer);
            Some(consumer)
        } else {
            None
        };

        Ok(Self {
            inner: Arc::new(Inner {
                producer,
                topic_prefix,
                registry,
                shared,
                consumer,
            }),
        })
    }
}

// Fields drop in order: the producer flushes first, so a delivery report can
// still store an offset before the consumer's close commits what is stored.
struct Inner {
    producer: KafkaProducer,
    topic_prefix: String,
    registry: Option<Registry>,
    shared: Arc<Shared>,
    consumer: Option<Arc<KafkaConsumer>>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        if let Err(error) = self.producer.flush(PRODUCER_FLUSH) {
            tracing::warn!("producer flush on shutdown: {error}");
        }
    }
}

/// Connection options for the Kafka backend.
#[derive(Clone, FromEnv)]
#[env(crate = omnia)]
pub struct ConnectOptions {
    /// Client identifier prefix (suffixed with a random number). The
    /// runtime no longer writes `COMPONENT` into the process environment,
    /// so set it explicitly for per-deployment client ids.
    #[env(from = "COMPONENT", default = "omnia")]
    pub client_id: String,
    /// Comma-separated broker addresses.
    #[env(from = "KAFKA_BROKERS")]
    pub brokers: String,
    /// SASL username (enables `SASL_SSL` when set with password).
    #[env(from = "KAFKA_USERNAME")]
    pub username: Option<String>,
    /// SASL password.
    #[env(from = "KAFKA_PASSWORD")]
    pub password: Option<String>,
    /// Key-to-partition scheme, placing each keyed message by its topic's partition count.
    #[env(from = "KAFKA_PARTITIONER", default = "kafkajs", with = partitioner)]
    pub partitioner: PartitionerScheme,
    /// How often processed offsets are committed, in milliseconds.
    #[env(from = "KAFKA_COMMIT_INTERVAL_MS", default = "200")]
    pub commit_interval_ms: u64,
    /// Optional prefix prepended to every produced and consumed topic, and
    /// stripped from each delivered record's topic before it reaches the host.
    #[env(from = "KAFKA_TOPIC_PREFIX")]
    pub topic_prefix: Option<String>,
    /// Optional consumer configuration.
    #[env(nested)]
    pub consumer: Option<ConsumerOptions>,
    /// Optional Schema Registry configuration.
    #[env(nested)]
    pub registry: Option<RegistryOptions>,
}

impl Debug for ConnectOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectOptions")
            .field("client_id", &self.client_id)
            .field("brokers", &self.brokers)
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("partitioner", &self.partitioner)
            .field("commit_interval_ms", &self.commit_interval_ms)
            .field("topic_prefix", &self.topic_prefix)
            .field("consumer", &self.consumer)
            .field("registry", &self.registry)
            .finish()
    }
}

/// Kafka consumer configuration.
#[derive(Debug, Clone, FromEnv)]
#[env(crate = omnia)]
pub struct ConsumerOptions {
    /// Comma-separated topics to subscribe to.
    #[env(from = "KAFKA_TOPICS", with = omnia::env::list)]
    pub topics: Vec<String>,
    /// Consumer group ID, required with `KAFKA_TOPICS`.
    ///
    /// [`Client::connect_with`] refuses a group that is `None` or blank.
    #[env(from = "KAFKA_CONSUMER_GROUP")]
    pub group_id: Option<String>,
}

impl ConsumerOptions {
    // The topics and the group to subscribe with, refused where either is
    // missing or blank.
    fn subscription(self) -> Result<(Vec<String>, String)> {
        ensure!(
            !self.topics.is_empty() && self.topics.iter().all(|topic| !topic.trim().is_empty()),
            "KAFKA_TOPICS must contain at least one non-empty topic"
        );
        let group = self
            .group_id
            .filter(|group| !group.trim().is_empty())
            .context("KAFKA_CONSUMER_GROUP must name a consumer group when KAFKA_TOPICS is set")?;
        Ok((self.topics, group))
    }
}

/// Confluent Schema Registry configuration.
#[derive(Clone, FromEnv)]
#[env(crate = omnia)]
pub struct RegistryOptions {
    /// Schema Registry URL.
    #[env(from = "KAFKA_REGISTRY_URL")]
    pub url: String,
    /// Optional Schema Registry API key.
    #[env(from = "KAFKA_REGISTRY_API_KEY")]
    pub api_key: Option<String>,
    /// Optional Schema Registry API secret.
    #[env(from = "KAFKA_REGISTRY_API_SECRET")]
    pub api_secret: Option<String>,
}

impl Debug for RegistryOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RegistryOptions")
            .field("url", &self.url)
            .field("api_key", &self.api_key)
            .field("api_secret", &self.api_secret.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

fn partitioner(value: &str) -> Result<PartitionerScheme, &'static str> {
    match value {
        "kafkajs" => Ok(PartitionerScheme::KafkaJs),
        "java" => Ok(PartitionerScheme::Java),
        _ => Err("expected `kafkajs` or `java`"),
    }
}

pub use partitioner::PartitionerScheme;

impl From<&ConnectOptions> for ClientConfig {
    fn from(kafka: &ConnectOptions) -> Self {
        let mut config = Self::new();

        config.set("client.id", format!("{}-{}", kafka.client_id, random_range(1000..9999)));
        config.set("bootstrap.servers", &kafka.brokers);

        // sasl authentication
        if let Some(user) = &kafka.username
            && let Some(pass) = &kafka.password
        {
            config.set("security.protocol", "SASL_SSL");
            config.set("sasl.mechanisms", "PLAIN");
            config.set("sasl.username", user);
            config.set("sasl.password", pass);
        }

        config
    }
}

type KafkaProducer = ThreadedProducer<DeliveryContext, Partitioner>;

struct DeliveryContext {
    shared: Arc<Shared>,
    partitioner: Partitioner,
}

impl ClientContext for DeliveryContext {}

impl ProducerContext<Partitioner> for DeliveryContext {
    type DeliveryOpaque = usize;

    fn delivery(
        &self, delivery_result: &DeliveryResult<'_>, delivery_opaque: Self::DeliveryOpaque,
    ) {
        match delivery_result {
            Ok(message) => {
                tracing::debug!(
                    "sent message {key} in offset {offset} of partition {partition}",
                    key = record_key(message),
                    offset = message.offset(),
                    partition = message.partition()
                );
                self.shared.note_delivered(delivery_opaque);
            }
            Err((error, message)) => {
                let key = record_key(message);
                tracing::error!("failed to deliver message {key}: {error}");
                tracing::info!(monotonic_counter.delivery_failures = 1, topic = message.topic());
                let failure =
                    format!("message {key} to {} failed delivery: {error}", message.topic());
                self.shared.note_failed(delivery_opaque, failure);
            }
        }
    }

    fn get_custom_partitioner(&self) -> Option<&Partitioner> {
        Some(&self.partitioner)
    }
}

// A key that is not UTF-8 is shown lossily, no key as `<null>`.
fn record_key(message: &impl rdkafka::Message) -> Cow<'_, str> {
    message.key().map_or(Cow::Borrowed("<null>"), String::from_utf8_lossy)
}
