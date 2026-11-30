//! Live tests for the Kafka backend, driven through the `omnia:messaging`
//! contract: `MessagingClient` for the client, `Endpoint::send` to
//! produce, and `Endpoint::consume` with the test playing the host's `Handler`.
//! A raw `rdkafka` consumer observes landed partitions, headers, wire bytes,
//! and the group's committed offsets, and a tracing layer the backend's
//! counters.
//!
//! `#[ignore]`d so it never touches the network in CI. Run against a reachable
//! broker (`KAFKA_BROKERS`, plus `KAFKA_REGISTRY_URL` for the registry
//! tests): `cargo nextest run -p omnia-kafka --run-ignored all`.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context as _, Result, anyhow};
use futures::FutureExt as _;
use futures::future::BoxFuture;
use omnia::Connect;
use omnia_kafka::{Client, ConnectOptions, ConsumerOptions, PartitionerScheme, RegistryOptions};
use omnia_wasi_messaging::{Endpoint, HandleError, Handler, Message, MessagingClient, Metadata};
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::{ClientConfig, Message as _};
use schema_registry_client::rest::client_config::ClientConfig as RegistryClientConfig;
use schema_registry_client::rest::models::Schema;
use schema_registry_client::rest::schema_registry_client::{Client as _, SchemaRegistryClient};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tracing_subscriber::layer::SubscriberExt as _;

const RECV_TIMEOUT: Duration = Duration::from_mins(1);

// A handler bound past the backend's own, which then holds alone.
const UNBOUNDED: NonZeroUsize = NonZeroUsize::MAX;

// A key and the partition it should land on.
type Case = (&'static str, i32);

fn brokers() -> String {
    std::env::var("KAFKA_BROKERS").expect("KAFKA_BROKERS must be set for live tests")
}

fn unique(prefix: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    format!("{prefix}.{nanos}")
}

// Raw rdkafka config mirroring the backend's broker/SASL settings.
fn raw_config() -> ClientConfig {
    let mut config = ClientConfig::new();
    config.set("bootstrap.servers", brokers());
    if let (Ok(user), Ok(pass)) = (std::env::var("KAFKA_USERNAME"), std::env::var("KAFKA_PASSWORD"))
    {
        config.set("security.protocol", "SASL_SSL");
        config.set("sasl.mechanisms", "PLAIN");
        config.set("sasl.username", user);
        config.set("sasl.password", pass);
    }
    config
}

async fn create_topic(topic: &str, partitions: i32) -> Result<()> {
    create_topic_with(topic, partitions, &[]).await
}

async fn create_topic_with(topic: &str, partitions: i32, config: &[(&str, &str)]) -> Result<()> {
    let admin: AdminClient<DefaultClientContext> =
        raw_config().create().context("creating admin client")?;
    let mut new_topic = NewTopic::new(topic, partitions, TopicReplication::Fixed(1));
    new_topic.config = config.to_vec();
    let results = admin
        .create_topics(&[new_topic], &AdminOptions::new())
        .await
        .context("create_topics request")?;
    for result in results {
        result.map_err(|(name, err)| anyhow!("creating topic {name}: {err}"))?;
    }
    Ok(())
}

fn observer(topic: &str) -> Result<StreamConsumer> {
    let consumer: StreamConsumer = raw_config()
        .set("group.id", unique("omnia-live-observer"))
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .create()
        .context("creating observer consumer")?;
    consumer.subscribe(&[topic]).context("observer subscribe")?;
    Ok(consumer)
}

fn options(
    partitioner: PartitionerScheme, consumer: Option<ConsumerOptions>,
    registry: Option<RegistryOptions>,
) -> ConnectOptions {
    ConnectOptions {
        client_id: "omnia-live".to_owned(),
        brokers: brokers(),
        username: std::env::var("KAFKA_USERNAME").ok(),
        password: std::env::var("KAFKA_PASSWORD").ok(),
        partitioner,
        commit_interval_ms: 200,
        topic_prefix: None,
        consumer,
        registry,
    }
}

fn keyed_message(payload: &str, metadata: &[(&str, &str)]) -> Message {
    let mut message = Message::new(payload.as_bytes().to_vec());
    let mut md = Metadata::new();
    for (k, v) in metadata {
        md.inner.insert((*k).to_owned(), (*v).to_owned());
    }
    message.metadata = Some(md);
    message
}

// The host's side of the seam. Every delivery reaches the test with the
// sender its outcome goes back through; a delivery the test never decides
// stays with the handler, as a guest that never returns would. It stops
// when the test calls `Consuming::stop`.
struct Recorder {
    sender: mpsc::UnboundedSender<Delivery>,
    bound: NonZeroUsize,
    stopped: watch::Receiver<bool>,
}

impl Handler for Recorder {
    fn handle(&self, message: Message) -> BoxFuture<'static, Result<(), HandleError>> {
        let (outcome, decided) = oneshot::channel();
        let _ = self.sender.send(Delivery { message, outcome });
        async move {
            match decided.await {
                Ok(outcome) => outcome,
                Err(_undecided) => std::future::pending().await,
            }
        }
        .boxed()
    }

    fn max_in_flight(&self) -> NonZeroUsize {
        self.bound
    }

    fn stopped(&self) -> BoxFuture<'static, ()> {
        let mut stopped = self.stopped.clone();
        async move {
            let _ = stopped.wait_for(|&stop| stop).await;
        }
        .boxed()
    }
}

struct Delivery {
    message: Message,
    outcome: oneshot::Sender<Result<(), HandleError>>,
}

impl Delivery {
    fn metadata(&self, name: &str) -> &str {
        let metadata = self.message.metadata.as_ref().expect("a record carries metadata");
        metadata.get(name).unwrap_or_else(|| panic!("a record carries `{name}`"))
    }

    fn key(&self) -> &str {
        self.metadata("key")
    }

    fn offset(&self) -> i64 {
        self.metadata("offset").parse().expect("offset")
    }

    fn payload(&self) -> &[u8] {
        &self.message.payload
    }

    fn complete(self, outcome: Result<(), HandleError>) -> Message {
        self.outcome.send(outcome).expect("the consumer is waiting on this record");
        self.message
    }
}

// A running `consume` over a `Recorder` that takes at most `bound` records
// at once. The backend consumer starts from the latest offset, so `start`
// returns once it is assigned and a caller can produce.
struct Consuming {
    deliveries: mpsc::UnboundedReceiver<Delivery>,
    stop: watch::Sender<bool>,
    task: JoinHandle<Result<()>>,
}

impl Consuming {
    async fn start(client: &Arc<dyn Endpoint>, bound: NonZeroUsize) -> Self {
        let (sender, deliveries) = mpsc::unbounded_channel();
        let (stop, stopped) = watch::channel(false);
        let task = tokio::spawn(client.consume(Arc::new(Recorder {
            sender,
            bound,
            stopped,
        })));
        tokio::time::sleep(Duration::from_secs(8)).await;
        Self {
            deliveries,
            stop,
            task,
        }
    }

    fn stop(&self) {
        self.stop.send_replace(true);
    }

    async fn next(&mut self) -> Result<Delivery> {
        tokio::time::timeout(RECV_TIMEOUT, self.deliveries.recv())
            .await
            .context("timed out waiting for a record")?
            .context("the consumer ended")
    }

    // A consumer that has ended drops its handler and closes the channel;
    // that is nothing delivered too.
    async fn nothing(&mut self, within: Duration) -> bool {
        !matches!(tokio::time::timeout(within, self.deliveries.recv()).await, Ok(Some(_)))
    }
}

// Each key lands where the scheme's own producer puts it on a topic of that
// many partitions: KafkaJS 1.x for `kafkajs`, Kafka's Java client for `java`.
// The expected partitions come from each producer's hash, run outside the crate.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs a reachable Kafka broker (KAFKA_BROKERS); run with --run-ignored"]
async fn keyed_sends() -> Result<()> {
    let [a, b, c] = ["1039-36302-36840-2-9f138052", "1182-07205-22440-2-0ad4507d", "599999"];
    assert_keyed_sends(PartitionerScheme::KafkaJs, 6, &[(a, 1), (b, 3), (c, 0)]).await?;
    assert_keyed_sends(PartitionerScheme::KafkaJs, 24, &[(a, 19), (b, 15), (c, 18)]).await?;
    assert_keyed_sends(PartitionerScheme::Java, 6, &[(a, 4), (b, 3), (c, 3)]).await?;
    assert_keyed_sends(PartitionerScheme::Java, 24, &[(a, 4), (b, 21), (c, 3)]).await?;
    Ok(())
}

async fn assert_keyed_sends(
    scheme: PartitionerScheme, partitions: i32, cases: &[Case],
) -> Result<()> {
    let topic = unique("omnia.live.partitions");
    create_topic(&topic, partitions).await?;

    let backend = Client::connect_with(options(scheme, None, None)).await?;
    let producer: Arc<dyn Endpoint> = MessagingClient::endpoint(&backend).await?;

    for &(key, _) in cases {
        producer.send(topic.clone(), keyed_message(key, &[("key", key)])).await?;
    }

    let consumer = observer(&topic)?;
    let mut landed: HashMap<String, i32> = HashMap::new();
    while landed.len() < cases.len() {
        let msg = tokio::time::timeout(RECV_TIMEOUT, consumer.recv())
            .await
            .context("timed out waiting for produced messages")?
            .context("observer recv")?;
        let key = String::from_utf8(msg.key().unwrap_or_default().to_vec())?;
        landed.insert(key, msg.partition());
    }

    for (key, expected) in cases {
        assert_eq!(
            landed.get(*key),
            Some(expected),
            "{scheme:?} on {partitions} partitions should land '{key}' on {expected}: {landed:?}"
        );
    }
    Ok(())
}

// A `partition` entry travels as a header like any other, and the record is
// placed by its key alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs a reachable Kafka broker (KAFKA_BROKERS); run with --run-ignored"]
async fn headers() -> Result<()> {
    use rdkafka::message::Headers as _;

    let entries =
        [("content-type", "application/json"), ("correlation-id", "c-1"), ("partition", "5")];

    let topic = unique("omnia.live.headers");
    create_topic(&topic, 6).await?;
    let backend = Client::connect_with(options(
        PartitionerScheme::KafkaJs,
        Some(ConsumerOptions {
            topics: vec![topic.clone()],
            group_id: Some(unique("omnia-live-headers")),
        }),
        None,
    ))
    .await?;
    let client: Arc<dyn Endpoint> = MessagingClient::endpoint(&backend).await?;
    let mut consuming = Consuming::start(&client, UNBOUNDED).await;

    let sent = [&entries[..], &[("key", "599999")]].concat();
    client.send(topic.clone(), keyed_message(r#"{"hello":"headers"}"#, &sent)).await?;

    // the record on the wire
    let raw = observer(&topic)?;
    let record = tokio::time::timeout(RECV_TIMEOUT, raw.recv())
        .await
        .context("timed out waiting for the record")?
        .context("observer recv")?;
    assert_eq!(record.key(), Some(&b"599999"[..]));
    assert_eq!(record.partition(), 0, "the key places the record, not the `partition` entry");
    let mut headers = Vec::new();
    for header in record.headers().context("the record carries headers")?.iter() {
        headers.push((header.key, std::str::from_utf8(header.value.unwrap_or_default())?));
    }
    headers.sort_unstable();
    assert_eq!(headers, entries);

    // the delivery the host sees
    let delivered = consuming.next().await?;
    let metadata = delivered.message.metadata.as_ref().context("a record carries metadata")?;
    let mut names: Vec<&str> = metadata.keys().map(String::as_str).collect();
    names.sort_unstable();
    let expected = [
        "content-type",
        "correlation-id",
        "key",
        "offset",
        "partition",
        "source-partition",
        "timestamp",
    ];
    assert_eq!(names, expected);
    for (name, value) in entries {
        assert_eq!(delivered.metadata(name), value);
    }
    assert_eq!(delivered.key(), "599999");
    assert_eq!(delivered.metadata("source-partition"), "0");
    delivered.complete(Ok(()));
    Ok(())
}

// The test's own registry client, for registering what the backend fetches.
fn registry_client() -> (SchemaRegistryClient, RegistryOptions) {
    let url = std::env::var("KAFKA_REGISTRY_URL")
        .expect("KAFKA_REGISTRY_URL must be set for the registry live tests");
    let api_key = std::env::var("KAFKA_REGISTRY_API_KEY").ok();
    let api_secret = std::env::var("KAFKA_REGISTRY_API_SECRET").ok();

    let mut config = RegistryClientConfig::new(vec![url.clone()]);
    config.basic_auth = api_key.clone().map(|key| (key, api_secret.clone()));
    (
        SchemaRegistryClient::new(config),
        RegistryOptions {
            url,
            api_key,
            api_secret,
        },
    )
}

async fn register_schema(
    registry: &SchemaRegistryClient, topic: &str, schema: &str,
) -> Result<i32> {
    let registered = registry
        .register_schema(
            &format!("{topic}-value"),
            &Schema::new(Some("JSON".to_owned()), schema.to_owned()),
            false,
        )
        .await
        .map_err(|e| anyhow!("registering schema: {e:?}"))?;
    registered.id.ok_or_else(|| anyhow!("registered schema has no id"))
}

// Produce past the backend, which would frame a schema-backed topic.
async fn produce_raw(topic: &str, key: &str, payload: &[u8]) -> Result<()> {
    use rdkafka::producer::{FutureProducer, FutureRecord};

    let producer: FutureProducer = raw_config().create().context("creating raw producer")?;
    producer
        .send(FutureRecord::to(topic).payload(payload).key(key), Duration::from_secs(10))
        .await
        .map_err(|(error, _)| anyhow!("raw produce: {error}"))?;
    Ok(())
}

fn framed(schema_id: i32, payload: &[u8]) -> Vec<u8> {
    let mut bytes = vec![0u8];
    bytes.extend(schema_id.to_be_bytes());
    bytes.extend_from_slice(payload);
    bytes
}

// A boundary client over a fresh single-partition topic whose value subject
// carries a permissive JSON schema, already consuming.
struct RegistrySubscriber {
    client: Arc<dyn Endpoint>,
    consuming: Consuming,
    registry: SchemaRegistryClient,
    topic: String,
    group: String,
    schema_id: i32,
}

impl RegistrySubscriber {
    async fn connect(prefix: &str) -> Result<Self> {
        let topic = unique(prefix);
        create_topic(&topic, 1).await?;

        let (registry, registry_options) = registry_client();
        let schema_id = register_schema(&registry, &topic, r#"{"type":"object"}"#).await?;

        let group = unique("omnia-live-registry");
        let options = options(
            PartitionerScheme::KafkaJs,
            Some(ConsumerOptions {
                topics: vec![topic.clone()],
                group_id: Some(group.clone()),
            }),
            Some(registry_options),
        );
        let backend = Client::connect_with(options).await?;
        let client: Arc<dyn Endpoint> = MessagingClient::endpoint(&backend).await?;
        let consuming = Consuming::start(&client, UNBOUNDED).await;

        Ok(Self {
            client,
            consuming,
            registry,
            topic,
            group,
            schema_id,
        })
    }

    async fn next(&mut self) -> Result<Delivery> {
        self.consuming.next().await
    }
}

// Registers a JSON schema, sends through the boundary, and asserts both the
// Confluent wire layout on the raw bytes (magic byte + schema id + payload)
// and that the boundary consumer hands back the decoded payload. A record
// framed under an id the registry does not have is dropped and committed
// past, and the record after it still arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs Kafka + Schema Registry (KAFKA_BROKERS, KAFKA_REGISTRY_URL); run with --run-ignored"]
async fn registry_wire_format() -> Result<()> {
    let mut subscriber = RegistrySubscriber::connect("omnia.live.registry").await?;
    let topic = subscriber.topic.clone();

    let payload = br#"{"hello":"wire"}"#;
    let json = String::from_utf8(payload.to_vec())?;
    subscriber.client.send(topic.clone(), keyed_message(&json, &[("key", "wire")])).await?;

    // Raw bytes carry the Confluent wire format: magic byte 0, schema id
    // big-endian, then the JSON payload.
    let raw = observer(&topic)?;
    let msg = tokio::time::timeout(RECV_TIMEOUT, raw.recv())
        .await
        .context("timed out waiting for raw wire message")?
        .context("raw recv")?;
    let bytes = msg.payload().unwrap_or_default();
    assert!(bytes.len() > 5, "wire payload has the 5-byte header: {bytes:?}");
    assert_eq!(bytes[0], 0, "magic byte");
    let wire_id = i32::from_be_bytes([bytes[1], bytes[2], bytes[3], bytes[4]]);
    assert_eq!(wire_id, subscriber.schema_id, "schema id in wire header");
    assert_eq!(&bytes[5..], payload, "payload follows the header");

    // The boundary consumer strips the header on the way back out.
    let received = subscriber.next().await?;
    assert_eq!(received.offset(), 0);
    let received = received.complete(Ok(()));
    assert_eq!(received.payload, payload, "decoded payload round-trips");
    assert_eq!(received.topic, topic, "topic round-trips");

    // a record naming an unknown schema id never reaches the handler; the
    // one behind it does, and the commit moves past both
    produce_raw(&topic, "unknown", &framed(i32::MAX, br#"{"hello":"nobody"}"#)).await?;
    produce_raw(&topic, "known", &framed(subscriber.schema_id, br#"{"hello":"after"}"#)).await?;
    let received = subscriber.next().await?;
    assert_eq!(received.offset(), 2, "the record with the unknown id is dropped");
    assert_eq!(received.payload(), br#"{"hello":"after"}"#);
    received.complete(Ok(()));
    wait_offset(&subscriber.group, &topic, 3).await?;
    Ok(())
}

// A topic with a registered subject whose producer writes plain JSON. The
// guest must see those bytes unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs Kafka + Schema Registry (KAFKA_BROKERS, KAFKA_REGISTRY_URL); run with --run-ignored"]
async fn registry_unframed() -> Result<()> {
    let mut subscriber = RegistrySubscriber::connect("omnia.live.unframed").await?;

    let payload = br#"{"stationId":"42"}"#;
    produce_raw(&subscriber.topic, "station", payload).await?;

    let received = subscriber.next().await?.complete(Ok(()));
    assert_eq!(received.payload, payload, "unframed JSON is delivered unchanged");
    Ok(())
}

fn group_offset(group: &str, topic: &str) -> Result<Option<i64>> {
    use rdkafka::consumer::BaseConsumer;
    use rdkafka::topic_partition_list::{Offset, TopicPartitionList};

    let consumer: BaseConsumer = raw_config()
        .set("group.id", group)
        .set("enable.auto.commit", "false")
        .create()
        .context("creating offset reader")?;
    let mut list = TopicPartitionList::new();
    list.add_partition(topic, 0);
    let fetched = consumer
        .committed_offsets(list, Duration::from_secs(10))
        .context("fetching committed offsets")?;
    let element = fetched
        .elements_for_topic(topic)
        .into_iter()
        .next()
        .ok_or_else(|| anyhow!("no committed offset for {topic}"))?;
    element.error().context("committed offset")?;
    Ok(match element.offset() {
        Offset::Offset(offset) => Some(offset),
        Offset::Invalid => None,
        other => return Err(anyhow!("unexpected committed offset {other:?}")),
    })
}

async fn wait_offset(group: &str, topic: &str, expected: i64) -> Result<()> {
    let start = std::time::Instant::now();
    let mut latest = None;
    while start.elapsed() < Duration::from_secs(15) {
        latest = group_offset(group, topic)?;
        if latest == Some(expected) {
            return Ok(());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    Err(anyhow!("committed offset is {latest:?}, expected {expected}"))
}

// The in-flight bound, per-key order, and at-least-once commits, with the
// test playing the host: it decides each record's outcome itself. A delivery
// report that lands before its offset is stored is `tracker`'s unit tests.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs a reachable Kafka broker (KAFKA_BROKERS); run with --run-ignored"]
async fn at_least_once() -> Result<()> {
    // the handler's, below the backend's own 64, so it is the bound held
    const BOUND: usize = 8;

    let topic = unique("omnia.live.offsets");
    create_topic(&topic, 1).await?;
    let group = unique("omnia-live-offsets");
    let backend = Client::connect_with(options(
        PartitionerScheme::KafkaJs,
        Some(ConsumerOptions {
            topics: vec![topic.clone()],
            group_id: Some(group.clone()),
        }),
        None,
    ))
    .await?;
    let client: Arc<dyn Endpoint> = MessagingClient::endpoint(&backend).await?;
    let bound = NonZeroUsize::new(BOUND).context("a bound")?;
    let mut consuming = Consuming::start(&client, bound).await;

    // `BOUND` distinct keys in flight, a second record for k0 waiting behind
    // the first, and one more record that waits until a slot frees.
    let mut produced = vec![("k0".to_owned(), "p0".to_owned()), ("k0".to_owned(), "p1".to_owned())];
    for index in 1..=BOUND {
        produced.push((format!("k{index}"), format!("p{}", index + 1)));
    }
    for (key, payload) in &produced {
        client.send(topic.clone(), keyed_message(payload, &[("key", key)])).await?;
    }

    let mut held = Vec::new();
    for _ in 0..BOUND {
        held.push(consuming.next().await?);
    }
    assert!(
        consuming.nothing(Duration::from_secs(1)).await,
        "the record past the in-flight bound waits for a completion"
    );

    let mut keys = HashMap::<&str, usize>::new();
    for record in &held {
        *keys.entry(record.key()).or_default() += 1;
    }
    assert!(keys.values().all(|count| *count == 1), "at most one record per key: {keys:?}");
    assert!(!held.iter().any(|record| record.payload() == b"p1"));

    // completing k0's head frees p1 behind it; a second completion frees a
    // slot for the record past the bound
    let index = held.iter().position(|record| record.payload() == b"p0").context("missing p0")?;
    let first = held.swap_remove(index);
    assert_eq!(first.offset(), 0);
    first.complete(Ok(()));
    held.pop().expect("a held record").complete(Ok(()));

    let mut freed = [consuming.next().await?, consuming.next().await?];
    freed.sort_by_key(Delivery::offset);
    assert_eq!(freed[0].payload(), b"p1", "k0's second record follows its first");
    assert_eq!(freed[0].key(), "k0");
    assert_eq!(freed[1].key(), format!("k{BOUND}"), "the record past the bound takes the slot");
    held.extend(freed);

    for record in held {
        record.complete(Ok(()));
    }
    let next_offset = i64::try_from(produced.len()).expect("produced");
    wait_offset(&group, &topic, next_offset).await?;

    // Five further records. Hold the second back, complete a later one first,
    // and publish once more before completing the record that should wait on
    // that send.
    let phase: Vec<(&str, &str)> =
        vec![("a", "a0"), ("b", "b0"), ("c", "c0"), ("d", "d0"), ("e", "e0")];
    for (key, payload) in &phase {
        client.send(topic.clone(), keyed_message(payload, &[("key", key)])).await?;
    }
    let mut phase_held = Vec::new();
    for _ in 0..phase.len() {
        phase_held.push(consuming.next().await?);
    }
    phase_held.sort_by_key(Delivery::offset);
    assert_eq!(phase_held[0].offset(), next_offset);
    let [a0, b0, c0, d0, e0] = phase_held.try_into().ok().context("five records")?;
    let (offset_b, offset_c, offset_e) = (b0.offset(), c0.offset(), e0.offset());

    d0.complete(Ok(()));
    a0.complete(Ok(()));
    wait_offset(&group, &topic, offset_b).await?;

    b0.complete(Ok(()));
    wait_offset(&group, &topic, offset_c).await?;

    client.send(topic.clone(), keyed_message("side", &[("key", "side")])).await?;
    let side = consuming.next().await?;
    assert_eq!(side.key(), "side");
    c0.complete(Ok(()));
    wait_offset(&group, &topic, offset_e).await?;

    e0.complete(Ok(()));
    wait_offset(&group, &topic, side.offset()).await?;
    let tail = side.offset() + 1;
    side.complete(Ok(()));
    wait_offset(&group, &topic, tail).await?;

    // a record the guest releases ends the consumer with its offset uncommitted
    client.send(topic.clone(), keyed_message("f0", &[("key", "f")])).await?;
    let released = consuming.next().await?;
    assert_eq!(released.offset(), tail);
    let reason = "released f".to_owned();
    released.complete(Err(HandleError::Released { reason, delay: None }));
    let ended = (&mut consuming.task).await.context("the consume task joins")?;
    let error = ended.expect_err("a released record ends the consumer");
    assert!(
        format!("{error:#}").contains(&format!("{topic}[0]@{tail}")),
        "unexpected error: {error:#}"
    );
    assert!(consuming.nothing(Duration::from_millis(100)).await);

    drop(client);
    drop(backend);
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(group_offset(&group, &topic)?, Some(tail), "shutdown keeps the stored offset");
    Ok(())
}

// Both records share a key, so the second is handed over only after the
// first's outcome is in.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs a reachable Kafka broker (KAFKA_BROKERS); run with --run-ignored"]
async fn reject() -> Result<()> {
    let topic = unique("omnia.live.reject");
    create_topic(&topic, 1).await?;
    let group = unique("omnia-live-reject");
    let backend = Client::connect_with(options(
        PartitionerScheme::KafkaJs,
        Some(ConsumerOptions {
            topics: vec![topic.clone()],
            group_id: Some(group.clone()),
        }),
        None,
    ))
    .await?;
    let client: Arc<dyn Endpoint> = MessagingClient::endpoint(&backend).await?;
    let mut consuming = Consuming::start(&client, UNBOUNDED).await;

    for payload in ["r0", "r1"] {
        client.send(topic.clone(), keyed_message(payload, &[("key", "k")])).await?;
    }
    let rejected = consuming.next().await?;
    assert_eq!(rejected.payload(), b"r0");
    rejected.complete(Err(HandleError::Rejected("rejected r0".to_owned())));

    let after = consuming.next().await?;
    assert_eq!(after.payload(), b"r1", "the record behind the rejected one arrives");
    after.complete(Ok(()));
    wait_offset(&group, &topic, 2).await?;
    assert!(!consuming.task.is_finished(), "a rejected record leaves the consumer running");
    Ok(())
}

// The stop lands with one record in flight and a second waiting behind it on
// its key. The first completes and commits. The second, and a third published
// after the stop, are never handed over, so the commit stays before them for
// the restart to redeliver.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs a reachable Kafka broker (KAFKA_BROKERS); run with --run-ignored"]
async fn stop() -> Result<()> {
    let topic = unique("omnia.live.stop");
    create_topic(&topic, 1).await?;
    let group = unique("omnia-live-stop");
    let backend = Client::connect_with(options(
        PartitionerScheme::KafkaJs,
        Some(ConsumerOptions {
            topics: vec![topic.clone()],
            group_id: Some(group.clone()),
        }),
        None,
    ))
    .await?;
    let client: Arc<dyn Endpoint> = MessagingClient::endpoint(&backend).await?;
    let mut consuming = Consuming::start(&client, UNBOUNDED).await;

    for payload in ["s0", "s1"] {
        client.send(topic.clone(), keyed_message(payload, &[("key", "k")])).await?;
    }
    let first = consuming.next().await?;
    assert_eq!(first.payload(), b"s0");
    assert!(
        consuming.nothing(Duration::from_secs(1)).await,
        "the second record waits behind the first"
    );

    consuming.stop();
    client.send(topic.clone(), keyed_message("s2", &[("key", "j")])).await?;
    first.complete(Ok(()));
    let ended = tokio::time::timeout(RECV_TIMEOUT, &mut consuming.task)
        .await
        .context("timed out waiting for the stopped consumer to return")?
        .context("the consume task joins")?;
    ended.context("a stopped consumer returns Ok")?;
    assert!(
        consuming.nothing(Duration::from_millis(100)).await,
        "nothing is handed over after the stop"
    );
    wait_offset(&group, &topic, 1).await?;

    drop(client);
    drop(backend);
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(group_offset(&group, &topic)?, Some(1), "shutdown keeps the stored offset");
    Ok(())
}

// The output topic takes no message over 1 KiB, a limit the client does not
// share, so the 4 KiB send is queued and the broker refuses it. A record is
// committed first: a group with no committed offset starts at the end of the
// partition, so the second backend would otherwise skip the record whatever
// the first did with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs a reachable Kafka broker (KAFKA_BROKERS); run with --run-ignored"]
async fn delivery_failed() -> Result<()> {
    let captured = Captured::install();
    let topic = unique("omnia.live.delivery");
    create_topic(&topic, 1).await?;
    let output = unique("omnia.live.delivery-output");
    create_topic_with(&output, 1, &[("max.message.bytes", "1024")]).await?;
    let group = unique("omnia-live-delivery");
    let consumer = ConsumerOptions {
        topics: vec![topic.clone()],
        group_id: Some(group.clone()),
    };

    let backend =
        Client::connect_with(options(PartitionerScheme::KafkaJs, Some(consumer.clone()), None))
            .await?;
    let client: Arc<dyn Endpoint> = MessagingClient::endpoint(&backend).await?;
    let mut consuming = Consuming::start(&client, UNBOUNDED).await;

    client.send(topic.clone(), keyed_message("d0", &[("key", "d")])).await?;
    consuming.next().await?.complete(Ok(()));
    wait_offset(&group, &topic, 1).await?;

    client.send(topic.clone(), keyed_message("d1", &[("key", "d")])).await?;
    let record = consuming.next().await?;
    assert_eq!(record.offset(), 1);
    client.send(output.clone(), Message::new(vec![b'x'; 4096])).await?;
    record.complete(Ok(()));
    let ended = tokio::time::timeout(RECV_TIMEOUT, &mut consuming.task)
        .await
        .context("timed out waiting for the consumer to end")?
        .context("the consume task joins")?;
    let error = ended.expect_err("a message that fails delivery ends the consumer");
    let error = format!("{error:#}");
    assert!(error.contains(&format!("to {output} failed delivery")), "unexpected error: {error}");
    let topic_field = format!("topic={output:?}");
    let lines = captured.lines();
    assert!(
        lines.iter().any(|line| {
            line.contains("monotonic_counter.delivery_failures=1") && line.contains(&topic_field)
        }),
        "delivery_failures is not counted: {lines:?}"
    );

    drop(client);
    drop(backend);
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(group_offset(&group, &topic)?, Some(1), "the record is not committed");

    let backend =
        Client::connect_with(options(PartitionerScheme::KafkaJs, Some(consumer), None)).await?;
    let client: Arc<dyn Endpoint> = MessagingClient::endpoint(&backend).await?;
    let mut consuming = Consuming::start(&client, UNBOUNDED).await;
    let received = consuming.next().await?;
    assert_eq!(received.offset(), 1, "the record is delivered again");
    assert_eq!(received.payload(), b"d1");
    received.complete(Ok(()));
    wait_offset(&group, &topic, 2).await?;
    Ok(())
}

// The backend's own events, each flattened to `name=value ` text. Installing
// it takes the process's subscriber, which nextest grants by running each
// test in a process of its own. It is global because the producer reports
// deliveries on a thread of its own.
#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<String>>>);

impl Captured {
    fn install() -> Self {
        let captured = Self::default();
        tracing::subscriber::set_global_default(
            tracing_subscriber::registry().with(captured.clone()),
        )
        .expect("this test owns the process's subscriber");
        captured
    }

    fn lines(&self) -> Vec<String> {
        self.0.lock().expect("captured lock").clone()
    }
}

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Captured {
    fn on_event(
        &self, event: &tracing::Event<'_>, _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if !event.metadata().target().starts_with("omnia_kafka") {
            return;
        }
        let mut text = String::new();
        event.record(&mut Flatten(&mut text));
        self.0.lock().expect("captured lock").push(text);
    }
}

struct Flatten<'a>(&'a mut String);

impl tracing::field::Visit for Flatten<'_> {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        let _ = write!(self.0, "{}={value:?} ", field.name());
    }
}

// A record is validated against the schema its header names, not the
// subject's latest: one written under the earlier, permissive version still
// arrives after a stricter version is registered, and one framed under the
// stricter id that fails it is dropped and committed past. The subject's
// compatibility is set to `NONE` first, since under `BACKWARD` no payload
// can be valid under the old schema and invalid under the new.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs Kafka + Schema Registry (KAFKA_BROKERS, KAFKA_REGISTRY_URL); run with --run-ignored"]
async fn registry_id_mismatch() -> Result<()> {
    use schema_registry_client::rest::models::{CompatibilityLevel, ServerConfig};

    let mut subscriber = RegistrySubscriber::connect("omnia.live.registry-mismatch").await?;
    let topic = subscriber.topic.clone();

    let mut compatibility = ServerConfig::new();
    compatibility.compatibility = Some(CompatibilityLevel::None);
    subscriber
        .registry
        .update_config(&format!("{topic}-value"), &compatibility)
        .await
        .map_err(|e| anyhow!("setting compatibility: {e:?}"))?;
    let stricter =
        register_schema(&subscriber.registry, &topic, r#"{"type":"object","required":["v2"]}"#)
            .await?;
    assert_ne!(stricter, subscriber.schema_id);

    let payload = br#"{"hello":"stale"}"#;
    produce_raw(&topic, "invalid", &framed(stricter, payload)).await?;
    produce_raw(&topic, "stale", &framed(subscriber.schema_id, payload)).await?;

    let received = subscriber.next().await?;
    assert_eq!(received.offset(), 1, "the record failing its own schema is dropped");
    assert_eq!(received.payload(), payload, "the header is stripped under the older id");
    received.complete(Ok(()));
    wait_offset(&subscriber.group, &topic, 2).await?;
    Ok(())
}

// The first backend's registry is a local port nothing listens on. The
// second, in the same group, has the real one. An unframed record is
// committed first: a group with no committed offset starts at the end of the
// partition, so the second backend would otherwise skip the framed record
// whatever the first did with it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs Kafka + Schema Registry (KAFKA_BROKERS, KAFKA_REGISTRY_URL); run with --run-ignored"]
async fn registry_outage() -> Result<()> {
    let topic = unique("omnia.live.registry-outage");
    create_topic(&topic, 1).await?;
    let (registry, registry_options) = registry_client();
    let schema_id = register_schema(&registry, &topic, r#"{"type":"object"}"#).await?;
    let group = unique("omnia-live-registry-outage");
    let consumer = ConsumerOptions {
        topics: vec![topic.clone()],
        group_id: Some(group.clone()),
    };

    let port = std::net::TcpListener::bind("127.0.0.1:0")?.local_addr()?.port();
    let unreachable = RegistryOptions {
        url: format!("http://127.0.0.1:{port}"),
        api_key: None,
        api_secret: None,
    };
    let backend = Client::connect_with(options(
        PartitionerScheme::KafkaJs,
        Some(consumer.clone()),
        Some(unreachable),
    ))
    .await?;
    let client: Arc<dyn Endpoint> = MessagingClient::endpoint(&backend).await?;
    let mut consuming = Consuming::start(&client, UNBOUNDED).await;

    produce_raw(&topic, "unframed", br#"{"hello":"unframed"}"#).await?;
    consuming.next().await?.complete(Ok(()));
    wait_offset(&group, &topic, 1).await?;

    let payload = br#"{"hello":"outage"}"#;
    produce_raw(&topic, "framed", &framed(schema_id, payload)).await?;
    let ended = tokio::time::timeout(RECV_TIMEOUT, &mut consuming.task)
        .await
        .context("timed out waiting for the consumer to end")?
        .context("the consume task joins")?;
    let error = ended.expect_err("a record whose schema cannot be fetched ends the consumer");
    let error = format!("{error:#}");
    assert!(error.contains(&format!("{topic}[0]@1")), "unexpected error: {error}");
    assert!(error.contains("registry unavailable"), "unexpected error: {error}");
    assert!(consuming.nothing(Duration::from_millis(100)).await, "no guest sees the record");

    drop(client);
    drop(backend);
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(group_offset(&group, &topic)?, Some(1), "the record is not committed");

    let backend = Client::connect_with(options(
        PartitionerScheme::KafkaJs,
        Some(consumer),
        Some(registry_options),
    ))
    .await?;
    let client: Arc<dyn Endpoint> = MessagingClient::endpoint(&backend).await?;
    let mut consuming = Consuming::start(&client, UNBOUNDED).await;
    let received = consuming.next().await?;
    assert_eq!(received.offset(), 1, "the record is delivered again");
    assert_eq!(received.payload(), payload, "the header is stripped once the schema is fetched");
    received.complete(Ok(()));
    wait_offset(&group, &topic, 2).await?;
    Ok(())
}
