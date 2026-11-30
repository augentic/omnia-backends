# omnia-kafka

[![crates.io](https://img.shields.io/crates/v/omnia-kafka.svg)](https://crates.io/crates/omnia-kafka)
[![docs.rs](https://docs.rs/omnia-kafka/badge.svg)](https://docs.rs/omnia-kafka)

Kafka messaging backend for the Omnia WASI runtime, implementing the `wasi-messaging` interface.

Provides a Kafka producer and consumer backed by `rdkafka`, with optional Confluent Schema Registry integration and custom partitioning.

MSRV: Rust 1.100

## Configuration

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `COMPONENT` | no | `omnia` | Client ID prefix; set it for a meaningful per-deployment client ID |
| `KAFKA_BROKERS` | yes | | Comma-separated broker addresses |
| `KAFKA_USERNAME` | no | | SASL username (enables `SASL_SSL`) |
| `KAFKA_PASSWORD` | no | | SASL password |
| `KAFKA_PARTITIONER` | no | `kafkajs` | Key-to-partition scheme, placing each keyed message by its topic's partition count: `kafkajs` matches the Node and .NET producers, `java` matches Kafka's Java client |
| `KAFKA_TOPICS` | no | | Comma-separated topics for consumer |
| `KAFKA_TOPIC_PREFIX` | no | | Prefix prepended to every produced and consumed topic, and stripped from delivered records |
| `KAFKA_CONSUMER_GROUP` | with `KAFKA_TOPICS` | | Consumer group ID |
| `KAFKA_COMMIT_INTERVAL_MS` | no | `200` | How often processed offsets are committed; bounds how much a restart replays |
| `KAFKA_REGISTRY_URL` | no | | Schema Registry URL |
| `KAFKA_REGISTRY_API_KEY` | no | | Schema Registry API key |
| `KAFKA_REGISTRY_API_SECRET` | no | | Schema Registry API secret |

## Behaviour

### Consuming

Each record reaches the guest with `metadata` carrying the record's headers, and `key`, `source-partition`, `offset` and `timestamp`, which replace any header of the same name. A guest that forwards a record's metadata keeps its key, and sends the other three on as headers, which the next consumer replaces with its own record's. At most 64 records are being handled at once, or fewer where the handler takes fewer. Records sharing a key are handled one at a time in offset order; records with different keys run concurrently.

With a registry configured, a payload that carries the Confluent wire-format header (first byte `0x00`, then a big-endian schema id) is unwrapped and validated against the schema its header names, fetched by id and kept for the life of the process. A payload without the header is passed through untouched, with one `warn` per topic. A framed record the guest must not see is dropped without running a guest, logged at `error`, counted as `discarded_messages` with a `reason`, and committed past:

| `reason` | When |
|----------|------|
| `unknown_schema` | The registry has no schema under the header's id (404) |
| `invalid_schema` | The registry's schema is not JSON, or is not a JSON Schema the backend can compile |
| `invalid_payload` | The payload is not JSON, or fails its schema |

A framed record whose schema cannot be fetched is not dropped. It ends the consumer before any guest sees it, and the restart delivers it again (see [Failure and shutdown](#failure-and-shutdown)). A fetch fails this way when the registry cannot be reached, times out (5 s per request), or answers with any error other than 404, such as a 401 once its credentials are rotated. A failed connection, a timeout, or a 408, 429, 500, 502, 503 or 504 answer is retried twice first. Each restart begins with no schemas cached, so until the registry answers, the first framed record on any topic ends the consumer again.

Records needing the same schema wait on one fetch. A fetch that fails is logged once with the registry's status and body, fails every record waiting on it, and is not cached: the next record with that id fetches again. Because decoding is decided by the header alone, a topic whose payloads are binary and can start with `0x00` must not be consumed with a registry configured.

### Offsets

Delivery is at-least-once. A record's offset is eligible to commit once the guest's handler has returned `Ok`, or the guest has rejected the record, and every message the guest sent before returning has been acknowledged by the broker. Offsets are committed every `KAFKA_COMMIT_INTERVAL_MS`, so a crash or redeploy replays at most that much input plus the records still waiting on a broker acknowledgement; guests must tolerate seeing a record twice.

### Producing

`send` returns once librdkafka has queued the message; an `Err` means nothing was sent, and is counted as `publish_refused` with a `reason`. Delivery happens in the background with librdkafka's retries, up to 120 s. A message the broker refuses, or does not acknowledge in that time, is logged with its key and counted as `delivery_failures`. While a consumer is running, the record that produced it is left uncommitted and the consumer ends, so a restart replays from the committed offset and the guest sends the message again. A message sent outside a handler while the consumer runs ends it the same way. A message with no `metadata["key"]` is sent with a null key. Every other metadata entry is sent as a header of the same name, so the message's content type travels as `content-type`. `request` fails with `unsupported`.

With a registry configured, the first send to a topic looks up the latest schema under `<topic>-value` and keeps the answer for the life of the process, so a new schema version is picked up on restart. A topic with no subject (404) sends unframed, with one `warn`. Otherwise the payload is validated and framed, or refused:

| `reason` | When |
|----------|------|
| `refused` | librdkafka would not queue it: queue full after one retry, or too large |
| `registry_unavailable` | The registry could not be reached, timed out, or answered with an error other than 404; not cached, so the next send asks again |
| `invalid_schema` | The subject's schema is not JSON, or is not a JSON Schema the backend can compile |
| `invalid_payload` | The payload is not JSON, or fails the topic's schema; logged at `error` with the validation errors |

A guest that passes the error up fails its record: a release ends the consumer, and a reject is committed past (below). A guest that handles it and returns `Ok` has its record committed.

### Failure and shutdown

A record the guest rejects, as one no redelivery can handle, is committed past and counted as `discarded_messages` with `reason` `rejected`. The host has already logged it.

Any other record the guest does not handle ends the consumer, and the process exits non-zero for the orchestrator to restart. That is a record the guest released, one whose handler trapped or timed out, or one the host could not load or instantiate a guest for. The record's offset was never stored, so the restart redelivers it, and everything after it, from the committed offset; a record that fails this way every time blocks its partition until the guest is fixed. A framed record whose schema cannot be fetched (above) ends the consumer the same way. So does a message that fails delivery while the consumer runs (see [Producing](#producing)): the record that sent it is never committed. A fatal consumer error (librdkafka has given up on the consumer) ends the consumer too. Transient errors are logged and retried by librdkafka.

When the host stops, the consumer pulls no more records and hands the guest none it has not already handed over. It waits for the records the guest holds, then returns. A record it pulled but did not hand over was never done, so the restart redelivers it, and everything after it, from the committed offset. On shutdown the producer is flushed for up to 10 s and the consumer commits what it has stored.

### Counters

| Counter | Attributes | Counts |
|---------|------------|--------|
| `discarded_messages` | `topic`, `reason` | A record dropped without running a guest, or one the guest rejected (`reason` `rejected`) |
| `publish_refused` | `topic`, `reason` | A send that returned `Err` to the guest |
| `delivery_failures` | `topic` | Queued message the broker refused, or did not acknowledge within 120 s; it ends a running consumer, and the log line carries the key |

### Gauges

Emitted at `trace` level, like the runtime's pool gauges, whenever either changes.

| Gauge | Measures |
|-------|----------|
| `kafka_in_flight` | Records with the host, out of 64, or fewer where the handler takes fewer. Pinned at that count under lag: the slot count is the limit |
| `kafka_parked` | Records pulled and waiting behind a key already in flight, out of a 4096-record backlog. Climbing while `kafka_in_flight` is low: fewer distinct keys than slots |

## Usage

Bind the backend in your host's `runtime!` map — the guest `.wasm` is untouched
(see the [Production Backends guide](https://github.com/augentic/omnia/blob/main/docs/guides/production-backends.md)):

```rust,ignore
use omnia_kafka::Client as Kafka;
use omnia_wasi_messaging::WasiMessaging;

omnia::runtime!({
    hosts: {
        WasiMessaging: Kafka,
    }
});
```

For direct or embedded use, connect it yourself:

```rust,ignore
use omnia::Connect;
use omnia_kafka::Client;

let options = omnia_kafka::ConnectOptions::load_env()?;
let client = Client::connect_with(options).await?;
```

## Live tests

[`tests/live.rs`](tests/live.rs) exercises the `wasi-messaging` boundary against a
real broker, with the test playing the host's `Handler`: keyed sends must
land where each scheme's own producer puts them, under both the `kafkajs`
and `java` schemes, on topics of 6 and 24 partitions, and (when a Schema
Registry is reachable)
framed sends must carry the Confluent wire format and decode back through
`consume`, a record framed under an id the registry does not have is
dropped and committed past, an unframed payload on a topic that has a
schema is delivered unchanged, and a record is validated against the schema
its header names rather than the subject's latest (one failing its own
schema is dropped). `registry_outage` points one backend at a registry that
is not there and checks that a framed record ends its consumer before any
guest sees it, with the commit stopped before it, then that a backend in
the same group that can reach the registry receives it. `at_least_once`
completes delivered records in various orders and checks what is delivered
and what is committed, then releases one record and checks that the
consumer ends with the commit stopped before it. `reject` rejects one
record and checks that the commit moves past it, the consumer keeps
running, and the record behind it on its key still arrives.
`stop` stops the handler with one record in flight and another waiting
behind it on its key, then checks that the consumer returns once the first
completes, hands over nothing more, and keeps the commit before the record
that waited.
`headers` sends a message whose metadata holds a content type, a
correlation id and a `partition` entry, then checks that the record
carries all three as headers and no `key` header, lands where its key puts
it, and reaches the handler with all three.
`delivery_failed` sends a message larger than its output topic takes while
handling a record, then checks that the consumer ends with an error, that
`delivery_failures` is counted, and that the commit stays before the
record, which a backend in the same group receives again.
The tests are `#[ignore]`d so they never run in CI; run them explicitly:

```bash
# One container provides both the broker and a schema registry:
docker run -d --name redpanda -p 9092:9092 -p 8081:8081 \
  redpandadata/redpanda:latest redpanda start --mode dev-container --smp 1 \
  --kafka-addr PLAINTEXT://0.0.0.0:9092 \
  --advertise-kafka-addr PLAINTEXT://localhost:9092 \
  --schema-registry-addr 0.0.0.0:8081

KAFKA_BROKERS=localhost:9092 KAFKA_REGISTRY_URL=http://localhost:8081 \
  cargo nextest run -p omnia-kafka --run-ignored all
```

## License

MIT OR Apache-2.0
