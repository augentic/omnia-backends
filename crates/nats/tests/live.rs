//! Live publish and request, key-value, and blob containers for the NATS
//! backend, driven through the `omnia:messaging`, `omnia:keyvalue`, and
//! `omnia:blobstore` host boundaries.
//!
//! Beside the `omnia_test::contract::state` and `omnia_test::contract::blob`
//! rows and the refused conditional writes from a real guest, the key-value
//! tests cover what no guest row reaches:
//!
//! - the atomics, and their revision retry loop under contention;
//! - a bucket made without per-message TTL taking one when opened.
//!
//! `#[ignore]`d so it never touches the network in CI. The state rows empty
//! the `default` and `second` buckets first, so run against a local server
//! (`nats-server -js`, then `NATS_ADDR=localhost:4222`):
//! `cargo nextest run -p omnia-nats --all-features --run-ignored all`.

#![cfg(not(target_arch = "wasm32"))]

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use async_nats::jetstream::{self, kv};
use async_nats::{HeaderMap, HeaderValue, Subscriber};
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt};
use omnia::{Connect, ExitStatus};
use omnia_nats::{Client, ConnectOptions};
use omnia_test::host::{Backends, Deployment};
use omnia_wasi_blobstore::{BlobStoreClient, WasiBlobStore};
use omnia_wasi_keyvalue::{
    Bucket, Entry, Error, KeyValueClient, Lifetime, Precondition, WasiKeyValue,
};
use omnia_wasi_messaging::{
    Endpoint, Error as MessagingError, HandleError, Handler, Message, MessagingClient, Metadata,
};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout};

// Every keyvalue and blobstore program in `crates/test-programs` must have a
// matching test here; a new program without one fails to compile.
test_programs::foreach_keyvalue!();
test_programs::foreach_blobstore!();

const LEGACY: &str = "omnia-legacy";

// NATS also carries names outside the portable lowercase subset.
const ENTRIES: [(&str, &str); 2] =
    [("trace-id", "4bf92f3577b34da6"), ("Mixed_Case", "a value: with spaces, and punctuation!")];

async fn connect(mut options: ConnectOptions, buckets: &[&str]) -> Result<Client> {
    options.buckets = buckets.iter().map(|&bucket| bucket.to_owned()).collect();
    Client::connect_with(options).await
}

async fn empty(bucket: &Arc<dyn Bucket>) -> Result<()> {
    for key in bucket.keys().await? {
        assert_eq!(bucket.delete(key, None).await?, Ok(()), "an unconditioned delete");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs a reachable NATS server (NATS_ADDR); run with --run-ignored"]
async fn publish() -> Result<()> {
    let backend = <Client as Connect>::connect().await?;
    let producer: Arc<dyn Endpoint> = MessagingClient::endpoint(&backend).await?;

    producer.send("omnia.live".to_owned(), Message::new(b"omnia-live".to_vec())).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs a reachable NATS server (NATS_ADDR); run with --run-ignored"]
async fn request_unanswered() -> Result<()> {
    let (prefix, nats, requester) = prefixed(None).await?;
    let silent = "guest.silent";
    let _subscriber = subscribed(&nats, format!("{prefix}{silent}")).await?;

    let guard = Duration::from_secs(2);
    let short = Duration::from_millis(200);
    for (topic, reply_timeout, earliest, latest) in [
        ("guest.unheard", Some(short), Duration::ZERO, guard),
        (silent, Some(short), short / 2, guard),
        (silent, None, Duration::from_secs(8), Duration::from_secs(15)),
    ] {
        let request =
            requester.request(topic.to_owned(), Message::new(b"ping".to_vec()), reply_timeout);
        let start = Instant::now();
        let err = timeout(latest, request)
            .await
            .with_context(|| {
                format!("request to `{topic}` with {reply_timeout:?} outlived {latest:?}")
            })?
            .expect_err("an unanswered request");
        let elapsed = start.elapsed();
        assert!(
            elapsed >= earliest,
            "request to `{topic}` with {reply_timeout:?} took {elapsed:?}"
        );
        let err = MessagingError::from(err);
        let MessagingError::Unavailable(detail) = err else {
            panic!("expected unavailable for `{topic}`, got {err:?}");
        };
        assert!(detail.contains(topic), "missing guest topic `{topic}` in {detail:?}");
        assert!(!detail.contains(&prefix), "broker prefix in {detail:?}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs a reachable NATS server (NATS_ADDR); run with --run-ignored"]
async fn metadata() -> Result<()> {
    let topic = "guest.metadata";
    let (prefix, nats, sender) = prefixed(None).await?;
    let mut subscriber = subscribed(&nats, format!("{prefix}{topic}")).await?;

    sender.send(topic.to_owned(), with_metadata(&ENTRIES)).await?;
    let received = next(&mut subscriber).await?;
    let headers = received.headers.context("a message without headers")?;
    for (name, value) in ENTRIES {
        assert_eq!(headers.get(name).map(HeaderValue::as_str), Some(value), "header `{name}`");
    }
    assert_eq!(headers.iter().count(), ENTRIES.len(), "{headers:?}");
    Ok(())
}

// `consume` gives no signal once the server holds its subscription, so the
// raw client publishes until the handler records a delivery.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs a reachable NATS server (NATS_ADDR); run with --run-ignored"]
async fn delivery() -> Result<()> {
    let topic = "guest.delivery";
    let (prefix, nats, consumer) = prefixed(Some(vec![topic.to_owned()])).await?;
    let (recorder, mut delivered, stop) = Recorder::new();
    let consuming = tokio::spawn(consumer.consume(Arc::new(recorder)));

    let mut headers = HeaderMap::new();
    for (name, value) in ENTRIES {
        headers.insert(name, value);
    }
    let subject = format!("{prefix}{topic}");
    let reply = format!("{prefix}guest.reply");
    let deliver = async {
        loop {
            nats.publish_with_reply_and_headers(
                subject.clone(),
                reply.clone(),
                headers.clone(),
                "delivered".into(),
            )
            .await?;
            if let Ok(message) = timeout(Duration::from_millis(100), delivered.recv()).await {
                return message.context("consumer stopped before delivery");
            }
        }
    };
    let message = timeout(Duration::from_secs(5), deliver).await.context("nothing delivered")??;

    assert_eq!(message.topic, topic);
    assert_eq!(message.payload, b"delivered");
    assert_eq!(message.metadata, Some(as_metadata(&ENTRIES)));
    assert_eq!(message.reply, Some(reply));

    stop.send_replace(true);
    let joined =
        timeout(Duration::from_secs(2), consuming).await.context("consumer did not stop")?;
    joined.context("consumer task failed")?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs a reachable NATS server (NATS_ADDR); run with --run-ignored"]
async fn request_metadata() -> Result<()> {
    let topic = "guest.echo";
    let (prefix, nats, requester) = prefixed(None).await?;
    let mut responder = subscribed(&nats, format!("{prefix}{topic}")).await?;
    let echo = tokio::spawn(async move {
        let request = next(&mut responder).await?;
        let reply = request.reply.context("a request without a reply address")?;
        let headers = request.headers.context("a request without headers")?;
        nats.publish_with_headers(reply, headers, request.payload).await?;
        nats.flush().await?;
        anyhow::Ok(())
    });

    let message = with_metadata(&ENTRIES);
    let reply = requester.request(topic.to_owned(), message, Some(Duration::from_secs(2))).await?;
    echo.await??;
    assert_eq!(reply.payload, b"omnia-live");
    assert_eq!(reply.metadata, Some(as_metadata(&ENTRIES)));
    Ok(())
}

// Every call shares the backend's one connection, which keeps their order, so
// a refused entry that went out would reach the subscriber before the marker.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs a reachable NATS server (NATS_ADDR); run with --run-ignored"]
async fn uncarried_metadata() -> Result<()> {
    let topic = "guest.refused";
    let (prefix, nats, sender) = prefixed(None).await?;
    let mut subscriber = subscribed(&nats, format!("{prefix}{topic}")).await?;

    let secret = "a-secret";
    for (name, value) in [
        ("", secret),
        ("bad name", secret),
        ("bad\tname", secret),
        ("caf\u{e9}", secret),
        ("a:b", secret),
        ("carriage", "a-secret\rvalue"),
        ("newline", "a-secret\nvalue"),
    ] {
        let entries = [("trace-id", "valid"), (name, value)];
        let sent = sender.send(topic.to_owned(), with_metadata(&entries)).await;
        let short = Some(Duration::from_millis(200));
        let requested = sender.request(topic.to_owned(), with_metadata(&entries), short).await;
        for (call, result) in [("send", sent), ("request", requested.map(drop))] {
            let err = MessagingError::from(result.expect_err("an entry NATS cannot carry"));
            let MessagingError::Unsupported(detail) = err else {
                panic!("expected unsupported from {call} with {name:?}, got {err:?}");
            };
            assert!(detail.contains(&format!("{name:?}")), "{call} with {name:?}: {detail:?}");
            assert!(!detail.contains(secret), "{call} with {name:?}: {detail:?}");
        }
    }

    sender.send(topic.to_owned(), Message::new(b"marker".to_vec())).await?;
    let first = next(&mut subscriber).await?;
    assert_eq!(first.payload.as_ref(), b"marker");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: empties the `default` and `second` buckets of a local NATS server (NATS_ADDR); run with --run-ignored"]
async fn keyvalue_state_store() -> Result<()> {
    let client = connect(ConnectOptions::load_env()?, &["default", "second"]).await?;
    for name in ["default", "second"] {
        empty(&client.open_bucket(name.to_owned()).await?).await?;
    }
    let backends = Backends::defaults().await.keyvalue(client);

    let status = Deployment::new()
        .guest("guest", test_programs::KEYVALUE_STATE_STORE)
        .run_host::<WasiKeyValue, _>(backends.clone())
        .await?;
    assert_eq!(status, ExitStatus::SUCCESS, "guest failed");

    // the guest's bytes are stored as they are, and the deadline expires them
    assert_eq!(backends.state("host.raw").await, Some(b"raw".to_vec()));
    assert_eq!(backends.state("host.persist").await, Some(b"kept".to_vec()));
    assert_eq!(backends.state("host.expiring").await, None);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs a reachable NATS server (NATS_ADDR); run with --run-ignored"]
async fn keyvalue_atomics() -> Result<()> {
    let client = connect(ConnectOptions::load_env()?, &["omnia-live"]).await?;
    let bucket = client.open_bucket("omnia-live".to_owned()).await?;

    // counters are decimal text
    let counter = unique("counter");
    assert_eq!(bucket.increment(counter.clone(), 5, None).await?, 5);
    assert_eq!(bucket.increment(counter.clone(), -2, None).await?, 3);
    assert_eq!(bucket.get(counter).await?.map(|entry| entry.value), Some(b"3".to_vec()));

    // a revision is the sequence of the message that holds the entry
    let pointer = unique("pointer");
    let forever = Lifetime::Replace(None);
    let absent = Some(Precondition::Absent);
    let first = bucket.set(pointer.clone(), b"first".to_vec(), forever, absent.clone()).await?;
    let first = first.expect("an absent key takes the write");
    let stale = bucket.set(pointer.clone(), b"lost".to_vec(), forever, absent).await?;
    let found = Entry {
        value: b"first".to_vec(),
        revision: first.clone(),
    };
    assert_eq!(stale, Err(Some(found)));

    let matching = Some(Precondition::Matches(first.clone()));
    let second =
        bucket.set(pointer.clone(), b"second".to_vec(), Lifetime::Keep(None), matching).await?;
    let second = second.expect("the matching revision takes the write");
    let moved = bucket.delete(pointer.clone(), Some(first)).await?;
    assert!(matches!(&moved, Err(Some(entry)) if entry.value == b"second"), "{moved:?}");
    assert_eq!(bucket.delete(pointer.clone(), Some(second)).await?, Ok(()));
    assert_eq!(bucket.get(pointer).await?, None);

    let text = unique("text");
    bucket.set(text.clone(), b"not a number".to_vec(), forever, None).await?.expect("set");
    let err = bucket.increment(text, 1, None).await.expect_err("a non-counter increments");
    assert!(matches!(err.downcast_ref::<Error>(), Some(Error::Invalid(_))), "{err}");

    let spaced = bucket.set("not portable".to_owned(), b"v".to_vec(), forever, None).await;
    let err = spaced.expect_err("a space");
    assert!(matches!(err.downcast_ref::<Error>(), Some(Error::Invalid(_))), "{err}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: needs a reachable NATS server (NATS_ADDR); run with --run-ignored"]
async fn keyvalue_contention() -> Result<()> {
    let client = connect(ConnectOptions::load_env()?, &["omnia-live"]).await?;
    let bucket = client.open_bucket("omnia-live".to_owned()).await?;

    let counter = unique("counter");
    let mut increments = JoinSet::new();
    for _ in 0..16 {
        let (bucket, counter) = (Arc::clone(&bucket), counter.clone());
        increments.spawn(async move { bucket.increment(counter, 1, None).await });
    }
    let mut observed = increments.join_all().await.into_iter().collect::<Result<Vec<_>>>()?;
    observed.sort_unstable();
    assert_eq!(observed, (1..=16).collect::<Vec<i64>>(), "every increment lands exactly once");

    let pointer = unique("pointer");
    let seeded = bucket.set(pointer.clone(), b"seed".to_vec(), Lifetime::Replace(None), None);
    let seed = seeded.await?.expect("an unconditioned write");
    let mut writes = JoinSet::new();
    for i in 0..8_u8 {
        let (bucket, pointer) = (Arc::clone(&bucket), pointer.clone());
        let matching = Some(Precondition::Matches(seed.clone()));
        writes.spawn(
            async move { bucket.set(pointer, vec![i], Lifetime::Keep(None), matching).await },
        );
    }
    let written = writes.join_all().await.into_iter().collect::<Result<Vec<_>>>()?;
    assert_eq!(written.iter().filter(|write| write.is_ok()).count(), 1, "{written:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: replaces the `omnia-legacy` bucket of a local NATS server (NATS_ADDR); run with --run-ignored"]
async fn keyvalue_upgrade() -> Result<()> {
    let options = ConnectOptions::load_env()?;
    let jetstream = jetstream::new(async_nats::connect(&options.address).await?);
    if jetstream.get_key_value(LEGACY).await.is_ok() {
        jetstream.delete_key_value(LEGACY).await?;
    }
    let config = kv::Config {
        bucket: LEGACY.to_owned(),
        history: 1,
        ..kv::Config::default()
    };
    jetstream.create_key_value(config).await?;

    let bucket = connect(options, &[LEGACY]).await?.open_bucket(LEGACY.to_owned()).await?;
    let expiring = Lifetime::Replace(Some(Duration::from_secs(1)));
    bucket.set("expiring".to_owned(), b"v".to_vec(), expiring, None).await?.expect("set");

    let stream = jetstream.get_stream(format!("KV_{LEGACY}")).await?;
    assert!(stream.cached_info().config.allow_message_ttl, "the bucket kept no per-message TTL");
    Ok(())
}

// A failed run leaves its object stores behind, so each run scopes the rows'
// containers by its process id.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: creates object stores on a local NATS server (NATS_ADDR); run with --run-ignored"]
async fn blobstore_blob_store() -> Result<()> {
    let client = <Client as Connect>::connect().await?;
    let scope = format!("omnia-live-{}", std::process::id());
    let backends = Backends::defaults().await.blobstore(client.clone());

    let status = Deployment::new()
        .guest("guest", test_programs::BLOBSTORE_BLOB_STORE)
        .args([scope.as_str()])
        .run_host::<WasiBlobStore, _>(backends.clone())
        .await?;
    assert_eq!(status, ExitStatus::SUCCESS, "guest failed");

    // the guest's bytes are stored as they are
    let host = format!("{scope}-host");
    assert_eq!(backends.object(&host, "raw").await, Some(b"raw".to_vec()));
    client.delete_container(host).await
}

// The object store's client library has no conditional write, so the guest
// expects both preconditions refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: creates object stores on a local NATS server (NATS_ADDR); run with --run-ignored"]
async fn blobstore_conditional() -> Result<()> {
    let client = <Client as Connect>::connect().await?;
    let scope = format!("omnia-live-{}", std::process::id());
    let backends = Backends::defaults().await.blobstore(client.clone());

    let status = Deployment::new()
        .guest("guest", test_programs::BLOBSTORE_CONDITIONAL)
        .args([scope.as_str(), "absent", "matches"])
        .run_host::<WasiBlobStore, _>(backends.clone())
        .await?;
    assert_eq!(status, ExitStatus::SUCCESS, "guest failed");

    // the last write that took effect is the one stored
    let conditional = format!("{scope}-conditional");
    assert_eq!(backends.object(&conditional, "doc").await, Some(b"third".to_vec()));
    client.delete_container(conditional).await
}

// A backend whose topics sit under a prefix of its own, with a raw client on
// the same server.
async fn prefixed(
    topics: Option<Vec<String>>,
) -> Result<(String, async_nats::Client, Arc<dyn Endpoint>)> {
    let prefix = format!("{}.", unique("omnia.live"));
    let mut options = ConnectOptions::load_env()?;
    options.topic_prefix = Some(prefix.clone());
    options.topics = topics;
    let nats = async_nats::connect(&options.address).await?;
    let backend = Client::connect_with(options).await?;
    let endpoint = MessagingClient::endpoint(&backend).await?;
    Ok((prefix, nats, endpoint))
}

fn as_metadata(entries: &[(&str, &str)]) -> Metadata {
    entries.iter().map(|&(name, value)| (name.to_owned(), value.to_owned())).collect()
}

fn with_metadata(entries: &[(&str, &str)]) -> Message {
    let mut message = Message::new(b"omnia-live".to_vec());
    message.metadata = Some(as_metadata(entries));
    message
}

// A subscriber the server already holds. A connection's own commands keep
// their order, so a marker it publishes arrives only once the server has the
// subscription, ahead of anything another connection sends after it.
async fn subscribed(nats: &async_nats::Client, subject: String) -> Result<Subscriber> {
    let mut subscriber = nats.subscribe(subject.clone()).await?;
    nats.publish(subject, "ready".into()).await?;
    let marker = next(&mut subscriber).await?;
    assert_eq!(marker.payload.as_ref(), b"ready");
    Ok(subscriber)
}

async fn next(subscriber: &mut Subscriber) -> Result<async_nats::Message> {
    timeout(Duration::from_secs(2), subscriber.next())
        .await
        .context("timed out waiting for a message")?
        .context("subscription closed")
}

// The host's side of the seam: each delivery is handled at once and passed to
// the test, until the test stops it.
struct Recorder {
    sender: mpsc::UnboundedSender<Message>,
    stopped: watch::Receiver<bool>,
}

impl Recorder {
    fn new() -> (Self, mpsc::UnboundedReceiver<Message>, watch::Sender<bool>) {
        let (sender, delivered) = mpsc::unbounded_channel();
        let (stop, stopped) = watch::channel(false);
        (Self { sender, stopped }, delivered, stop)
    }
}

impl Handler for Recorder {
    fn handle(&self, message: Message) -> BoxFuture<'static, Result<(), HandleError>> {
        let _ = self.sender.send(message);
        async { Ok(()) }.boxed()
    }

    fn max_in_flight(&self) -> NonZeroUsize {
        NonZeroUsize::MIN
    }

    fn stopped(&self) -> BoxFuture<'static, ()> {
        let mut stopped = self.stopped.clone();
        async move {
            let _ = stopped.wait_for(|&stop| stop).await;
        }
        .boxed()
    }
}

// A collision-resistant suffix so parallel runs never share a live key.
fn unique(prefix: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("{prefix}-{}-{nanos}", std::process::id())
}
