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

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use async_nats::jetstream::{self, kv};
use futures::StreamExt;
use omnia::{Connect, ExitStatus};
use omnia_nats::{Client, ConnectOptions};
use omnia_test::host::{Backends, Deployment};
use omnia_wasi_blobstore::{BlobStoreClient, WasiBlobStore};
use omnia_wasi_keyvalue::{
    Bucket, Entry, Error, KeyValueClient, Lifetime, Precondition, WasiKeyValue,
};
use omnia_wasi_messaging::{Endpoint, Error as MessagingError, Message, MessagingClient};
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout};

// Every keyvalue and blobstore program in `crates/test-programs` must have a
// matching test here; a new program without one fails to compile.
test_programs::foreach_keyvalue!();
test_programs::foreach_blobstore!();

const LEGACY: &str = "omnia-legacy";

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

// Receiving a marker on the silent topic confirms the broker installed the
// subscription before requests arrive on the second connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs a reachable NATS server (NATS_ADDR); run with --run-ignored"]
async fn request_unanswered() -> Result<()> {
    let prefix = format!("{}.", unique("omnia.live"));
    let mut options = ConnectOptions::load_env()?;
    options.topic_prefix = Some(prefix.clone());
    let nats = async_nats::connect(&options.address).await?;
    let backend = Client::connect_with(options).await?;
    let requester: Arc<dyn Endpoint> = MessagingClient::endpoint(&backend).await?;

    let silent = "guest.silent";
    let subject = format!("{prefix}{silent}");
    let mut subscriber = nats.subscribe(subject.clone()).await?;
    nats.publish(subject, "ready".into()).await?;
    let guard = Duration::from_secs(2);
    let marker = timeout(guard, subscriber.next())
        .await
        .context("timed out waiting for subscription readiness")?
        .context("subscription closed before the readiness marker arrived")?;
    assert_eq!(marker.payload.as_ref(), b"ready");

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

// A collision-resistant suffix so parallel runs never share a live key.
fn unique(prefix: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("{prefix}-{}-{nanos}", std::process::id())
}
