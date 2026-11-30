//! Live `omnia:blobstore` for the MongoDB backend, where containers map to
//! collections: the `omnia_test::contract::blob` rows and the conditional
//! writes from a real guest. Beside them, what no guest reaches:
//!
//! - first writes of one name racing from many tasks;
//! - a document the backend cannot read failing its container's listing;
//! - a write of exactly the backend's limit.
//!
//! `#[ignore]`d so it never touches the network in CI. Run against a reachable
//! MongoDB (`MONGODB_URL`, including a default database):
//! `cargo nextest run -p omnia-mongodb --all-features --run-ignored all`.

#![cfg(not(target_arch = "wasm32"))]

use std::sync::Arc;

use anyhow::Result;
use bytes::Bytes;
use mongodb::bson;
use omnia::{Connect, ExitStatus};
use omnia_mongodb::{Client, ConnectOptions};
use omnia_test::host::{Backends, Deployment};
use omnia_wasi_blobstore::{BlobStoreClient, WasiBlobStore};
use tokio::task::JoinSet;

// Every blobstore program in `crates/test-programs` must have a matching
// test here; a new program without one fails to compile.
test_programs::foreach_blobstore!();

// A failed run leaves its containers behind, so each run scopes the rows'
// containers by its process id.
fn scope() -> String {
    format!("omnia-live-{}", std::process::id())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs a reachable MongoDB (MONGODB_URL); run with --run-ignored"]
async fn blobstore_blob_store() -> Result<()> {
    let client = <Client as Connect>::connect().await?;
    let scope = scope();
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs a reachable MongoDB (MONGODB_URL); run with --run-ignored"]
async fn blobstore_conditional() -> Result<()> {
    let client = <Client as Connect>::connect().await?;
    let scope = scope();
    let backends = Backends::defaults().await.blobstore(client.clone());

    let status = Deployment::new()
        .guest("guest", test_programs::BLOBSTORE_CONDITIONAL)
        .args([scope.as_str()])
        .run_host::<WasiBlobStore, _>(backends.clone())
        .await?;
    assert_eq!(status, ExitStatus::SUCCESS, "guest failed");

    // the last write that took effect is the one stored
    let conditional = format!("{scope}-conditional");
    assert_eq!(backends.object(&conditional, "doc").await, Some(b"third".to_vec()));
    client.delete_container(conditional).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live: needs a reachable MongoDB (MONGODB_URL); run with --run-ignored"]
async fn racing_writes() -> Result<()> {
    let client = <Client as Connect>::connect().await?;
    let name = format!("{}-racing", scope());
    let container = client.create_container(name.clone()).await?;

    let mut writes = JoinSet::new();
    for task in 0..16_u8 {
        let container = Arc::clone(&container);
        writes.spawn(async move {
            for object in 0..20 {
                let data = Bytes::from(vec![task]);
                let written = container.write_data(format!("object-{object:02}"), data, None);
                written.await?.expect("an unconditional write");
            }
            anyhow::Ok(())
        });
    }
    writes.join_all().await.into_iter().collect::<Result<()>>()?;

    let listed = container.list_objects(String::new(), None).await?;
    let names: Vec<_> = listed.objects.into_iter().map(|object| object.name).collect();
    let expected: Vec<_> = (0..20).map(|object| format!("object-{object:02}")).collect();
    assert_eq!(names, expected, "each name is listed once");
    for name in expected {
        container.delete_object(name.clone(), None).await?.expect("an unconditional delete");
        assert!(!container.has_object(name.clone()).await?, "`{name}` outlived one delete");
    }
    client.delete_container(name).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs a reachable MongoDB (MONGODB_URL); run with --run-ignored"]
async fn unreadable_object() -> Result<()> {
    let client = <Client as Connect>::connect().await?;
    let name = format!("{}-unreadable", scope());
    let container = client.create_container(name.clone()).await?;
    let written = container.write_data("whole".to_owned(), Bytes::from_static(b"whole"), None);
    written.await?.expect("an unconditional write");

    // a document without `size`, written past the backend
    let raw = mongodb::Client::with_uri_str(ConnectOptions::load_env()?.uri).await?;
    let db = raw.default_database().expect("MONGODB_URL names a default database");
    let malformed = bson::doc! { "_id": "malformed", "data": "", "modified_at": 0, "etag": "" };
    db.collection::<bson::Document>(&name).insert_one(malformed).await?;

    let listed = container.list_objects(String::new(), None).await;
    assert!(listed.is_err(), "a listing skipped the malformed document: {listed:?}");
    client.delete_container(name).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs a reachable MongoDB (MONGODB_URL); run with --run-ignored"]
async fn oversized_write() -> Result<()> {
    let client = <Client as Connect>::connect().await?;
    let max_bytes = client.limits().max_bytes;
    assert_eq!(max_bytes, 16_711_680, "16 MiB minus 64 KiB");

    let name = format!("{}-oversized", scope());
    let container = client.create_container(name.clone()).await?;
    let data = Bytes::from(vec![7; usize::try_from(max_bytes)?]);
    let written = container.write_data("largest".to_owned(), data.clone(), None);
    written.await?.expect("an unconditional write");
    let stored = container.get_data("largest".to_owned(), 0..u64::MAX).await?;
    assert_eq!(stored, Some(data), "the largest write read back whole");
    client.delete_container(name).await
}
