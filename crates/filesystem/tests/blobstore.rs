//! The filesystem backend at the `omnia:blobstore` host boundary, against a
//! temporary directory. The `omnia_test::contract::blob` rows and the
//! conditional writes run from a real guest. The rest is what no guest
//! reaches:
//!
//! - a write through a handle whose container was deleted since;
//! - the names the backend refuses;
//! - conditional writes racing through handles of one client, through two
//!   clients over one root, as two host processes are, and through names that
//!   differ only in case;
//! - a nested name after its parent's deletion;
//! - an etag outliving the client that wrote it, and a file changed behind
//!   the backend.
//!
//! No service, so it runs in CI.

#![cfg(not(target_arch = "wasm32"))]

use std::fs::File;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use omnia::ExitStatus;
use omnia_test::host::{Backends, Deployment};
use omnia_wasi_blobstore::{BlobStoreClient, Container, Error, Etag, Precondition, WasiBlobStore};
use tempfile::TempDir;
use tokio::task::JoinSet;

// Every blobstore program in `crates/test-programs` must have a matching
// test here; a new program without one fails to compile.
test_programs::foreach_blobstore!();

fn client(root: &TempDir) -> omnia_filesystem::Client {
    omnia_filesystem::Client::open(root.path()).expect("open")
}

async fn snapshots(client: &omnia_filesystem::Client) -> Arc<dyn Container> {
    client.create_container("snapshots".to_string()).await.expect("create container")
}

async fn write(container: &Arc<dyn Container>, name: &str, data: &'static [u8]) -> Etag {
    let written = container.write_data(name.to_owned(), Bytes::from_static(data), None).await;
    written.expect("write").expect("an unconditional write")
}

async fn etag(container: &Arc<dyn Container>, name: &str) -> Option<Etag> {
    container.object_info(name.to_owned()).await.expect("object info").map(|object| object.etag)
}

#[tokio::test]
async fn blobstore_blob_store() {
    let root = TempDir::new().expect("tempdir");
    let backends = Backends::defaults().await.blobstore(client(&root));

    let status = Deployment::new()
        .guest("guest", test_programs::BLOBSTORE_BLOB_STORE)
        .run_host::<WasiBlobStore, _>(backends.clone())
        .await
        .expect("guest runs");
    assert_eq!(status, ExitStatus::SUCCESS, "guest failed");

    // the guest's bytes are stored as they are
    assert_eq!(backends.object("contract-host", "raw").await, Some(b"raw".to_vec()));
}

#[tokio::test]
async fn blobstore_conditional() {
    let root = TempDir::new().expect("tempdir");
    let backends = Backends::defaults().await.blobstore(client(&root));

    let status = Deployment::new()
        .guest("guest", test_programs::BLOBSTORE_CONDITIONAL)
        .run_host::<WasiBlobStore, _>(backends.clone())
        .await
        .expect("guest runs");
    assert_eq!(status, ExitStatus::SUCCESS, "guest failed");

    // the last write that took effect is the one stored
    assert_eq!(backends.object("contract-conditional", "doc").await, Some(b"third".to_vec()));
}

#[tokio::test]
async fn stale_handle() {
    let root = TempDir::new().expect("tempdir");
    let client = client(&root);
    let container = snapshots(&client).await;

    client.delete_container("snapshots".to_string()).await.expect("delete");

    let write = container.write_data("obj".to_string(), Bytes::from_static(b"x"), None).await;
    let err = write.expect_err("a write through a stale handle");
    assert!(matches!(err.downcast_ref::<Error>(), Some(Error::NotFound(_))), "{err}");
    assert!(!client.container_exists("snapshots".to_string()).await.expect("exists"));
}

#[tokio::test]
async fn invalid_names() {
    let root = TempDir::new().expect("tempdir");
    let client = client(&root);
    let container = snapshots(&client).await;

    for name in ["", ".", "..", "../escape", "/abs", "a//b", "a/../b", "a\\b"] {
        let err = container
            .write_data(name.to_string(), Bytes::from_static(b"x"), None)
            .await
            .expect_err("must refuse");
        assert!(err.to_string().contains("container-relative"), "`{name}`: {err}");
    }
    for name in ["", "..", "a/b", "/abs"] {
        let err = client.create_container(name.to_string()).await.expect_err("must refuse");
        assert!(err.to_string().contains("plain directory name"), "`{name}`: {err}");
    }
}

// Each writer opens a handle of its own, so the lock is shared across
// handles rather than held by one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn conditional_contention() {
    let root = TempDir::new().expect("tempdir");
    let client = client(&root);
    let seed = write(&snapshots(&client).await, "doc", b"seed").await;

    let mut writes = JoinSet::new();
    for i in 0..16_u8 {
        let (client, seed) = (client.clone(), seed.clone());
        writes.spawn(async move {
            let container = client.get_container("snapshots".to_owned()).await?;
            let when = Some(Precondition::Matches(seed));
            container.write_data("doc".to_owned(), Bytes::from(vec![i]), when).await
        });
    }
    let written = writes.join_all().await.into_iter().collect::<anyhow::Result<Vec<_>>>();
    let written = written.expect("every write runs");

    let landed: Vec<_> = written.iter().filter_map(|write| write.as_ref().ok()).collect();
    assert_eq!(landed.len(), 1, "{written:?}");
    let current = etag(&snapshots(&client).await, "doc").await;
    assert_eq!(current.as_ref(), Some(landed[0]), "the winner's etag is the one stored");
    for lost in written.iter().filter_map(|write| write.as_ref().err()) {
        assert_eq!(lost, &current, "a losing write reported another etag");
    }
}

// Two clients hold two in-memory lock registries, as two host processes do.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn blobstore_cross_client() {
    let root = TempDir::new().expect("tempdir");
    let clients = [client(&root), client(&root)];
    let seed = write(&snapshots(&clients[0]).await, "doc", b"seed").await;

    let mut writes = JoinSet::new();
    for i in 0..16_u8 {
        let (client, seed) = (clients[usize::from(i % 2)].clone(), seed.clone());
        writes.spawn(async move {
            let container = client.get_container("snapshots".to_owned()).await?;
            let when = Some(Precondition::Matches(seed));
            container.write_data("doc".to_owned(), Bytes::from(vec![i]), when).await
        });
    }
    let written = writes.join_all().await.into_iter().collect::<anyhow::Result<Vec<_>>>();
    let written = written.expect("every write runs");

    let landed: Vec<_> = written.iter().filter_map(|write| write.as_ref().ok()).collect();
    assert_eq!(landed.len(), 1, "{written:?}");
    for lost in written.iter().filter_map(|write| write.as_ref().err()) {
        assert_eq!(lost.as_ref(), Some(landed[0]), "a losing write reported another etag");
    }
    let container = snapshots(&clients[1]).await;
    let stored = container.get_data("doc".to_owned(), 0..u64::MAX).await.expect("get");
    let stored = stored.expect("the object is stored");
    assert_eq!(Etag::of(&stored), *landed[0], "the winner's bytes are the ones stored");
}

// macOS and Windows store names that differ only in case in one file, and a
// macOS volume may be case-sensitive, so the test runs only where they collide.
#[cfg(any(target_os = "macos", windows))]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn case_variant_contention() {
    let root = TempDir::new().expect("tempdir");
    let container = snapshots(&client(&root)).await;
    let seed = write(&container, "doc", b"seed").await;
    if !root.path().join("blobstore").join("snapshots").join("DOC").is_file() {
        return;
    }

    let mut writes = JoinSet::new();
    for i in 0..16_u8 {
        let (container, when) = (Arc::clone(&container), Some(Precondition::Matches(seed.clone())));
        let name = if i % 2 == 0 { "doc" } else { "Doc" };
        writes.spawn(async move {
            container.write_data(name.to_owned(), Bytes::from(vec![i]), when).await
        });
    }
    let written = writes.join_all().await.into_iter().collect::<anyhow::Result<Vec<_>>>();
    let written = written.expect("every write runs");

    let landed: Vec<_> = written.iter().filter_map(|write| write.as_ref().ok()).collect();
    assert_eq!(landed.len(), 1, "{written:?}");
    let stored = container.get_data("doc".to_owned(), 0..u64::MAX).await.expect("get");
    let stored = stored.expect("the object is stored");
    assert_eq!(Etag::of(&stored), *landed[0], "the winner's bytes are the ones stored");
}

#[tokio::test]
async fn nested_after_delete() {
    let root = TempDir::new().expect("tempdir");
    let container = snapshots(&client(&root)).await;
    write(&container, "a", b"parent").await;
    let deleted = container.delete_object("a".to_owned(), None).await.expect("delete");
    deleted.expect("an unconditional delete");

    assert_eq!(write(&container, "a/b", b"child").await, Etag::of(b"child"));
    assert_eq!(etag(&container, "a/b").await, Some(Etag::of(b"child")));
}

#[tokio::test]
async fn reopen() {
    let root = TempDir::new().expect("tempdir");
    let first = write(&snapshots(&client(&root)).await, "doc", b"first").await;

    let reopened = snapshots(&client(&root)).await;
    assert_eq!(etag(&reopened, "doc").await, Some(first.clone()));
    let when = Some(Precondition::Matches(first));
    let updated = reopened.write_data("doc".to_owned(), Bytes::from_static(b"second"), when);
    updated.await.expect("write").expect("the etag from before the reopen holds");
}

#[tokio::test]
async fn external_write() {
    let root = TempDir::new().expect("tempdir");
    let container = snapshots(&client(&root)).await;
    let before = write(&container, "doc", b"aaaa").await;

    // the same size, and a later modification time than the backend recorded
    let path = root.path().join("blobstore").join("snapshots").join("doc");
    let modified = std::fs::metadata(&path).expect("stat").modified().expect("modified");
    std::fs::write(&path, b"bbbb").expect("edit the file");
    let file = File::options().write(true).open(&path).expect("open the file");
    file.set_modified(modified + Duration::from_secs(1)).expect("set the modification time");

    let after = etag(&container, "doc").await.expect("the object is stored");
    assert_eq!(after, Etag::of(b"bbbb"));
    let when = Some(Precondition::Matches(before));
    let stale = container.write_data("doc".to_owned(), Bytes::from_static(b"cccc"), when).await;
    assert_eq!(stale.expect("write"), Err(Some(after)), "the recorded etag still held");
}

// A record outliving its object, as a crash or a read racing a delete leaves
// one, stands where a nested name needs a directory.
#[tokio::test]
async fn orphan_record() {
    let root = TempDir::new().expect("tempdir");
    let container = snapshots(&client(&root)).await;
    write(&container, "seed", b"seed").await;
    let records = root.path().join("blobstore-etag").join("snapshots");
    std::fs::write(records.join("doc"), b"0 0 sha256:gone\n").expect("leave an orphan record");

    assert_eq!(etag(&container, "doc").await, None);
    assert_eq!(write(&container, "doc/child", b"child").await, Etag::of(b"child"));
    assert_eq!(etag(&container, "doc/child").await, Some(Etag::of(b"child")));
}

// A file where the etag records belong stands in for a read-only mount that
// root could still write to.
#[tokio::test]
async fn unwritable_etags() {
    let root = TempDir::new().expect("tempdir");
    let container = snapshots(&client(&root)).await;
    std::fs::write(root.path().join("blobstore-etag"), b"").expect("block the etag records");
    std::fs::write(root.path().join("blobstore").join("snapshots").join("doc"), b"doc")
        .expect("store an object without a record");

    assert_eq!(etag(&container, "doc").await, Some(Etag::of(b"doc")));
    let listed = container.list_objects(String::new(), None).await.expect("list");
    let etags: Vec<_> = listed.objects.into_iter().map(|object| object.etag).collect();
    assert_eq!(etags, [Etag::of(b"doc")]);
}
