//! A backend's conditional writes and deletes, each checked or refused as the
//! host says, never left to the backend's choice.
//!
//! - The first argument scopes the container `<scope>-conditional`,
//!   `contract` when none is given.
//! - Each later argument, `absent` or `matches`, names a precondition the
//!   backend refuses as `unsupported` and changes nothing for.
//! - Every other precondition is checked. One that fails changes nothing and
//!   answers the current etag, or none for an absent name, and one that holds
//!   takes effect.
//!
//! The object `doc` is left holding `third` for the host to read back.

#![cfg(target_arch = "wasm32")]

use std::fmt::Debug;

use omnia_sdk::blobstore::types::{Conflict, Error, Etag, Precondition, Stored};
use omnia_sdk::blobstore::{self, Attributes, Container};
use omnia_sdk::{wit_future, wit_stream};
use test_programs::arguments;

omnia_sdk::command::export!(scenario);

async fn scenario() {
    let mut args = arguments().into_iter();
    let scope = args.next().unwrap_or_else(|| "contract".to_owned());
    let refused: Vec<String> = args.collect();
    let is_refused = |precondition: &str| refused.iter().any(|name| name == precondition);
    let name = format!("{scope}-conditional");
    let container = blobstore::create(&name).await.expect("create the container");
    let absent = Precondition::Absent;

    // a required absence
    let created = put(&container, "doc", b"first", Some(&absent)).await;
    let first = if is_refused("absent") {
        unsupported(&created, "a put onto an absent name");
        assert_eq!(read(&container, "doc").await, None, "a refused put stored `doc`");
        let first = stored(&container, "doc", b"first").await;
        let again = put(&container, "doc", b"lost", Some(&absent)).await;
        unsupported(&again, "a put that needs `doc` absent");
        first
    } else {
        let first = landed(created, "a put onto an absent name");
        let again = put(&container, "doc", b"lost", Some(&absent)).await;
        conflicted(again, Some(&first), "a put that needs `doc` absent");
        first
    };
    assert_eq!(read(&container, "doc").await.as_deref(), Some(&b"first"[..]), "`doc` changed");
    let second = stored(&container, "doc", b"second").await;

    // a required etag
    if is_refused("matches") {
        let matching = Precondition::Matches(second.clone());
        let updated = put(&container, "doc", b"lost", Some(&matching)).await;
        unsupported(&updated, "a put that needs the current etag");
        let deleted = container.delete("doc".to_owned(), Some(second)).await;
        unsupported(&deleted, "a delete that needs the current etag");
        let kept = read(&container, "doc").await;
        assert_eq!(kept.as_deref(), Some(&b"second"[..]), "a refused call changed `doc`");
        stored(&container, "doc", b"third").await;
    } else {
        let stale = Precondition::Matches(first.clone());
        let updated = put(&container, "doc", b"lost", Some(&stale)).await;
        conflicted(updated, Some(&second), "a put that needs a stale etag");
        let deleted = container.delete("doc".to_owned(), Some(first)).await;
        conflicted(deleted, Some(&second), "a delete that needs a stale etag");
        let kept = read(&container, "doc").await;
        assert_eq!(kept.as_deref(), Some(&b"second"[..]), "a conflicting call changed `doc`");

        let matching = Precondition::Matches(second.clone());
        let missing = put(&container, "missing", b"lost", Some(&matching)).await;
        conflicted(missing, None, "a put that needs an etag on an absent name");
        let missing = container.delete("missing".to_owned(), Some(second.clone())).await;
        conflicted(missing, None, "a delete that needs an etag on an absent name");
        assert_eq!(read(&container, "missing").await, None, "a conflicting put stored `missing`");

        let updated = put(&container, "doc", b"third", Some(&matching)).await;
        let third = landed(updated, "a put that needs the current etag");
        assert_ne!(third, second, "a matching put kept the etag");
        let scratch = stored(&container, "scratch", b"scratch").await;
        let deleted = container.delete("scratch".to_owned(), Some(scratch)).await;
        assert!(matches!(deleted, Ok(Ok(()))), "a delete that needs the current etag: {deleted:?}");
        assert_eq!(read(&container, "scratch").await, None, "a matching delete kept `scratch`");
    }
    assert_eq!(read(&container, "doc").await.as_deref(), Some(&b"third"[..]), "`doc` changed");
}

// a raw `put`, since `write` takes no precondition
async fn put(
    container: &Container, name: &str, data: &[u8], when: Option<&Precondition>,
) -> Result<Result<Stored, Conflict>, Error> {
    let (mut writer, reader) = wit_stream::new();
    let (finish, finished) =
        wit_future::new(|| Err(Error::Other("the write was abandoned".to_owned())));
    let size = Some(data.len() as u64);
    let reply = container.put(name, size, reader, finished, &Attributes::default(), when);
    writer.write_all(data.to_vec()).await;
    drop(writer);
    drop(finish.write(Ok(())).await);
    reply.await
}

async fn stored(container: &Container, name: &str, data: &[u8]) -> Etag {
    let written = put(container, name, data, None).await;
    landed(written, &format!("an unconditional put of `{name}`"))
}

async fn read(container: &Container, name: &str) -> Option<Vec<u8>> {
    let read = container.read(name).await;
    read.unwrap_or_else(|err| panic!("read `{name}`: {err}")).map(Vec::from)
}

#[track_caller]
fn landed(outcome: Result<Result<Stored, Conflict>, Error>, call: &str) -> Etag {
    match outcome {
        Ok(Ok(stored)) => stored.etag,
        other => panic!("{call} answered {other:?}"),
    }
}

#[track_caller]
fn conflicted<T: Debug>(
    outcome: Result<Result<T, Conflict>, Error>, current: Option<&Etag>, call: &str,
) {
    match outcome {
        Ok(Err(conflict)) => {
            assert_eq!(conflict.current.as_ref(), current, "{call} reported another etag");
        }
        other => panic!("{call} answered {other:?}"),
    }
}

#[track_caller]
fn unsupported<T: Debug>(outcome: &Result<Result<T, Conflict>, Error>, call: &str) {
    assert!(matches!(outcome, Err(Error::Unsupported(_))), "{call} answered {outcome:?}");
}
