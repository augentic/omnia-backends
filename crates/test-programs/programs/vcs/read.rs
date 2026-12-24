//! What a commit holds, read from a guest beneath a read-only mount.
//!
//! The operator argument is the commit the host laid. The host asserts no
//! conversion program ran and the repository is unchanged.

#![cfg(target_arch = "wasm32")]

use omnia_sdk::vcs::{self, Entry};
use test_programs::{arguments, fails_with, not_found};

omnia_sdk::command::export!(scenario);

// 33 bytes as committed; the checkout writes 37.
const CSV: &[u8] = b"id,label\n1,alpha\n2,bravo\n3,gamma\n";

async fn scenario() {
    let arguments = arguments();
    let [commit] = arguments.as_slice() else {
        panic!("the commit is the argument");
    };
    let commit = commit.as_str();
    let repo = vcs::open("ro/repo").await.expect("open beneath the read-only mount");
    let read = |revision: &str, path: &str, limit: u64| {
        repo.read(revision.to_owned(), path.to_owned(), limit)
    };

    // committed bytes, by commit and by branch, whatever the checkout converts
    for revision in [commit, "main"] {
        let csv = read(revision, "data.csv", 33).await;
        assert!(matches!(&csv, Ok(Some(Entry::File(bytes))) if bytes == CSV), "{csv:?}");
    }
    let inner = read(commit, "dir/inner.txt", 64).await;
    assert!(matches!(&inner, Ok(Some(Entry::File(bytes))) if bytes == b"inner\n"), "{inner:?}");

    // each kind of entry, and none for a path the commit lacks
    let link = read(commit, "link", 0).await;
    assert!(matches!(&link, Ok(Some(Entry::Link(target))) if target == "data.csv"), "{link:?}");
    let unnamed = read(commit, "unnamed", 0).await;
    fails_with(unnamed.expect_err("a target that is not UTF-8"), "invalid", "not UTF-8");

    // the committed object, never the one a replacement ref names
    let replaced = read(commit, "replaced.txt", 64).await;
    assert!(
        matches!(&replaced, Ok(Some(Entry::File(bytes))) if bytes == b"orig\n"),
        "{replaced:?}"
    );
    for path in ["dir", "sub"] {
        let other = read(commit, path, 0).await;
        assert!(matches!(other, Ok(Some(Entry::Other))), "{path}: {other:?}");
    }
    for path in ["missing.csv", "link/data.csv", "data.csv/x"] {
        let absent = read(commit, path, 64).await;
        assert!(matches!(absent, Ok(None)), "{path}: {absent:?}");
    }

    // a path is literal, never an option, a revision, or a pattern
    let dash = read(commit, "-dash.txt", 64).await;
    assert!(matches!(&dash, Ok(Some(Entry::File(bytes))) if bytes == b"dash\n"), "{dash:?}");
    let colon = read(commit, "colon:name.txt", 64).await;
    assert!(matches!(&colon, Ok(Some(Entry::File(bytes))) if bytes == b"colon\n"), "{colon:?}");
    let magic = read(commit, ":(top)magic.txt", 64).await;
    assert!(matches!(&magic, Ok(Some(Entry::File(bytes))) if bytes == b"magic\n"), "{magic:?}");
    for path in [":(top)data.csv", "*.csv", "main:data.csv"] {
        let literal = read(commit, path, 64).await;
        assert!(matches!(literal, Ok(None)), "{path}: {literal:?}");
    }

    // a revision that names no commit
    for revision in ["no-such-branch", "-h", "main:data.csv"] {
        not_found(read(revision, "data.csv", 64).await, revision);
    }

    // a file over the caller's limit, and one over the output cap
    let over = read(commit, "data.csv", 32).await;
    fails_with(over.expect_err("a file over the limit"), "invalid", "over the limit");
    let big = read(commit, "big.bin", u64::MAX).await;
    fails_with(big.expect_err("a file over the cap"), "invalid", "GIT_MAX_OUTPUT_BYTES");
}
