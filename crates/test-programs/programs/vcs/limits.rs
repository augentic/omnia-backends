//! A call past the backend's limits, from a guest. A merge whose rule keeps
//! a side larger than the cap, a merge whose conflicts git reports past it,
//! and a history whose message passes it, are `invalid` naming
//! `GIT_MAX_OUTPUT_BYTES`. A clone from a remote that accepts the connection
//! and never answers is `unavailable` naming `GIT_TIMEOUT_SECS`. The operator
//! arguments are the stalled remote's `ssh://` URL and the commit the
//! history is read from; the host laid the repositories, and asserts neither
//! merge left anything behind and the stalled remote's process is gone.

#![cfg(target_arch = "wasm32")]

use omnia_sdk::vcs::{self, Rule, Strategy};
use test_programs::{arguments, fails_with};

omnia_sdk::command::export!(scenario);

async fn scenario() {
    let arguments = arguments();
    let [url, base] = arguments.as_slice() else {
        panic!("the stalled remote's URL and the history's base are the arguments");
    };

    // output past the cap
    let merged = vcs::open("./merged").await.expect("open the merged repository");
    let kept = Rule {
        pattern: "big.txt".to_owned(),
        strategy: Strategy::Theirs,
    };
    let refused = merged.merge("theirs".to_owned(), "merge".to_owned(), vec![kept]).await;
    fails_with(refused.expect_err("a kept side past the cap"), "invalid", "GIT_MAX_OUTPUT_BYTES");
    let conflicted = vcs::open("./conflicted").await.expect("open the conflicted repository");
    let refused = conflicted.merge("theirs".to_owned(), "merge".to_owned(), Vec::new()).await;
    fails_with(refused.expect_err("conflicts past the cap"), "invalid", "GIT_MAX_OUTPUT_BYTES");
    let logged = vcs::open("./logged").await.expect("open the logged repository");
    let refused = logged.log_all("main", Some(base)).await;
    fails_with(refused.expect_err("a message past the cap"), "invalid", "GIT_MAX_OUTPUT_BYTES");

    // a remote past the deadline
    let stalled = vcs::clone(url, "./stalled", None).await;
    fails_with(
        stalled.expect_err("a remote that never answers"),
        "unavailable",
        "GIT_TIMEOUT_SECS",
    );
}
