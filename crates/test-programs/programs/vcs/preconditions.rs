//! The `omnia_test::contract::vcs` rows over the project at `.`, where git
//! moves a bookmark only while its precondition holds, then the two
//! bookmarks a working copy has checked out.
//!
//! The project is on `main`, at its second commit, and another working copy
//! has `held` checked out, at its first. The operator arguments are the two
//! commits, oldest first.

#![cfg(target_arch = "wasm32")]

use omnia_sdk::vcs::types::Precondition;
use omnia_test::contract::vcs;
use test_programs::{arguments, fails_with};

omnia_sdk::command::export!(scenario);

async fn scenario() {
    let arguments = arguments();
    let [first, second] = arguments.as_slice() else {
        panic!("the project's two commits are the arguments");
    };
    let project = omnia_sdk::vcs::open(".").await.expect("open the project");

    vcs::all(&project, "rows", first, second).await;

    // the project's own branch, where the precondition does not hold
    let stale = Some(Precondition::Matches(first.clone()));
    let own = project.set_bookmark("main".to_owned(), first.clone(), stale).await;
    let conflict = own.expect("a move of `main`").expect_err("a stale precondition");
    assert_eq!(conflict.current.as_deref(), Some(second.as_str()), "the conflict names `main`");

    // the branch another working copy has checked out
    let current = Some(Precondition::Matches(first.clone()));
    let held = project.set_bookmark("held".to_owned(), second.clone(), current).await;
    let refusal = held.expect_err("a move of a branch another copy has checked out");
    fails_with(refusal, "other", "another working copy has checked out");
}
