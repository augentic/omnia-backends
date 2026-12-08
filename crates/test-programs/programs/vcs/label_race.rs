//! Two conditional bookmark moves another writer races, each landing
//! between the backend's read of the branch and its move.
//!
//! The project is on `main`, at a commit past all three it is given.
//! `race/matched` is at the first commit and `race/absent` does not
//! exist. The operator arguments are the three commits, oldest first. The
//! racer moves each branch to the third.

#![cfg(target_arch = "wasm32")]

use omnia_sdk::vcs::types::Precondition;
use test_programs::arguments;

omnia_sdk::command::export!(scenario);

async fn scenario() {
    let arguments = arguments();
    let [first, second, third] = arguments.as_slice() else {
        panic!("the project's three commits are the arguments");
    };
    let project = omnia_sdk::vcs::open(".").await.expect("open the project");

    let raced = [
        ("race/matched", Precondition::Matches(first.clone())),
        ("race/absent", Precondition::Absent),
    ];
    for (name, when) in raced {
        let moved = project.set_bookmark(name.to_owned(), second.clone(), Some(when)).await;
        let conflict = moved.expect("a move of a raced branch").expect_err("a raced move");
        let current = conflict.current.as_deref();
        assert_eq!(current, Some(third.as_str()), "a conflict on `{name}` named the wrong commit");
    }
}
