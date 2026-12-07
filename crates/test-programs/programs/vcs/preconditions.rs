//! The `omnia_test::contract::vcs` rows over the project at `.`, where git
//! moves a bookmark only while its precondition holds.
//!
//! The operator arguments are the project's two commits, oldest first.

#![cfg(target_arch = "wasm32")]

use omnia_test::contract::vcs;
use test_programs::arguments;

omnia_sdk::command::export!(scenario);

async fn scenario() {
    let arguments = arguments();
    let [first, second] = arguments.as_slice() else {
        panic!("the project's two commits are the arguments");
    };
    let project = omnia_sdk::vcs::open(".").await.expect("open the project");

    vcs::all(&project, "rows", first, second).await;
}
