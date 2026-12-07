//! Exercises bookmark preconditions and unconditional moves from a guest.

#![cfg(target_arch = "wasm32")]

use omnia_sdk::vcs;
use omnia_sdk::vcs::types::{Error, Precondition};
use omnia_test::contract;
use test_programs::arguments;

omnia_sdk::command::export!(scenario);

async fn scenario() {
    let args = arguments();
    let [first, second] = args.as_slice() else {
        panic!("expected the two seeded commit IDs");
    };
    let repo = vcs::open("./repo").await.expect("open the seeded repository");

    let guarded = repo
        .set_bookmark("main".to_owned(), first.clone(), Some(Precondition::Matches(second.clone())))
        .await;
    assert!(matches!(guarded, Err(Error::Unsupported(_))), "guarded move answered {guarded:?}");

    contract::vcs::preconditions(&repo, "contract", first, second).await;
}
