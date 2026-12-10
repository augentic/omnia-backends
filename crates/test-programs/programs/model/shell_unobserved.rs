//! A command without an observed exit is reported without a status.

#![cfg(target_arch = "wasm32")]

use omnia_sdk::model::Request;
use test_programs::{arguments, lend, user};

omnia_sdk::command::export!(scenario);

async fn scenario() {
    let expected = arguments();
    let reply = Request::builder()
        .messages(vec![user("hi")])
        .maybe_workspace(lend())
        .observe(true)
        .build()
        .complete()
        .await
        .expect("the completion runs")
        .expect("the model answers");

    assert_eq!(reply.commands.len(), expected.len(), "{:?}", reply.commands);
    for (run, command) in reply.commands.iter().zip(expected) {
        assert_eq!(run.command, command);
        assert_eq!(run.exit_status, None);
    }
}
