//! An observed completion reports its commands in the order they started.

#![cfg(target_arch = "wasm32")]

use omnia_sdk::model::Request;
use test_programs::{arguments, lend, user};

omnia_sdk::command::export!(scenario);

async fn scenario() {
    let args = arguments();
    let (expected, []) = args.as_chunks::<4>() else {
        panic!("expected a command, exit status, directory, and output per run");
    };
    let reply = Request::builder()
        .messages(vec![user("hi")])
        .maybe_workspace(lend())
        .observe(true)
        .build()
        .complete()
        .await
        .expect("the completion runs")
        .expect("the model answers");

    assert_eq!(expected.len(), reply.commands.len(), "{:?}", reply.commands);
    for (run, [command, status, directory, output]) in reply.commands.iter().zip(expected) {
        assert_eq!(&run.command, command);
        assert_eq!(
            run.exit_status,
            (status != "-").then(|| status.parse().expect("an exit status"))
        );
        assert_eq!(run.directory.as_deref(), (directory != "-").then_some(directory.as_str()));
        assert_eq!(&run.output, output);
    }
}
