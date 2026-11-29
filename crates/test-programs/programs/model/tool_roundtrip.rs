//! A declared tool call round-trips through the `complete_with` handler. The
//! operator argument is the arguments the call carries, `{}` without one.

#![cfg(target_arch = "wasm32")]

use omnia_sdk::model::{Request, ToolCall};
use test_programs::{arguments, lend, lookup, user};

omnia_sdk::command::export!(scenario);

async fn scenario() {
    let expected = arguments().into_iter().next().unwrap_or_else(|| "{}".to_owned());
    let request = Request::builder()
        .messages(vec![user("hi")])
        .maybe_workspace(lend())
        .tools(vec![lookup()])
        .build();

    let mut calls: Vec<ToolCall> = Vec::new();
    let reply = request
        .complete_with(|call| {
            calls.push(call);
            async { Ok::<_, String>("42".to_owned()) }
        })
        .await
        .expect("the completion runs")
        .expect("tool loop answers");

    assert_eq!(reply.answer, "42");
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].name, "lookup");
    assert_eq!(calls[0].arguments, expected);
    assert_ne!(calls[0].id, "");
}
