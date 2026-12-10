//! End-to-end tests for the genai backend at the `omnia:model` boundary:
//! every scenario runs a guest component from `crates/test-programs` through
//! the omnia runtime over an `omnia_genai::Client` whose
//! `ConnectOptions::endpoint` is a fake OpenAI-compatible provider served
//! in-process. The guest asserts what it observes and traps on failure; the
//! test asserts what reached the provider, and what the backend's own
//! `completion` line reported of the run.

mod support;

use std::path::PathBuf;
use std::time::Duration;

use omnia_genai::ConnectOptions;
use omnia_test::host::{Scratch, scratch};
use serde_json::json;
use support::capture::Captured;
use support::fake_openai::{self, Config, FakeOpenAi, Fault, Round};
use support::harness::{client, client_with, expect_error, run_guest, run_guest_over};

// Every guest program in `crates/test-programs` must have a matching test
// here; a new program without one fails to compile.
test_programs::foreach_model!();

// The candidates the `check_*` scenarios' fake proposes, spelled as the
// backend's schema extraction re-serializes them (sorted keys), so the
// correction quotes them verbatim.
const PASS: &str = r#"{"findings":[],"verdict":"pass"}"#;
const FAIL: &str = r#"{"findings":["x"],"verdict":"fail"}"#;
// The backend's bound on the candidates one completion offers a check.
const MAX_CANDIDATES: usize = 2;

// A scratch with `tree/` to lend, and the shell roots that put it under one.
fn tree() -> (Scratch, Vec<PathBuf>) {
    let scratch = scratch();
    scratch.write("tree/.keep", "");
    let roots = vec![scratch.path().join("tree")];
    (scratch, roots)
}

// The working directory a shell in `tree/` sees: the lend, canonical.
fn cwd_of(scratch: &Scratch) -> String {
    std::fs::canonicalize(scratch.path().join("tree"))
        .expect("the tree exists")
        .to_string_lossy()
        .into_owned()
}

fn shelled(roots: Vec<PathBuf>) -> ConnectOptions {
    ConnectOptions {
        shell_roots: roots,
        ..ConnectOptions::default()
    }
}

// The `worker` guest over a writable `tree/`, with `grant` and the fake's
// script.
async fn worker(
    config: Config, scratch: &Scratch, options: ConnectOptions, grant: &[&str],
) -> FakeOpenAi {
    let fake = FakeOpenAi::serve(config).await;
    let client = client_with(&fake, options).await;
    let mut args = grant.to_vec();
    args.push("lend=./tree");
    run_guest_over(test_programs::MODEL_WORKER, &args, &client, [scratch.mount(true)]).await;
    fake
}

fn shell(command: &str) -> Config {
    Config::calls([("shell", json!({ "command": command }))]).answering("hi")
}

#[tokio::test]
async fn model_echo_text() {
    let fake = FakeOpenAi::serve(Config::echo()).await;
    let client = client(&fake).await;
    run_guest(test_programs::MODEL_ECHO_TEXT, &[], &client).await;

    // One chat-completions call, carrying the SDK's own auth and the
    // request's channels; the fake gave no usage, so the guest saw none.
    let requests = fake.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].path, "/v1/chat/completions");
    assert_eq!(requests[0].bearer.as_deref(), Some(fake_openai::expected_key().as_str()));
    assert_eq!(
        requests[0].messages(),
        [
            ("system".to_owned(), "be terse".to_owned()),
            ("user".to_owned(), "hi".to_owned()),
            ("user".to_owned(), "second".to_owned()),
        ]
    );
    assert!(requests[0].tools().is_empty(), "no tool is advertised without a workspace");
    assert_eq!(requests[0].body["max_tokens"], 32_768, "the default bound rides on every round");
}

// The bound on one round's decoding is the deployment's where the request
// names none.
#[tokio::test]
async fn model_max_tokens() {
    let fake = FakeOpenAi::serve(Config::echo()).await;
    let client = client_with(
        &fake,
        ConnectOptions {
            max_tokens: 1234,
            ..ConnectOptions::default()
        },
    )
    .await;
    run_guest(test_programs::MODEL_ECHO_TEXT, &[], &client).await;

    let requests = fake.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].body["max_tokens"], 1234);
}

// A lent workspace advertises the host-side `read` and `list` tools over it.
#[tokio::test]
async fn model_lend() {
    let fake = FakeOpenAi::serve(Config::echo()).await;
    let client = client(&fake).await;
    let scratch = scratch();
    scratch.write("tree/.keep", "");
    run_guest_over(test_programs::MODEL_LEND, &["./tree"], &client, [scratch.mount(false)]).await;

    let requests = fake.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].tools(), ["read", "list"]);
}

// A lend under a shell root advertises the shell beside `read` and `list`,
// with or without a worker grant.
#[tokio::test]
async fn model_lend_shell() {
    let fake = FakeOpenAi::serve(Config::echo()).await;
    let (scratch, roots) = tree();
    let client = client_with(&fake, shelled(roots)).await;
    run_guest_over(test_programs::MODEL_LEND, &["./tree"], &client, [scratch.mount(false)]).await;

    let requests = fake.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].tools(), ["read", "list", "shell"]);
}

// A read-only lend under a shell root keeps its shell, but the kernel holds
// the lend read-only to it: a write fails and leaves nothing behind.
#[tokio::test]
async fn model_lend_read_only() {
    let (scratch, roots) = tree();
    let fake = FakeOpenAi::serve(shell(r#"touch "$WORKSPACE/x""#)).await;
    let client = client_with(&fake, shelled(roots)).await;
    run_guest_over(test_programs::MODEL_LEND, &["./tree"], &client, [scratch.mount(false)]).await;

    let requests = fake.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].tools(), ["read", "list", "shell"]);
    let result = requests[1].last("tool").expect("the shell answered");
    assert!(result.contains("--- exit ---"), "the write fails: {result}");
    assert!(scratch.read("tree/x").is_none(), "nothing was written");
}

// The guest moves the lent `tree` aside and links its name out of the mount
// once the shell is open on it. The shell still works in the directory it
// was lent: `$WORKSPACE` follows it to `held`, and a write through the stale
// path is refused rather than landing past the link.
#[tokio::test]
async fn model_lend_swap() {
    let escape = scratch();
    let (scratch, roots) = tree();
    let stale = scratch.path().join("tree").join("planted");
    let command = format!(r#"echo out > "$WORKSPACE/out"; echo planted > '{}'"#, stale.display());
    let fake = FakeOpenAi::serve(
        Config::calls([("swap", json!({})), ("shell", json!({ "command": command }))])
            .answering("done"),
    )
    .await;
    let client = client_with(&fake, shelled(roots)).await;
    let name = escape.path().file_name().expect("a scratch has a name").to_string_lossy();
    let target = format!("../{name}");
    run_guest_over(
        test_programs::MODEL_LEND_SWAP,
        &["tree", &target],
        &client,
        [scratch.mount(true)],
    )
    .await;

    let requests = fake.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[1].last("tool").as_deref(), Some("swapped"));
    let result = requests[2].last("tool").expect("the shell answered");
    assert!(result.contains("--- exit ---"), "the stale path is refused: {result}");
    assert_eq!(scratch.read("held/out").as_deref(), Some(b"out\n".as_slice()));
    let escaped = std::fs::read_dir(escape.path()).expect("reading the escape").count();
    assert_eq!(escaped, 0, "nothing passed the link");
}

// A worker grant over a lend under a shell root opens the shell on it: the
// command runs in the lend, behind the session's proxy, with the grant's
// variable set and the lend as `$WORKSPACE`.
#[tokio::test]
async fn model_worker() {
    let (scratch, roots) = tree();
    let fake = worker(
        shell(r#"printf '%s %s %s %s' "$OMNIA_TEST_TOOLS" "${HTTPS_PROXY%%://*}" "$WORKSPACE" "$(pwd)""#),
        &scratch,
        shelled(roots),
        &["env:OMNIA_TEST_TOOLS=rust", "egress:registry.npmjs.org"],
    )
    .await;

    let requests = fake.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].tools(), ["read", "list", "shell"]);
    let cwd = cwd_of(&scratch);
    assert_eq!(requests[1].last("tool"), Some(format!("rust http {cwd} {cwd}")));
}

// Nothing of the host's environment reaches the shell: not a planted
// variable, not the provider key the SDK reads.
#[tokio::test]
async fn model_worker_shell_env() {
    let (scratch, roots) = tree();
    let fake = worker(
        shell(r#"printf '%s|%s|%s' "$OPENAI_API_KEY" "$HOME" "$USER""#),
        &scratch,
        shelled(roots),
        &["env:OMNIA_TEST_TOOLS=rust"],
    )
    .await;

    let result = fake.requests()[1].last("tool").expect("the shell answered");
    let (key, rest) = result.split_once('|').expect("three fields");
    let (home, user) = rest.split_once('|').expect("three fields");
    assert_eq!(key, "", "the provider key stays out: {result}");
    assert_ne!(home, std::env::var("HOME").unwrap_or_default(), "HOME is the session's scratch");
    assert!(!home.is_empty(), "HOME is set: {result}");
    assert_eq!(user, std::env::var("USER").unwrap_or_default(), "USER is inherited");
}

// A worker grant over a lend outside every shell root is the request's fault.
#[tokio::test]
async fn model_worker_read_only() {
    let (scratch, _) = tree();
    let elsewhere = vec![scratch.path().join("elsewhere")];
    let fake = worker(
        Config::echo(),
        &scratch,
        shelled(elsewhere),
        &["env:OMNIA_TEST_TOOLS=rust", "refused:not under a shell root"],
    )
    .await;
    assert!(fake.requests().is_empty(), "refused before any request");
}

// With no shell root configured the sandbox is never set up, so a worker
// grant has no shell to open; a lend without one still reads, as
// `model_lend` has it.
#[tokio::test]
async fn model_worker_unrooted() {
    let (scratch, _) = tree();
    let fake = worker(
        Config::echo(),
        &scratch,
        ConnectOptions::default(),
        &["env:OMNIA_TEST_TOOLS=rust", "refused:no shell root is configured"],
    )
    .await;
    assert!(fake.requests().is_empty(), "refused before any request");
}

// The sandbox's own rules hold the grant: a `~/` root over a credential
// store is refused as `invalid`, in the sandbox's words.
#[tokio::test]
async fn model_worker_ssh_read() {
    let (scratch, roots) = tree();
    let fake = worker(
        Config::echo(),
        &scratch,
        shelled(roots),
        &["read:~/.ssh", "refused:worker grant: "],
    )
    .await;
    assert!(fake.requests().is_empty(), "refused before any request");
}

// What a failing command wrote comes back whole, its stderr and its exit
// marked; a clean command that wrote nothing reads `exit 0`.
#[tokio::test]
async fn model_worker_shell_exit() {
    let (scratch, roots) = tree();
    let fake = worker(
        Config::calls([
            ("shell", json!({ "command": "echo out; echo err >&2; exit 3" })),
            ("shell", json!({ "command": "true" })),
            ("shell", json!({ "command": "kill -9 $$" })),
        ])
        .answering("hi"),
        &scratch,
        shelled(roots.clone()),
        &[],
    )
    .await;

    let requests = fake.requests();
    assert_eq!(requests.len(), 4);
    let results: Vec<_> =
        requests[1..].iter().map(|request| request.last("tool").expect("a tool result")).collect();
    assert_eq!(
        results,
        [
            "out\n--- stderr ---\nerr\n--- exit ---\nexit 3",
            "exit 0",
            "--- exit ---\nkilled by signal 9",
        ]
    );
}

#[tokio::test]
async fn model_shell_runs() {
    let (scratch, roots) = tree();
    let fake = FakeOpenAi::serve(
        Config::calls([
            ("shell", json!({ "command": "true" })),
            ("shell", json!({ "command": "exit 3" })),
            ("shell", json!({})),
        ])
        .answering("hi"),
    )
    .await;
    let client = client_with(&fake, shelled(roots)).await;
    run_guest_over(
        test_programs::MODEL_SHELL_RUNS,
        &["lend=./tree", "true", "0", "", "", "exit 3", "3", "", ""],
        &client,
        [scratch.mount(true)],
    )
    .await;
    let requests = fake.requests();
    assert_eq!(requests.len(), 4);
    assert!(requests[3].last("tool").expect("the refusal").contains("invalid arguments"));
}

#[tokio::test]
async fn shell_runs_output() {
    let (scratch, roots) = tree();
    let command = "echo out; echo err >&2; exit 3";
    let fake = FakeOpenAi::serve(shell(command)).await;
    let client = client_with(&fake, shelled(roots)).await;
    run_guest_over(
        test_programs::MODEL_SHELL_RUNS,
        &["lend=./tree", command, "3", "", "out\nerr\n"],
        &client,
        [scratch.mount(true)],
    )
    .await;
    assert_eq!(fake.requests().len(), 2);
}

#[tokio::test]
async fn shell_runs_output_tail() {
    let (scratch, roots) = tree();
    let command =
        r"dd if=/dev/zero bs=1048576 count=16 2>/dev/null | tr '\000' x; echo final; exit 3";
    let fake = FakeOpenAi::serve(shell(command)).await;
    let client = client_with(&fake, shelled(roots)).await;
    let expected = format!("{}final\n", "x".repeat(4096 - "final\n".len()));
    run_guest_over(
        test_programs::MODEL_SHELL_RUNS,
        &["lend=./tree", command, "3", "", &expected],
        &client,
        [scratch.mount(true)],
    )
    .await;
    let requests = fake.requests();
    let result = requests[1].last("tool").expect("the shell result");
    assert!(result.starts_with("xxx"));
    assert!(!result.contains("final"));
}

#[tokio::test]
async fn model_shell_unobserved() {
    let (scratch, roots) = tree();
    let command = "kill -9 $$";
    let fake = FakeOpenAi::serve(shell(command)).await;
    let client = client_with(&fake, shelled(roots)).await;
    run_guest_over(
        test_programs::MODEL_SHELL_UNOBSERVED,
        &["lend=./tree", command],
        &client,
        [scratch.mount(true)],
    )
    .await;
    assert_eq!(fake.requests().len(), 2);
}

#[tokio::test]
async fn shell_runs_unlent() {
    let fake = FakeOpenAi::serve(shell("true")).await;
    let client = client(&fake).await;
    run_guest(test_programs::MODEL_SHELL_RUNS, &[], &client).await;
    let requests = fake.requests();
    assert_eq!(requests.len(), 2);
    assert!(requests[1].last("tool").expect("the refusal").contains("no shell"));
}

#[tokio::test]
async fn shell_runs_unrooted() {
    let (scratch, roots) = tree();
    let fake = FakeOpenAi::serve(shell("true")).await;
    let client = client_with(&fake, shelled(roots)).await;
    run_guest_over(test_programs::MODEL_SHELL_RUNS, &["lend=."], &client, [scratch.mount(true)])
        .await;
    let requests = fake.requests();
    assert_eq!(requests.len(), 2);
    assert!(requests[1].last("tool").expect("the refusal").contains("no shell"));
}

// A command past the bound is killed, with what it started, and the model
// told so as the result rather than the completion failing.
#[tokio::test]
async fn model_worker_shell_bound() {
    let (scratch, roots) = tree();
    let command = "echo out; echo err >&2; sleep 30 & echo $! > pid; wait";
    let fake = FakeOpenAi::serve(shell(command)).await;
    let client = client_with(
        &fake,
        ConnectOptions {
            shell_timeout_secs: 1,
            ..shelled(roots)
        },
    )
    .await;
    run_guest_over(
        test_programs::MODEL_SHELL_RUNS,
        &["lend=./tree", command, "-", "", "out\nerr\n"],
        &client,
        [scratch.mount(true)],
    )
    .await;

    let requests = fake.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(
        requests[1].last("tool").as_deref(),
        Some("the command did not exit within 1s and was killed with everything it started")
    );
    await_gone(&scratch).await;
}

// The cap holds a command the shell's own bound would let run: the reply
// is given up on mid-command, the command killed with what it started, and
// the guest sees the time budget spent after the one request.
#[tokio::test]
async fn model_shell_capped() {
    let captured = Captured::install();
    let (scratch, roots) = tree();
    let fake = FakeOpenAi::serve(shell("sleep 30 & echo $! > pid; wait")).await;
    let client = client_with(
        &fake,
        ConnectOptions {
            timeout_secs: 1,
            ..shelled(roots)
        },
    )
    .await;
    run_guest_over(
        test_programs::MODEL_EXPECT_ERROR,
        &["timed out after 1s", "budget", "lend=./tree"],
        &client,
        [scratch.mount(true)],
    )
    .await;

    assert_eq!(fake.requests().len(), 1, "the command's result was never sent");
    let completion = captured.completion();
    assert!(completion.contains(r#"outcome="timeout""#), "{completion}");
    await_gone(&scratch).await;
}

// The `sleep` whose pid a shell command wrote to `tree/pid` is gone.
async fn await_gone(scratch: &Scratch) {
    let pid = scratch.read("tree/pid").expect("the sleep's pid was written");
    let pid: u32 = String::from_utf8_lossy(&pid).trim().parse().expect("a pid");
    fake_openai::poll(
        || !alive(pid),
        Duration::from_secs(8),
        &format!("the sleep ({pid}) to be gone"),
    )
    .await;
}

// Every command of one completion runs in one session: the second finds
// what the first left in `$HOME`.
#[tokio::test]
async fn model_worker_home_reuse() {
    let (scratch, roots) = tree();
    let fake = worker(
        Config::calls([
            ("shell", json!({ "command": "echo one > \"$HOME/mark\"" })),
            ("shell", json!({ "command": "cat \"$HOME/mark\"" })),
        ])
        .answering("hi"),
        &scratch,
        shelled(roots),
        &[],
    )
    .await;

    let requests = fake.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[2].last("tool").as_deref(), Some("one\n"));
}

// A shell call where no shell was advertised is answered as the model's
// slip, not the completion's failure.
#[tokio::test]
async fn model_unadvertised_shell() {
    let fake = FakeOpenAi::serve(shell("pwd")).await;
    let client = client(&fake).await;
    let (scratch, _) = tree();
    run_guest_over(test_programs::MODEL_LEND, &["./tree"], &client, [scratch.mount(false)]).await;

    let requests = fake.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].tools(), ["read", "list"]);
    assert_eq!(
        requests[1].last("tool").as_deref(),
        Some("tool `shell` failed: no shell on this workspace")
    );
}

// A guest tool named `shell` would be shadowed where a shell is advertised,
// so the name is the backend's whatever the lend.
#[tokio::test]
async fn model_shell_reserved() {
    let fake = FakeOpenAi::serve(Config::echo()).await;
    let client = client(&fake).await;
    expect_error("tool `shell` is reserved", &["tool:shell", "invalid"], &client).await;
    assert!(fake.requests().is_empty(), "refused before any request");
}

// Whether `pid` is still running, by a signal-0 probe.
#[expect(unsafe_code, reason = "a signal-0 probe is the one portable liveness check for a pid")]
fn alive(pid: u32) -> bool {
    let Ok(signed) = i32::try_from(pid) else {
        return false;
    };
    // SAFETY: signal 0 probes for existence and delivers nothing.
    unsafe { libc::kill(signed, 0) == 0 }
}

#[tokio::test]
async fn model_check_accepted() {
    let fake = FakeOpenAi::serve(Config::replies([PASS])).await;
    let client = client(&fake).await;
    run_guest(test_programs::MODEL_CHECK_ACCEPTED, &[], &client).await;

    let requests = fake.requests();
    assert_eq!(requests.len(), 1, "an accepted candidate ends the completion");
    assert_eq!(requests[0].last("system").as_deref(), Some("judge"));
    assert_eq!(requests[0].last("user").as_deref(), Some("judge this"));
    assert_eq!(
        requests[0].body["response_format"]["type"], "json_schema",
        "the typed question rides as the provider's response format"
    );
}

// A reply that is not JSON where JSON was asked for is nudged once, with
// what the parser said of it, before any candidate reaches the guest, in a
// closing round that asks for JSON mode in place of the schema with the
// tools still declared; the JSON that follows passes the check first time,
// so the completion is `ok` over two attempts, not corrected.
#[tokio::test]
async fn model_nudged() {
    let captured = Captured::install();
    let fake =
        FakeOpenAi::serve(Config::replies(["Analyzing the claims to produce the verdict.", PASS]))
            .await;
    let client = client(&fake).await;
    let scratch = scratch();
    scratch.write("tree/.keep", "");
    run_guest_over(
        test_programs::MODEL_CHECK_ACCEPTED,
        &["lend=./tree"],
        &client,
        [scratch.mount(false)],
    )
    .await;

    let requests = fake.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].tools(), ["read", "list"], "the lend's tools on the first round");
    assert_eq!(requests[0].body["response_format"]["type"], "json_schema");
    let second = requests[1].messages();
    let tail = &second[second.len() - 2..];
    assert_eq!(
        tail[0],
        ("assistant".to_owned(), "Analyzing the claims to produce the verdict.".to_owned())
    );
    assert_eq!(tail[1].0, "user");
    assert!(
        tail[1].1.starts_with("Your last reply is not one well-formed JSON value ("),
        "{}",
        tail[1].1
    );
    assert!(!tail[1].1.contains("No tool"), "the nudge withdraws nothing: {}", tail[1].1);
    assert_eq!(requests[1].tools(), ["read", "list"], "the closing round keeps the tools");
    assert_eq!(requests[1].body["response_format"]["type"], "json_object");
    let completion = captured.completion();
    assert!(completion.contains(r#"outcome="ok""#), "{completion}");
    assert!(completion.contains("attempts=2 "), "{completion}");
}

// A reply that is JSON but does not fit the schema is nudged the same way,
// the nudge naming each fault at its path, so a slip of shape never reaches
// the guest as a candidate it cannot read.
#[tokio::test]
async fn model_nudged_off_schema() {
    let captured = Captured::install();
    let fake =
        FakeOpenAi::serve(Config::replies([r#"{"findings":"none","verdict":"pass"}"#, PASS])).await;
    let client = client(&fake).await;
    let scratch = scratch();
    scratch.write("tree/.keep", "");
    run_guest_over(
        test_programs::MODEL_CHECK_ACCEPTED,
        &["lend=./tree"],
        &client,
        [scratch.mount(false)],
    )
    .await;

    let requests = fake.requests();
    assert_eq!(requests.len(), 2);
    let second = requests[1].messages();
    let tail = &second[second.len() - 2..];
    assert_eq!(
        tail[0],
        ("assistant".to_owned(), r#"{"findings":"none","verdict":"pass"}"#.to_owned())
    );
    assert_eq!(tail[1].0, "user");
    let nudge = &tail[1].1;
    assert!(
        nudge.starts_with("Your last reply is JSON but not in the shape the prompt asked for ("),
        "{nudge}"
    );
    assert!(nudge.contains("at `/findings`: "), "the fault names its path: {nudge}");
    assert!(nudge.contains("\"array\""), "the fault names the type due: {nudge}");
    assert_eq!(requests[1].tools(), ["read", "list"]);
    assert_eq!(requests[1].body["response_format"]["type"], "json_object");
    let debug = captured
        .events()
        .into_iter()
        .find(|event| event.contains("nudging under JSON mode"))
        .expect("the nudge debug event");
    assert!(debug.contains(r#"fault=at `/findings`: value is not of type "array""#), "{debug}");
    assert!(!debug.contains("none"), "the debug event masks the instance value: {debug}");
    let completion = captured.completion();
    assert!(completion.contains(r#"outcome="ok""#), "{completion}");
    assert!(completion.contains("attempts=2 "), "{completion}");
}

// A tool call made in a closing round is not run: each is answered with the
// JSON answer as what is due, the next round still under JSON mode with the
// tools declared, so a provider whose JSON mode does not silence the tools
// still ends; the text that follows is the candidate.
#[tokio::test]
async fn model_nudge_tool_call() {
    let captured = Captured::install();
    let fake = FakeOpenAi::serve(Config::rounds([
        Round::Text("Let me check the tree first.".to_owned()),
        Round::Call("list".to_owned(), json!({ "path": "." })),
        Round::Text(PASS.to_owned()),
    ]))
    .await;
    let client = client(&fake).await;
    let scratch = scratch();
    scratch.write("tree/.keep", "");
    run_guest_over(
        test_programs::MODEL_CHECK_ACCEPTED,
        &["lend=./tree"],
        &client,
        [scratch.mount(false)],
    )
    .await;

    let requests = fake.requests();
    assert_eq!(requests.len(), 3);
    let formats: Vec<&str> =
        requests.iter().map(|r| r.body["response_format"]["type"].as_str().unwrap()).collect();
    assert_eq!(formats, ["json_schema", "json_object", "json_object"]);
    for request in &requests {
        assert_eq!(request.tools(), ["read", "list"]);
    }
    let refusal = requests[2].last("tool").expect("the refused call is answered as a tool result");
    assert!(refusal.starts_with("not run: your final answer is due now."), "{refusal}");
    let completion = captured.completion();
    assert!(completion.contains(r#"outcome="ok""#), "{completion}");
    assert!(completion.contains("attempts=2 "), "{completion}");
}

// The nudge is one per candidate: a correction turn carries the schema
// again, and a second prose reply after it is given a second closing round
// rather than put to the check as it stands; the tools are declared on
// every round.
#[tokio::test]
async fn model_nudge_post_correct() {
    let captured = Captured::install();
    let fake = FakeOpenAi::serve(Config::replies([
        "Let me look at the claims.",
        FAIL,
        "Revising the verdict now.",
        PASS,
    ]))
    .await;
    let client = client(&fake).await;
    let scratch = scratch();
    scratch.write("tree/.keep", "");
    run_guest_over(
        test_programs::MODEL_CHECK_CORRECTED,
        &["lend=./tree"],
        &client,
        [scratch.mount(false)],
    )
    .await;

    let requests = fake.requests();
    assert_eq!(requests.len(), 4);
    let formats: Vec<&str> =
        requests.iter().map(|r| r.body["response_format"]["type"].as_str().unwrap()).collect();
    assert_eq!(formats, ["json_schema", "json_object", "json_schema", "json_object"]);
    for request in &requests {
        assert_eq!(request.tools(), ["read", "list"], "the tools are declared on every round");
    }
    let third = requests[2].messages();
    let tail = &third[third.len() - 2..];
    assert_eq!(tail[0], ("assistant".to_owned(), FAIL.to_owned()));
    assert!(tail[1].1.starts_with("## Previous answer (rejected)\n\n"), "{}", tail[1].1);
    let fourth = requests[3].messages();
    let tail = &fourth[fourth.len() - 2..];
    assert_eq!(tail[0], ("assistant".to_owned(), "Revising the verdict now.".to_owned()));
    assert!(tail[1].1.starts_with("Your last reply is not one well-formed JSON value ("));
    let completion = captured.completion();
    assert!(completion.contains(r#"outcome="corrected""#), "{completion}");
    assert!(completion.contains("attempts=4 "), "{completion}");
}

// The nudge is a round like any other: with none left after it, the
// completion is exhausted before a candidate ever reaches the guest.
#[tokio::test]
async fn model_nudge_round() {
    let fake = FakeOpenAi::serve(Config::replies(["Analyzing the claims."])).await;
    let client = client_with(
        &fake,
        ConnectOptions {
            max_rounds: 1,
            ..ConnectOptions::default()
        },
    )
    .await;
    expect_error("no answer after 1 model round-trips", &["nudged", "budget"], &client).await;
    assert_eq!(fake.requests().len(), 1);
}

// The rejected candidate's findings carry a marker the correction quotes. A
// first client, with `log_content` off, logs the rejection without it; a
// second, with it on, logs the correction whole.
#[tokio::test]
async fn model_check_corrected() {
    const SECRET: &str = "omniaCheckSecret42";
    let rejected = format!(r#"{{"findings":["{SECRET}"],"verdict":"fail"}}"#);
    let captured = Captured::install();
    let fake = FakeOpenAi::serve(Config::replies([rejected.as_str(), PASS]).billed()).await;
    let client = client(&fake).await;
    run_guest(test_programs::MODEL_CHECK_CORRECTED, &[], &client).await;

    // The second round carries the rejected candidate as the assistant
    // turn and the guest's correction, verbatim, as the user turn after it.
    let requests = fake.requests();
    assert_eq!(requests.len(), 2);
    let second = requests[1].messages();
    let tail = &second[second.len() - 2..];
    assert_eq!(tail[0], ("assistant".to_owned(), rejected.clone()));
    assert_eq!(tail[1].0, "user");
    let correction = &tail[1].1;
    assert!(correction.starts_with("## Previous answer (rejected)\n\n"), "{correction}");
    assert!(correction.contains(&rejected), "{correction}");
    assert!(correction.contains("## Findings\n\nverdict must be `pass`"), "{correction}");

    // The completion line reports the correction and bills both rounds.
    let completion = captured.completion();
    assert!(completion.contains(r#"outcome="corrected""#), "{completion}");
    assert!(completion.contains("attempts=2 "), "{completion}");
    for billed in [
        "input_tokens=60 ",
        "cache_read_tokens=20 ",
        "output_tokens=14 ",
        "reasoning_tokens=4 ",
        "total_tokens=74 ",
    ] {
        assert!(completion.contains(billed), "{billed}: {completion}");
    }
    let events = captured.events();
    let rejection = |event: &String| event.contains("message=check rejected the candidate");
    assert!(events.iter().any(rejection), "{events:#?}");
    for event in &events {
        assert!(!event.contains(SECRET), "the correction reached a log line: {event}");
    }

    let fake = FakeOpenAi::serve(Config::replies([rejected.as_str(), PASS])).await;
    let logged = ConnectOptions {
        log_content: true,
        ..ConnectOptions::default()
    };
    let client = client_with(&fake, logged).await;
    run_guest(test_programs::MODEL_CHECK_CORRECTED, &[], &client).await;
    let events = captured.events();
    let correction_line = |event: &&String| event.contains("message=correction turn");
    assert!(
        events.iter().filter(correction_line).any(|event| event.contains(SECRET)),
        "the correction was logged: {events:#?}"
    );
}

#[tokio::test]
async fn model_check_exhausted() {
    let fake = FakeOpenAi::serve(Config::replies([FAIL])).await;
    let client = client(&fake).await;
    run_guest(test_programs::MODEL_CHECK_EXHAUSTED, &[], &client).await;

    // Every round offered a candidate; each request carries every rejected
    // candidate and correction before it, and the last rejection ends the
    // completion with rounds to spare.
    let requests = fake.requests();
    assert_eq!(requests.len(), MAX_CANDIDATES);
    for (index, request) in requests.iter().enumerate() {
        assert_eq!(request.messages().len(), 1 + 2 * index, "request {index}");
    }
}

// The candidate budget is the deployment's: raised, the check is offered
// that many candidates, each corrected, before the last rejection ends it.
#[tokio::test]
async fn model_check_candidates() {
    let fake = FakeOpenAi::serve(Config::replies([FAIL])).await;
    let client = client_with(
        &fake,
        ConnectOptions {
            max_candidates: 4,
            ..ConnectOptions::default()
        },
    )
    .await;
    run_guest(test_programs::MODEL_CHECK_EXHAUSTED, &[], &client).await;

    let requests = fake.requests();
    assert_eq!(requests.len(), 4);
    for (index, request) in requests.iter().enumerate() {
        assert_eq!(request.messages().len(), 1 + 2 * index, "request {index}");
    }
}

// The round budget bounds a completion that never answers: a model calling
// tools forever is ended as exhausted once the rounds are spent.
#[tokio::test]
async fn model_rounds_exhausted() {
    let captured = Captured::install();
    let fake =
        FakeOpenAi::serve(Config::calls(std::iter::repeat_n(("lookup", json!({})), 8))).await;
    let client = client_with(
        &fake,
        ConnectOptions {
            max_rounds: 3,
            ..ConnectOptions::default()
        },
    )
    .await;
    expect_error("no answer after 3 model round-trips", &["tools", "budget"], &client).await;
    let requests = fake.requests();
    assert_eq!(requests.len(), 3);
    assert!(requests[0].body.get("tool_choice").is_none(), "{}", requests[0].body);
    assert!(requests[1].body.get("tool_choice").is_none(), "{}", requests[1].body);
    assert_eq!(requests[2].body["tool_choice"], "none", "the last round forbids tool calls");
    assert_eq!(requests[2].tools(), ["lookup"], "the last round keeps the tools declared");
    let completion = captured.completion();
    assert!(completion.contains(r#"outcome="exhausted""#), "{completion}");
}

// The last round of the budget is the model's to answer in: the request
// forbids tool calls with the tools still declared, so a provider that
// honours `tool_choice` answers the question the rounds before it were spent
// acting on, and the completion is `ok` where it would have been exhausted.
#[tokio::test]
async fn model_rounds_finish() {
    let captured = Captured::install();
    let fake = FakeOpenAi::serve(Config::rounds([
        Round::Call("lookup".to_owned(), json!({})),
        Round::Call("lookup".to_owned(), json!({})),
        Round::Text("tool failed: no data".to_owned()),
    ]))
    .await;
    let client = client_with(
        &fake,
        ConnectOptions {
            max_rounds: 3,
            ..ConnectOptions::default()
        },
    )
    .await;
    run_guest(test_programs::MODEL_TOOL_FAILURE, &[], &client).await;

    let requests = fake.requests();
    assert_eq!(requests.len(), 3);
    assert!(requests[1].body.get("tool_choice").is_none(), "{}", requests[1].body);
    assert_eq!(requests[2].body["tool_choice"], "none");
    assert_eq!(requests[2].tools(), ["lookup"]);
    let completion = captured.completion();
    assert!(completion.contains(r#"outcome="ok""#), "{completion}");
}

// A reply the provider cut at the token bound is read as cut by its finish
// reason: its tool call is not run, since the arguments a server parses out
// of a cut reply are not the ones the model wrote, and is answered with the
// cap and the way within it; the round after is open to tools, the call
// sent whole runs, and the completion line counts the cut.
#[tokio::test]
async fn model_reply_cut() {
    let captured = Captured::install();
    let fake = FakeOpenAi::serve(Config::rounds([
        Round::Cut("list".to_owned(), json!({})),
        Round::Call("list".to_owned(), json!({ "path": "." })),
        Round::Text(PASS.to_owned()),
    ]))
    .await;
    let client = client(&fake).await;
    let scratch = scratch();
    scratch.write("tree/.keep", "");
    run_guest_over(
        test_programs::MODEL_CHECK_ACCEPTED,
        &["lend=./tree"],
        &client,
        [scratch.mount(false)],
    )
    .await;

    let requests = fake.requests();
    assert_eq!(requests.len(), 3);
    let refusal = requests[1].last("tool").expect("the cut call is answered, not run");
    assert!(
        refusal.starts_with("not run: your reply ran to the cap of 32768 tokens and was cut there"),
        "{refusal}"
    );
    assert!(refusal.contains("Send smaller calls"), "{refusal}");
    assert!(requests[1].body.get("tool_choice").is_none(), "{}", requests[1].body);
    assert_eq!(
        requests[2].last("tool").as_deref(),
        Some(r#"[{"name":".keep","is_directory":false}]"#),
        "the call sent whole ran"
    );
    let completion = captured.completion();
    assert!(completion.contains(r#"outcome="ok""#), "{completion}");
    assert!(completion.contains("cut=1 "), "{completion}");
    let round = captured
        .events()
        .into_iter()
        .find(|event| event.contains("message=round answered") && event.contains("cut=true"))
        .expect("the round answered event names the cut");
    assert!(round.contains("output_tokens=32768"), "{round}");
}

// A reply cut at the token bound whose provider reports `tool_calls` for
// it — vLLM under auto tool choice, its parser having salvaged a call from
// the cut text — is read as cut by its bill alone and treated the same: the
// call refused, not run, and the round after open.
#[tokio::test]
async fn model_reply_cut_salvaged() {
    let captured = Captured::install();
    let fake = FakeOpenAi::serve(Config::rounds([
        Round::Salvaged("list".to_owned(), json!({})),
        Round::Call("list".to_owned(), json!({ "path": "." })),
        Round::Text(PASS.to_owned()),
    ]))
    .await;
    let client = client(&fake).await;
    let scratch = scratch();
    scratch.write("tree/.keep", "");
    run_guest_over(
        test_programs::MODEL_CHECK_ACCEPTED,
        &["lend=./tree"],
        &client,
        [scratch.mount(false)],
    )
    .await;

    let requests = fake.requests();
    assert_eq!(requests.len(), 3);
    let refusal = requests[1].last("tool").expect("the cut call is answered, not run");
    assert!(
        refusal.starts_with("not run: your reply ran to the cap of 32768 tokens and was cut there"),
        "{refusal}"
    );
    assert_eq!(
        requests[2].last("tool").as_deref(),
        Some(r#"[{"name":".keep","is_directory":false}]"#),
        "the call sent whole ran"
    );
    let completion = captured.completion();
    assert!(completion.contains(r#"outcome="ok""#), "{completion}");
    assert!(completion.contains("cut=1 "), "{completion}");
    assert!(
        captured
            .events()
            .into_iter()
            .any(|event| event.contains("message=round answered") && event.contains("cut=true")),
        "the round answered event names the cut"
    );
}

// The call's arguments carry a marker. A first client, with `log_content`
// off, logs the call without them, and the genai library's line printing the
// reply is discarded. A second, with it on, logs both.
#[tokio::test]
async fn model_tool_roundtrip() {
    const SECRET: &str = "omniaToolSecret42";
    let captured = Captured::install();
    let args = json!({ "query": SECRET });
    let expected = args.to_string();
    let fake = FakeOpenAi::serve(Config::tool("lookup", args.clone())).await;
    let client = client(&fake).await;
    run_guest(test_programs::MODEL_TOOL_ROUNDTRIP, &[&expected], &client).await;

    // The first request advertised the guest's tool; the second carried the
    // guest's result under the call's id, and became the answer.
    let requests = fake.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].tools(), ["lookup"]);
    assert_eq!(requests[1].last("tool").as_deref(), Some("42"));
    let tool_message = requests[1].body["messages"]
        .as_array()
        .and_then(|messages| messages.iter().find(|m| m["role"] == "tool"))
        .expect("a tool message");
    assert_eq!(tool_message["tool_call_id"], "call_1");
    let events = captured.events();
    assert!(events.iter().any(|event| event.contains("message=tool call ")), "{events:#?}");
    for event in &events {
        assert!(!event.contains(SECRET), "the call's arguments reached a log line: {event}");
    }

    let fake = FakeOpenAi::serve(Config::tool("lookup", args)).await;
    let logged = ConnectOptions {
        log_content: true,
        ..ConnectOptions::default()
    };
    let client = client_with(&fake, logged).await;
    run_guest(test_programs::MODEL_TOOL_ROUNDTRIP, &[&expected], &client).await;
    let events = captured.events();
    for line in ["message=tool call args", "message=AI Response body"] {
        assert!(
            events.iter().any(|event| event.contains(line) && event.contains(SECRET)),
            "{line} carried the call's arguments: {events:#?}"
        );
    }
}

#[tokio::test]
async fn model_tool_failure() {
    let fake = FakeOpenAi::serve(Config::tool("lookup", json!({}))).await;
    let client = client(&fake).await;
    run_guest(test_programs::MODEL_TOOL_FAILURE, &[], &client).await;

    // A repairable failure goes back to the model as the tool's result.
    let requests = fake.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1].last("tool").as_deref(), Some("tool `lookup` failed: no data"));
}

// A call to a tool the request never declared is answered as the model's
// slip, naming what it may call, and the completion goes on: the host, which
// would end it, is never asked.
#[tokio::test]
async fn model_undeclared_tool() {
    let fake = FakeOpenAi::serve(Config::tool("lookup", json!({}))).await;
    let client = client(&fake).await;
    run_guest(test_programs::MODEL_UNDECLARED_TOOL, &[], &client).await;

    let requests = fake.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].tools(), Vec::<String>::new());
    assert_eq!(
        requests[1].last("tool").as_deref(),
        Some("tool `lookup` failed: `lookup` is not declared; this request declares no tools")
    );
}

// With tools declared, the refusal names them, so the model's next call is
// one of them; the lend's tools are among the names.
#[tokio::test]
async fn model_undeclared_named() {
    let fake = FakeOpenAi::serve(Config::calls([
        ("write", json!({ "path": "a" })),
        ("lookup", json!({})),
    ]))
    .await;
    let client = client(&fake).await;
    let (scratch, _) = tree();
    run_guest_over(
        test_programs::MODEL_TOOL_ROUNDTRIP,
        &["lend=./tree"],
        &client,
        [scratch.mount(false)],
    )
    .await;

    let requests = fake.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(
        requests[1].last("tool").as_deref(),
        Some(
            "tool `write` failed: `write` is not declared; the tools are `lookup`, `read`, `list`"
        )
    );
    assert_eq!(requests[2].last("tool").as_deref(), Some("42"), "the declared call ran");
}

// The same call failing the same way is counted: the result names the
// count from the third failure, and the fifth ends the completion as
// exhausted naming the call, with rounds to spare.
#[tokio::test]
async fn model_tool_repeated() {
    let captured = Captured::install();
    let fake =
        FakeOpenAi::serve(Config::calls(std::iter::repeat_n(("lookup", json!({ "q": 1 })), 8)))
            .await;
    let client = client(&fake).await;
    expect_error(
        "tool `lookup` failed 5 times with the same arguments: tool `lookup` has no handler",
        &["tools", "budget"],
        &client,
    )
    .await;

    let requests = fake.requests();
    assert_eq!(requests.len(), 5, "the fifth failure ends the completion before a sixth round");
    let second = requests[2].last("tool").expect("the second failure");
    assert!(!second.contains("has now failed"), "no note before the third: {second}");
    let third = requests[3].last("tool").expect("the third failure");
    assert!(third.starts_with("tool `lookup` failed: tool `lookup` has no handler"), "{third}");
    assert!(third.contains("This exact call has now failed 3 times"), "{third}");
    assert!(third.contains("after 5 identical failures"), "{third}");
    let completion = captured.completion();
    assert!(completion.contains(r#"outcome="exhausted""#), "{completion}");
}

// The repeat budget is the deployment's, and counts one call's arguments
// alone: lowered, it ends the completion sooner, while calls differing in
// their arguments are never counted together.
#[tokio::test]
async fn model_tool_repeats_knob() {
    let fake =
        FakeOpenAi::serve(Config::calls(std::iter::repeat_n(("lookup", json!({ "q": 1 })), 8)))
            .await;
    let client = client_with(
        &fake,
        ConnectOptions {
            max_repeats: 2,
            ..ConnectOptions::default()
        },
    )
    .await;
    expect_error("failed 2 times with the same arguments", &["tools", "budget"], &client).await;
    assert_eq!(fake.requests().len(), 2);

    let fake =
        FakeOpenAi::serve(Config::calls((0..8).map(|n| ("lookup", json!({ "q": n }))))).await;
    let client = client_with(
        &fake,
        ConnectOptions {
            max_repeats: 2,
            max_rounds: 6,
            ..ConnectOptions::default()
        },
    )
    .await;
    expect_error("no answer after 6 model round-trips", &["tools", "budget"], &client).await;
    assert_eq!(fake.requests().len(), 6, "distinct arguments spend the rounds, never the repeats");
}

// A result past the backend's cap reaches the model cut to its head and
// its tail with the omitted count between them, where the host's cap would
// have let it fill the context window.
#[tokio::test]
async fn model_result_capped() {
    let fake = FakeOpenAi::serve(Config::rounds([
        Round::Call("read".to_owned(), json!({ "path": "big.txt" })),
        Round::Text(PASS.to_owned()),
    ]))
    .await;
    let client = client(&fake).await;
    let scratch = scratch();
    scratch.write("tree/big.txt", "x".repeat(200_000));
    run_guest_over(
        test_programs::MODEL_CHECK_ACCEPTED,
        &["lend=./tree"],
        &client,
        [scratch.mount(false)],
    )
    .await;

    let requests = fake.requests();
    assert_eq!(requests.len(), 2);
    let result = requests[1].last("tool").expect("the read's result");
    let marker = "\n[… 134464 bytes omitted …]\n";
    assert_eq!(result.len(), 65_536 + marker.len(), "the cap, and the marker");
    let (head, rest) = result.split_once(marker).expect("the marker between head and tail");
    assert_eq!(head, "x".repeat(32_768), "the head is the first half of the cap");
    assert_eq!(rest, "x".repeat(32_768), "the tail is the second");
}

#[tokio::test]
async fn model_fanout() {
    const WIDTH: usize = 4;
    let fake = FakeOpenAi::serve(Config::echo().gate(WIDTH)).await;
    let client = client(&fake).await;
    run_guest(test_programs::MODEL_FANOUT, &[&WIDTH.to_string()], &client).await;

    // Every completion's request was in flight at once, each its own.
    assert_eq!(fake.peak_in_flight(), WIDTH);
    let mut seams: Vec<_> =
        fake.requests().iter().filter_map(|request| request.last("user")).collect();
    seams.sort();
    assert_eq!(seams, ["seam 0", "seam 1", "seam 2", "seam 3"]);
}

#[tokio::test]
async fn model_tool_fanout() {
    const WIDTH: usize = 4;
    let fake = FakeOpenAi::serve(Config::tool("lookup", json!({})).gate(WIDTH)).await;
    let client = client(&fake).await;
    run_guest(test_programs::MODEL_TOOL_FANOUT, &[&WIDTH.to_string()], &client).await;

    // Four tool calls answered with their own seams, each carried back to
    // the provider in its own conversation.
    assert_eq!(fake.peak_in_flight(), WIDTH);
    let requests = fake.requests();
    assert_eq!(requests.len(), 2 * WIDTH);
    let mut results: Vec<_> = requests.iter().filter_map(|request| request.last("tool")).collect();
    results.sort();
    assert_eq!(results, ["seam 0", "seam 1", "seam 2", "seam 3"]);
}

#[tokio::test]
async fn model_fanout_abandon() {
    const WIDTH: usize = 4;
    let fake = FakeOpenAi::serve(Config::echo().fault(Fault::Park)).await;
    let client = client(&fake).await;

    let guest = tokio::spawn({
        let client = client.clone();
        async move {
            run_guest(test_programs::MODEL_FANOUT_ABANDON, &[&WIDTH.to_string()], &client).await;
        }
    });
    // Every completion is mid-request at once; the first released is the
    // winner, and the guest drops the rest.
    fake.await_parked(WIDTH).await;
    assert_eq!(fake.peak_in_flight(), WIDTH);
    assert!(fake.release_one());
    guest.await.expect("the guest task joins");

    // The losers' requests were given up on, not answered: nothing beyond
    // the four issued was asked for.
    fake_openai::poll(
        || fake.abandoned() == WIDTH - 1,
        std::time::Duration::from_secs(5),
        &format!("{} abandoned request(s), have {}", WIDTH - 1, fake.abandoned()),
    )
    .await;
    assert_eq!(fake.requests().len(), WIDTH);
    fake.release_all();
}

#[tokio::test]
async fn model_expect_error() {
    let fake = FakeOpenAi::serve(Config::echo().fault(Fault::Status {
        status: 500,
        retry_after: None,
    }))
    .await;
    let client = client(&fake).await;
    expect_error("status code '500", &[], &client).await;
    assert_eq!(fake.requests().len(), 1);
}
