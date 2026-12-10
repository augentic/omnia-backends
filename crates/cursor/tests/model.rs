//! The `omnia:model` contract, one scenario per guest program: the guest
//! (`crates/test-programs/programs/model/`) asserts what it observes over an
//! `omnia_cursor::Client` and traps on failure; the test asserts what reached
//! the fake `cursor-sdk-bridge` and that every spawned process is gone again.
//! Every completion lends the fake's home, where the confined fake finds its
//! script and log; the worker-grant rows are the `worker` suite's.

mod support;

use omnia_cursor::ConnectOptions;
use omnia_test::host::scratch;
use serde_json::{Value, json};
use support::capture::Captured;
use support::fake_bridge::{
    self, Codec, Config, Event, Fault, History as _, Log, Point, Rpc, Spawnable,
};
use support::harness::{
    await_gone, connect, options, run_guest, run_guest_lending, run_guest_over, sole_agent,
    spawning,
};

// A guest program without a matching test here fails to compile.
test_programs::foreach_model!();

// The candidates the `check_*` fakes propose, spelled as the backend's schema
// extraction re-serializes them (sorted keys), so a correction quotes them
// verbatim.
const PASS: &str = r#"{"findings":[],"verdict":"pass"}"#;
const FAIL: &str = r#"{"findings":["x"],"verdict":"fail"}"#;

#[tokio::test]
async fn model_echo_text() {
    let fake = Spawnable::new(&Config::echo());
    let client = spawning(&fake, 1).await;
    run_guest(test_programs::MODEL_ECHO_TEXT, &[], &client).await;
    await_gone(&fake).await;

    let log = fake.log();
    let workers = log.workers();
    assert_eq!(workers.len(), 1, "one process served the completion: {}", log.summary());
    let (agent, sequence) = sole_agent(&workers[0]);
    assert_eq!(sequence, [Rpc::CreateAgent, Rpc::Send, Rpc::CloseAgent, Rpc::DeleteAgent]);
    assert!(workers[0].ended_with(Rpc::Shutdown), "the lease closed its process");

    // delete is scoped to the create-time cwd and repeats the api key
    let deleted = workers[0].saw(Rpc::DeleteAgent)[0];
    let created = workers[0].saw(Rpc::CreateAgent)[0];
    assert_eq!(created.agent.as_deref(), Some(agent.as_str()));
    assert!(!created.text("cwd").is_empty(), "CreateAgent names a cwd: {}", created.arg);
    assert_eq!(deleted.text("cwd"), created.text("cwd"));
    assert_eq!(created.arg["apiKeyPresent"], true);
    assert_eq!(deleted.arg["apiKeyPresent"], true);
    assert_eq!(deleted.arg["apiKeyMatchesCreate"], true);

    // the worker's environment is the allowlist: the key reaches it on the
    // wire alone, and a credential the host process holds for another
    // backend never does, so no shell child of the agent can print either
    let env = created.arg["env"].as_array().expect("the worker's environment");
    assert!(env.contains(&json!("PATH")), "{env:?}");
    assert!(!env.contains(&json!("CURSOR_API_KEY")), "{env:?}");
    assert!(!env.contains(&json!(fake_bridge::PLANTED_SECRET)), "{env:?}");
    assert_eq!(created.arg["granted"], json!({}), "no grant: nothing set beyond the allowlist");

    // the home lent and no shell root named: the read-only tools alone
    assert_eq!(created.arg["tools"], json!(["glob", "grep", "ls", "mcp", "read"]));
}

// A completion lending nothing runs its worker in a private directory the
// fake finds no script or log in: it answers as the echo, and nothing of the
// completion reaches the home.
#[tokio::test]
async fn model_echo_text_unlent() {
    let fake = Spawnable::new(&Config::echo());
    let client = spawning(&fake, 1).await;
    run_guest_lending(test_programs::MODEL_ECHO_TEXT, &[], &client, []).await;
    await_gone(&fake).await;

    assert!(fake.log().events.is_empty(), "{}", fake.log().summary());
}

// A worker grant over a lend under a shell root reaches the worker as the
// boundary lays it: the variable set, the proxy in its environment, and the
// shell on. What the grant's `~/` spells, what it reads, and what the lay
// refuses are the `worker` suite's.
#[tokio::test]
async fn model_worker() {
    let fake = Spawnable::new(&Config::echo());
    let client = connect(ConnectOptions {
        shell_roots: vec![fake.home().to_path_buf()],
        ..options(1)
    })
    .await;
    let grant = ["env:OMNIA_TEST_TOOLS=rust", "egress:registry.npmjs.org"];
    run_guest(test_programs::MODEL_WORKER, &grant, &client).await;
    await_gone(&fake).await;

    let log = fake.log();
    let (_, sequence) = sole_agent(&log);
    assert_eq!(sequence, [Rpc::CreateAgent, Rpc::Send, Rpc::CloseAgent, Rpc::DeleteAgent]);
    let created = log.saw(Rpc::CreateAgent)[0];
    assert_eq!(created.arg["granted"], json!({ "OMNIA_TEST_TOOLS": "rust" }), "{}", created.arg);
    let env = created.arg["env"].as_array().expect("the worker's environment");
    assert!(env.contains(&json!("HTTPS_PROXY")), "{env:?}");
    assert_eq!(created.arg["tools"], json!(["glob", "grep", "ls", "mcp", "read", "shell"]));
}

// A lent workspace is the agent's working directory, canonical, with the
// read-only tools on and no shell: nothing names it a shell root.
#[tokio::test]
async fn model_lend() {
    let fake = Spawnable::new(&Config::echo());
    let client = spawning(&fake, 1).await;
    run_guest_over(test_programs::MODEL_LEND, &[Spawnable::MOUNT], &client, []).await;
    await_gone(&fake).await;

    let log = fake.log();
    let (_, sequence) = sole_agent(&log);
    assert_eq!(sequence, [Rpc::CreateAgent, Rpc::Send, Rpc::CloseAgent, Rpc::DeleteAgent]);
    let created = log.saw(Rpc::CreateAgent)[0];
    assert_eq!(created.text("cwd"), fake.home().to_string_lossy(), "{}", created.arg);
    assert_eq!(created.arg["tools"], json!(["glob", "grep", "ls", "mcp", "read"]));
}

// The guest moves its lend, the fake's home, aside and links the name out of
// the mount from inside its tool, and the process dies once that call is
// answered. A tool has run, so the loss fails the completion. The log is
// read from `held`, where the guest moved the home; the process writes
// nothing after the swap, and nothing reaches past the link.
#[tokio::test]
async fn model_lend_swap() {
    let escape = scratch();
    let config = Config::tool("swap").fault_on(1, Fault::KillAfterCallback);
    let mut fake = Spawnable::nested(&config, "tree");
    let client = spawning(&fake, 1).await;
    let name = escape.path().file_name().expect("a scratch has a name").to_string_lossy();
    let target = format!("../{name}");
    run_guest_lending(
        test_programs::MODEL_LEND_SWAP,
        &["tree", &target, "cursor-sdk-bridge exited"],
        &client,
        [fake.outer()],
    )
    .await;
    fake.moved("held");
    await_gone(&fake).await;

    assert!(fake.home().join("log.jsonl").is_file(), "the log is at held");
    let log = fake.log();
    let workers = log.workers();
    assert_eq!(workers.len(), 1, "a tool had run, so nothing restarted: {}", log.summary());
    let escaped = std::fs::read_dir(escape.path()).expect("reading the escape").count();
    assert_eq!(escaped, 0, "nothing passed the link");
}

#[tokio::test]
async fn model_check_accepted() {
    let fake = Spawnable::new(&Config::replies([PASS]));
    let client = spawning(&fake, 1).await;
    run_guest(test_programs::MODEL_CHECK_ACCEPTED, &[], &client).await;
    await_gone(&fake).await;

    let log = fake.log();
    let (_, sequence) = sole_agent(&log);
    assert_eq!(sequence, [Rpc::CreateAgent, Rpc::Send, Rpc::CloseAgent, Rpc::DeleteAgent]);
    assert!(log.saw(Rpc::Send)[0].text("text").contains("judge this"));
}

// The rejected candidate's findings carry a marker the correction quotes. A
// first client, with `log_content` off, logs the rejection without it; a
// second, with it on, logs the correction whole.
#[tokio::test]
async fn model_check_corrected() {
    const SECRET: &str = "omniaCheckSecret42";
    let rejected = format!(r#"{{"findings":["{SECRET}"],"verdict":"fail"}}"#);
    let captured = Captured::install();
    let fake = Spawnable::new(&Config::replies([rejected.as_str(), PASS]));
    let quiet = spawning(&fake, 1).await;
    run_guest(test_programs::MODEL_CHECK_CORRECTED, &[], &quiet).await;
    await_gone(&fake).await;

    let log = fake.log();
    let (_, sequence) = sole_agent(&log);
    assert_eq!(
        sequence,
        [Rpc::CreateAgent, Rpc::Send, Rpc::Send, Rpc::CloseAgent, Rpc::DeleteAgent],
        "the correction goes on the same agent"
    );

    // the session persists, so the second send is the correction alone
    let sends = log.saw(Rpc::Send);
    let correction = sends[1].text("text");
    assert!(correction.starts_with("## Previous answer (rejected)\n\n"), "{correction}");
    assert!(correction.contains(&rejected), "{correction}");
    assert!(correction.contains("## Findings\n\nverdict must be `pass`"), "{correction}");
    let events = captured.events();
    let rejection = |event: &String| event.contains("message=check rejected the candidate");
    assert!(events.iter().any(rejection), "{events:#?}");
    for event in &events {
        assert!(!event.contains(SECRET), "the correction reached a log line: {event}");
    }

    let logged = connect(ConnectOptions {
        log_content: true,
        ..options(1)
    })
    .await;
    run_guest(test_programs::MODEL_CHECK_CORRECTED, &[], &logged).await;
    await_gone(&fake).await;
    let events = captured.events();
    let correction_line = |event: &&String| event.contains("message=correction turn");
    assert!(
        events.iter().filter(correction_line).any(|event| event.contains(SECRET)),
        "the correction was logged: {events:#?}"
    );
}

#[tokio::test]
async fn model_check_nudged() {
    let fake =
        Spawnable::new(&Config::replies(["Analyzing the claims to produce the verdict.", PASS]));
    let client = spawning(&fake, 1).await;
    run_guest(test_programs::MODEL_CHECK_ACCEPTED, &[], &client).await;
    await_gone(&fake).await;

    let log = fake.log();
    let (_, sequence) = sole_agent(&log);
    assert_eq!(
        sequence,
        [Rpc::CreateAgent, Rpc::Send, Rpc::Send, Rpc::CloseAgent, Rpc::DeleteAgent],
        "the nudge goes on the same agent"
    );
    let sends = log.saw(Rpc::Send);
    let nudge = sends[1].text("text");
    assert!(
        nudge.starts_with(
            "Your last reply is not one well-formed JSON value (expected value at line 1 column 1)"
        ),
        "{nudge}"
    );
    assert!(!nudge.contains("## Findings"), "no check ran on the narration: {nudge}");
}

// A reply that opens a JSON document and does not close it is nudged as raw
// text, the nudge naming where the parser stopped, rather than checked as a
// fragment of itself.
#[tokio::test]
async fn model_check_malformed() {
    let fake = Spawnable::new(&Config::replies([r#"{"findings":[],"verdict":"pass""#, PASS]));
    let client = spawning(&fake, 1).await;
    run_guest(test_programs::MODEL_CHECK_ACCEPTED, &[], &client).await;
    await_gone(&fake).await;

    let log = fake.log();
    let (_, sequence) = sole_agent(&log);
    assert_eq!(
        sequence,
        [Rpc::CreateAgent, Rpc::Send, Rpc::Send, Rpc::CloseAgent, Rpc::DeleteAgent],
        "the nudge goes on the same agent"
    );
    let sends = log.saw(Rpc::Send);
    let nudge = sends[1].text("text");
    assert!(
        nudge.starts_with(
            "Your last reply is not one well-formed JSON value (EOF while parsing an object at \
             line 1 column "
        ),
        "{nudge}"
    );
    assert!(!nudge.contains("## Findings"), "no check ran on the malformed document: {nudge}");
}

#[tokio::test]
async fn model_check_exhausted() {
    let fake = Spawnable::new(&Config::replies([FAIL]));
    let client = spawning(&fake, 1).await;
    run_guest(test_programs::MODEL_CHECK_EXHAUSTED, &[], &client).await;
    await_gone(&fake).await;

    let log = fake.log();
    let (_, sequence) = sole_agent(&log);
    assert_eq!(
        sequence,
        [Rpc::CreateAgent, Rpc::Send, Rpc::Send, Rpc::CloseAgent, Rpc::DeleteAgent],
        "the round budget is the opening prompt plus one correction"
    );
}

// One tool-calling completion in `codec`.
async fn tool_roundtrip(codec: Codec) {
    let fake = Spawnable::new(&Config::tool("lookup").codec(codec));
    let client = spawning(&fake, 1).await;
    run_guest(test_programs::MODEL_TOOL_ROUNDTRIP, &[], &client).await;
    await_gone(&fake).await;
    called_back(&fake.log());
}

// The fake's one process advertised the guest's tool, and its one
// `CallCustomTool` reached the client's endpoint with the URL and token the
// handshake sent in `SetToolCallback`, never on the process's command line.
fn called_back(log: &Log) {
    let workers = log.workers();
    assert_eq!(workers.len(), 1);
    let worker = &workers[0];
    assert_eq!(
        worker.saw(Rpc::CreateAgent)[0].arg["customTools"],
        json!(["lookup"]),
        "CreateAgent advertised the guest's function tool"
    );

    let callbacks = worker.callbacks();
    assert_eq!(callbacks.len(), 1, "one CallCustomTool POST: {}", log.summary());
    assert_eq!(callbacks[0].arg["status"], 200, "{}", callbacks[0].arg);

    let (url, token) = (callbacks[0].text("url"), callbacks[0].text("token"));
    let arguments = worker.arguments();
    assert!(
        !arguments.iter().any(|argument| argument == token),
        "the callback token is an argument: {arguments:?}"
    );
    assert_eq!(
        worker.callback(),
        Some((url.to_owned(), token.to_owned())),
        "the POST went where SetToolCallback said, with its token"
    );
    let rpcs: Vec<Rpc> = worker.events.iter().filter_map(Event::rpc).take(4).collect();
    assert_eq!(
        rpcs,
        [Rpc::Ping, Rpc::GetVersion, Rpc::SetToolCallback, Rpc::CreateAgent],
        "the handshake sent the callback before the agent was created"
    );
    let (_, sequence) = sole_agent(worker);
    assert_eq!(sequence, [Rpc::CreateAgent, Rpc::Send, Rpc::CloseAgent, Rpc::DeleteAgent]);
}

// The call's arguments carry a marker. A first client, with `log_content`
// off, logs the call without them; a second, with it on, logs them.
#[tokio::test]
async fn model_tool_roundtrip() {
    const SECRET: &str = "omniaToolSecret42";
    let captured = Captured::install();
    let args = json!({ "query": SECRET });
    let fake = Spawnable::new(&Config::tool("lookup").args(args.clone()));
    let args = args.to_string();

    let quiet = spawning(&fake, 1).await;
    run_guest(test_programs::MODEL_TOOL_ROUNDTRIP, &[&args], &quiet).await;
    await_gone(&fake).await;
    called_back(&fake.log());
    let events = captured.events();
    assert!(events.iter().any(|event| event.contains("message=tool call ")), "{events:#?}");
    for event in &events {
        assert!(!event.contains(SECRET), "the call's arguments reached a log line: {event}");
    }

    let logged = connect(ConnectOptions {
        log_content: true,
        ..options(1)
    })
    .await;
    run_guest(test_programs::MODEL_TOOL_ROUNDTRIP, &[&args], &logged).await;
    await_gone(&fake).await;
    let events = captured.events();
    let args_line = |event: &&String| event.contains("message=tool call args");
    assert!(
        events.iter().filter(args_line).any(|event| event.contains(SECRET)),
        "the call's arguments were logged: {events:#?}"
    );
}

#[tokio::test]
async fn tool_roundtrip_proto() {
    tool_roundtrip(Codec::Proto).await;
}

#[tokio::test]
async fn model_shell_runs() {
    let fake = Spawnable::new(&Config::messages([
        tool_frame(json!({
            "call_id": "a", "name": "shell", "status": "running",
            "args": { "command": "true", "workingDirectory": "./subdir" },
        })),
        tool_frame(json!({
            "call_id": "b", "subtype": "started",
            "tool_call": { "shellToolCall": {
                "args": { "command": "exit 1", "workingDirectory": "/outside" },
            }},
        })),
        json!({ "type": "assistant", "message": { "text": "hi" } }),
        tool_frame(json!({
            "call_id": "a", "name": "shell", "status": "running",
            "args": { "command": "true", "workingDirectory": "./subdir" },
        })),
        tool_frame(json!({
            "call_id": "mcp", "name": "mcp", "status": "running",
            "args": { "toolName": "shell", "args": { "command": "echo guest" } },
        })),
        tool_frame(json!({
            "call_id": "mcp", "name": "mcp", "status": "completed",
            "result": { "status": "success", "value": { "exitCode": 0 } },
        })),
        tool_frame(json!({
            "call_id": "b", "subtype": "completed",
            "tool_call": { "shellToolCall": {
                "result": { "failure": { "exitCode": 1, "stderr": "err\n" } },
            }},
        })),
        tool_frame(json!({
            "call_id": "a", "name": "shell", "status": "completed",
            "result": { "status": "success", "value": {
                "exitCode": 0, "signal": "", "stdout": "out\n", "stderr": "note\n",
            }},
        })),
    ]));
    let client = connect(ConnectOptions {
        shell_roots: vec![fake.home().to_path_buf()],
        ..options(1)
    })
    .await;
    run_guest(
        test_programs::MODEL_SHELL_RUNS,
        &["true", "0", "subdir", "out\nnote\n", "exit 1", "1", "-", "err\n"],
        &client,
    )
    .await;
    await_gone(&fake).await;
    let (_, sequence) = sole_agent(&fake.log());
    assert_eq!(sequence, [Rpc::CreateAgent, Rpc::Send, Rpc::CloseAgent, Rpc::DeleteAgent]);
}

fn tool_frame(message: Value) -> Value {
    let mut frame = json!({ "type": "tool_call" });
    frame["message"] = message;
    frame
}

#[tokio::test]
async fn model_shell_unobserved() {
    let fake = Spawnable::new(&Config::messages([
        tool_frame(json!({
            "call_id": "a", "name": "shell", "status": "running", "args": { "command": "true" },
        })),
        json!({ "type": "assistant", "message": { "text": "hi" } }),
        tool_frame(json!({
            "call_id": "b", "name": "shell", "status": "running", "args": { "command": "false" },
        })),
        tool_frame(json!({
            "call_id": "b", "name": "shell", "status": "completed",
            "result": { "status": "success", "value": {
                "exitCode": 143, "signal": "SIGTERM", "stdout": "", "stderr": "",
            }},
        })),
        tool_frame(json!({
            "call_id": "c", "name": "shell", "status": "running", "args": { "command": "pwd" },
        })),
    ]));
    let client = connect(ConnectOptions {
        shell_roots: vec![fake.home().to_path_buf()],
        ..options(1)
    })
    .await;
    run_guest(test_programs::MODEL_SHELL_UNOBSERVED, &["true", "false", "pwd"], &client).await;
    await_gone(&fake).await;
    let (_, sequence) = sole_agent(&fake.log());
    assert_eq!(sequence, [Rpc::CreateAgent, Rpc::Send, Rpc::CloseAgent, Rpc::DeleteAgent]);
}

#[tokio::test]
async fn shell_runs_unlent() {
    let fake = Spawnable::new(&Config::echo());
    let client = connect(ConnectOptions {
        shell_roots: vec![fake.home().to_path_buf()],
        ..options(1)
    })
    .await;
    run_guest_lending(test_programs::MODEL_SHELL_RUNS, &[], &client, []).await;
    await_gone(&fake).await;
    assert!(fake.log().events.is_empty(), "{}", fake.log().summary());
}

#[tokio::test]
async fn shell_runs_unrooted() {
    let fake = Spawnable::new(&Config::echo());
    let shell_root = scratch();
    let client = connect(ConnectOptions {
        shell_roots: vec![shell_root.path().to_path_buf()],
        ..options(1)
    })
    .await;
    run_guest(test_programs::MODEL_SHELL_RUNS, &[], &client).await;
    await_gone(&fake).await;
    let log = fake.log();
    assert_eq!(
        log.saw(Rpc::CreateAgent)[0].arg["tools"],
        json!(["glob", "grep", "ls", "mcp", "read"])
    );
}

#[tokio::test]
async fn tool_roundtrip_chunked() {
    tool_roundtrip(Codec::JsonChunked).await;
}

#[tokio::test]
async fn model_tool_failure() {
    let fake = Spawnable::new(&Config::tool("lookup"));
    let client = spawning(&fake, 1).await;
    run_guest(test_programs::MODEL_TOOL_FAILURE, &[], &client).await;
    await_gone(&fake).await;

    // a repairable failure is a successful callback: the model sees it, not the session
    let log = fake.log();
    let callbacks = log.callbacks();
    assert_eq!(callbacks.len(), 1);
    assert_eq!(callbacks[0].arg["status"], 200, "{}", callbacks[0].arg);
}

#[tokio::test]
async fn model_undeclared_tool() {
    let fake = Spawnable::new(&Config::tool("lookup"));
    let client = spawning(&fake, 1).await;
    run_guest(test_programs::MODEL_UNDECLARED_TOOL, &[], &client).await;
    await_gone(&fake).await;

    // an undeclared call is a repairable failure: the model sees it, not the session
    let log = fake.log();
    let callbacks = log.callbacks();
    assert_eq!(callbacks.len(), 1);
    assert_eq!(callbacks[0].arg["status"], 200, "{}", callbacks[0].arg);
    let (_, sequence) = sole_agent(&log);
    assert_eq!(sequence.first(), Some(&Rpc::CreateAgent));
    assert_eq!(sequence.last(), Some(&Rpc::DeleteAgent));
    assert!(sequence.contains(&Rpc::CloseAgent), "{sequence:?}");
}

#[tokio::test]
async fn model_fanout() {
    const WIDTH: usize = 4;
    let fake = Spawnable::new(&Config::echo());
    let client = spawning(&fake, WIDTH).await;
    run_guest(test_programs::MODEL_FANOUT, &[&WIDTH.to_string()], &client).await;
    await_gone(&fake).await;

    let log = fake.log();
    let workers = log.workers();
    assert_eq!(workers.len(), WIDTH, "one process per completion: {}", log.summary());
    for process in &workers {
        assert_eq!(process.count(Rpc::CreateAgent), 1, "process {}", process.number);
        assert!(process.peak_live() <= 1, "no process held two agents: {}", process.summary());
        assert!(process.ended_with(Rpc::Shutdown), "process {} was closed", process.number);
    }
    assert_eq!(log.count(Rpc::CreateAgent), WIDTH);
}

#[tokio::test]
async fn model_tool_fanout() {
    const WIDTH: usize = 4;
    let fake = Spawnable::new(&Config::tool("lookup"));
    let client = spawning(&fake, WIDTH).await;
    run_guest(test_programs::MODEL_TOOL_FANOUT, &[&WIDTH.to_string()], &client).await;
    await_gone(&fake).await;

    // every process chose the same id; callbacks route by each process's own token
    let log = fake.log();
    let workers = log.workers();
    assert_eq!(workers.len(), WIDTH);
    let mut tokens = Vec::new();
    for process in &workers {
        assert_eq!(process.agents(), ["agent-1"], "process {}", process.number);
        let callbacks = process.callbacks();
        assert_eq!(callbacks.len(), 1, "process {}: {}", process.number, process.summary());
        assert_eq!(callbacks[0].arg["status"], 200, "{}", callbacks[0].arg);
        tokens.push(callbacks[0].text("token").to_owned());
    }
    tokens.sort();
    tokens.dedup();
    assert_eq!(tokens.len(), WIDTH, "each process called back under its own token");
}

#[tokio::test]
async fn model_fanout_abandon() {
    const WIDTH: usize = 4;
    let fake = Spawnable::new(&Config::echo().fault(Fault::Park(Point::Stream)));
    let client = spawning(&fake, WIDTH).await;

    let guest = tokio::spawn({
        let client = client.clone();
        async move {
            run_guest(test_programs::MODEL_FANOUT_ABANDON, &[&WIDTH.to_string()], &client).await;
        }
    });

    // every completion is mid-run at once; the first released wins
    fake.await_parked(Point::Stream, WIDTH).await;
    assert_eq!(fake.log().peak_live(), WIDTH);
    assert!(fake.release_one(Point::Stream));
    guest.await.expect("the guest task joins");
    await_gone(&fake).await;

    let log = fake.log();
    let workers = log.workers();
    assert_eq!(workers.len(), WIDTH, "{}", log.summary());
    let mut cancelled = 0;
    for process in &workers {
        let (agent, sequence) = sole_agent(process);
        let teardown = &sequence[sequence.len() - 2..];
        assert_eq!(teardown, [Rpc::CloseAgent, Rpc::DeleteAgent], "{agent}: {sequence:?}");
        assert_eq!(sequence.iter().filter(|rpc| **rpc == Rpc::CloseAgent).count(), 1);
        assert_eq!(sequence.iter().filter(|rpc| **rpc == Rpc::DeleteAgent).count(), 1);
        match sequence.as_slice() {
            [Rpc::CreateAgent, Rpc::Send, Rpc::CancelRun, ..] => cancelled += 1,
            [Rpc::CreateAgent, Rpc::Send, Rpc::CloseAgent, ..] => {}
            other => panic!("process {}: unexpected sequence {other:?}", process.number),
        }
        assert!(process.ended_with(Rpc::Shutdown), "process {}", process.number);
    }
    assert_eq!(cancelled, WIDTH - 1, "every loser's run was cancelled: {}", log.summary());
}

#[tokio::test]
async fn model_expect_error() {
    let fake = Spawnable::new(&Config::echo().fault(Fault::Hang(Point::Send)));
    let client = connect(ConnectOptions {
        inactivity_secs: 1,
        ..options(1)
    })
    .await;
    run_guest(test_programs::MODEL_EXPECT_ERROR, &["inactivity limit 1s"], &client).await;
    await_gone(&fake).await;

    // no run id arrived, so nothing is cancelled
    let log = fake.log();
    let (_, sequence) = sole_agent(&log);
    assert_eq!(sequence, [Rpc::CreateAgent, Rpc::Send, Rpc::CloseAgent, Rpc::DeleteAgent]);
}
