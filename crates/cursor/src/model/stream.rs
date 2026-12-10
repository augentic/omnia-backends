//! What a run's stream says, read frame by frame.
//!
//! [`EventLog`] follows a run's `sdk_message` events to rebuild the tool
//! transcript, capture the run id and last status text, and name the
//! [`Phase`] the run is in — what a silent stream is waiting on. Payload
//! shapes mirror the public SDK in both its spellings (the nested
//! `tool_call.<name>ToolCall` of the CLI stream and the flat `name` + `args`
//! of `cursor-sdk-bridge`) — every field access is nullable and a malformed
//! event is skipped, never fatal.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;
use std::{fmt, mem};

use omnia_wasi_model::{CommandRun, ToolTurn, Transcript};
use serde_json::Value;

use crate::protocol::{RunStreamMessage, SdkMessage, lenient_i64};

// Reconstructs the tool transcript and run metadata from the SDK stream,
// and reports each tool call as the agent starts and completes it.
#[derive(Default)]
pub struct EventLog {
    // the agent's working directory, which its tools spell paths under
    cwd: Option<String>,
    run_id: Option<String>,
    status_message: Option<String>,
    frames: u64,
    started: usize,
    pending_tools: HashMap<String, PendingCall>,
    // the started call most recently left pending, for `Phase::Tool`
    last_pending: Option<String>,
    // reasoning time closing frames have reported since the last `thought`
    thinking: Duration,
    turns: Vec<ToolTurn>,
    runs: Option<Runs>,
    log_content: bool,
}

impl EventLog {
    pub fn new(cwd: String, log_content: bool, observe: bool) -> Self {
        Self {
            cwd: Some(cwd),
            runs: observe.then(Runs::default),
            log_content,
            ..Self::default()
        }
    }

    pub fn observe_message(&mut self, message: &RunStreamMessage) {
        self.frames += 1;
        if let Some(event) = &message.sdk_message {
            self.observe(event);
        }
        if self.run_id.is_none()
            && let Some(result) = &message.result
            && !result.run_id.is_empty()
        {
            self.run_id = Some(result.run_id.clone());
        }
    }

    fn observe(&mut self, event: &SdkMessage) {
        let payload = &event.message;
        if self.run_id.is_none() {
            self.run_id = first_match(payload, &["run_id", "runId"]).map(ToOwned::to_owned);
        }

        match event.kind.as_str() {
            "tool_call" => self.tool_call(payload),
            "system" | "status" => {
                if let Some(message) = payload.get("message").and_then(Value::as_str) {
                    self.status_message = Some(message.to_owned());
                }
            }
            // a reasoning block ends with its duration; the text deltas before it stay frames
            "thinking" => {
                self.resumed();
                match thinking_duration(payload) {
                    Some(duration_ms) => {
                        self.thinking =
                            self.thinking.saturating_add(Duration::from_millis(duration_ms));
                        tracing::debug!(duration_ms, "thinking");
                    }
                    None => self.frame(event),
                }
            }
            "assistant" => {
                self.resumed();
                self.frame(event);
            }
            _ => self.frame(event),
        }
    }

    // Any other frame, at TRACE, with the head of its payload only where
    // content is logged; the payload is rendered only when something would
    // read it.
    fn frame(&self, event: &SdkMessage) {
        if !self.log_content {
            tracing::trace!(kind = %event.kind, "frame");
            return;
        }
        if !tracing::enabled!(tracing::Level::TRACE) {
            return;
        }
        let raw = event.message.to_string();
        let head: String = raw.chars().take(600).collect();
        tracing::trace!(kind = %event.kind, payload = %head, "frame");
    }

    // The model speaks only once every tool call it issued has answered, so
    // a call still pending when it does was answered off the stream: the
    // bridge drops a terminal frame now and then, most often for one of
    // several calls started together. A shell run can still take a late result.
    fn resumed(&mut self) {
        if self.pending_tools.is_empty() {
            return;
        }
        let unterminated: Vec<String> =
            self.pending_tools.drain().map(|(_, pending)| pending.tool).collect();
        self.last_pending = None;
        tracing::debug!(
            tools = ?unterminated,
            "the model resumed with tool calls still pending; closing them without a result"
        );
    }

    pub fn run_id(&self) -> Option<&str> {
        self.run_id.as_deref()
    }

    // The last `status`/`system` payload's message — the failure detail when
    // a run ends in an error status.
    pub fn status_message(&self) -> Option<&str> {
        self.status_message.as_deref()
    }

    // How many stream messages the run has produced, keepalives aside.
    pub const fn frames(&self) -> u64 {
        self.frames
    }

    // How many tool calls the agent has started, completed or not.
    pub const fn tool_calls(&self) -> usize {
        self.started
    }

    // The reasoning time reported since the last take, for the completion to book.
    pub fn thought(&mut self) -> Duration {
        mem::take(&mut self.thinking)
    }

    pub fn phase(&self) -> Phase {
        if self.frames == 0 {
            return Phase::Opening;
        }
        let pending = self
            .last_pending
            .as_deref()
            .and_then(|call_id| self.pending_tools.get(call_id))
            .or_else(|| self.pending_tools.values().next());
        pending.map_or(Phase::Model, PendingCall::phase)
    }

    // The CLI stream spells the phase `subtype` (started/completed); the
    // SDK message type spells it `status` (running/completed/error).
    fn tool_call(&mut self, payload: &Value) {
        let phase = first_match(payload, &["subtype", "status"]);
        let call_id = first_match(payload, &["call_id", "callId", "tool_call_id", "toolCallId"]);
        let nested = payload.get("tool_call").or_else(|| payload.get("toolCall"));
        let call = || nested.and_then(PendingCall::nested).or_else(|| PendingCall::flat(payload));

        match phase {
            Some("started" | "running") => {
                if let (Some(call_id), Some(pending)) = (call_id, call()) {
                    self.started += 1;
                    tracing::debug!(tool = %pending.tool, subject = self.subject(&pending), "tool call");

                    // the arguments whole, under a target of their own so a filter can
                    // open them without the stream's frames
                    if self.log_content {
                        tracing::trace!(
                            target: "omnia_cursor::tools",
                            tool = %pending.tool,
                            args = %pending.args,
                            "tool call args"
                        );
                    }

                    if let Some(runs) = &mut self.runs {
                        runs.start(call_id, &pending, self.cwd.as_deref().unwrap_or_default());
                    }
                    self.pending_tools.insert(call_id.to_owned(), pending);
                    self.last_pending = Some(call_id.to_owned());
                }
            }
            Some("completed" | "error") => {
                let Some(call_id) = call_id else {
                    return;
                };

                // a terminal frame ends the call with or without a result, or the phase stays on the tool
                let known = self.pending_tools.remove(call_id);
                let Some(result) = nested
                    .and_then(|tool_call| tool_call.as_object())
                    .and_then(|map| map.values().find_map(|value| value.get("result").cloned()))
                    .or_else(|| payload.get("result").cloned())
                else {
                    return;
                };
                let pending = known.or_else(call).unwrap_or_else(|| PendingCall {
                    tool: "unknown".to_owned(),
                    args: Value::Null,
                    shell: false,
                });

                if let Some(runs) = &mut self.runs {
                    runs.finish(call_id, &result);
                }

                tracing::debug!(
                    tool = %pending.tool,
                    subject = self.subject(&pending),
                    result_bytes = result.to_string().len(),
                    "tool call completed"
                );
                let PendingCall { tool, args, .. } = pending;
                self.turns.push(ToolTurn { tool, args, result });
            }
            _ => {}
        }
    }

    fn subject(&self, pending: &PendingCall) -> Option<String> {
        self.log_content.then(|| pending.subject(self.cwd.as_deref())).flatten()
    }

    pub fn finish(self) -> Record {
        Record {
            transcript: (!self.turns.is_empty()).then_some(Transcript { turns: self.turns }),
            runs: self.runs.map_or_else(Vec::new, |runs| runs.ordered),
        }
    }
}

// What a run's stream recorded: its tool transcript, and the shell runs
// observed where the request asked for them.
pub struct Record {
    pub transcript: Option<Transcript>,
    pub runs: Vec<CommandRun>,
}

// A result can reach the stream after the model resumes. Keep the call IDs
// for the whole stream, independently of which tools are still pending.
#[derive(Default)]
struct Runs {
    ordered: Vec<CommandRun>,
    by_id: HashMap<String, Option<usize>>,
}

impl Runs {
    fn start(&mut self, call_id: &str, pending: &PendingCall, cwd: &str) {
        if pending.shell
            && let Entry::Vacant(slot) = self.by_id.entry(call_id.to_owned())
            && let Some(run) = pending.run(cwd)
        {
            slot.insert(Some(self.ordered.len()));
            self.ordered.push(run);
        }
    }

    fn finish(&mut self, call_id: &str, result: &Value) {
        let Some(index) = self.by_id.get_mut(call_id) else {
            return;
        };
        if let Some(run) = index.and_then(|index| self.ordered.get_mut(index))
            && finish_run(run, result)
        {
            *index = None;
        }
    }
}

// What a run's stream is waiting on, read off the frames so far: the
// stream has yet to carry a frame, a started tool call has yet to complete,
// the bridge's own shell is running a command, or the model has every
// result and is composing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Phase {
    Opening,
    Tool(String),
    Shell,
    Model,
}

impl Phase {
    // Whether the inactivity window bounds this phase: the bridge and the
    // tools it runs answer within it, while the model — whose text the
    // stream never carries — and a shell command — which the bridge bounds
    // by the call's own timeout — are bounded by the cap alone.
    pub const fn bounded(&self) -> bool {
        match self {
            Self::Opening | Self::Tool(_) => true,
            Self::Shell | Self::Model => false,
        }
    }
}

impl fmt::Display for Phase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Opening => f.write_str("the opening frame"),
            Self::Tool(tool) => write!(f, "tool `{tool}`"),
            Self::Shell => f.write_str("the shell"),
            Self::Model => f.write_str("the model"),
        }
    }
}

// A started tool call awaiting its completion event.
struct PendingCall {
    tool: String,
    args: Value,
    // the bridge's own shell, not a guest tool of that name
    shell: bool,
}

impl PendingCall {
    // The bridge's shell, by the name it carries in the built-in position
    // of its frame. A guest tool rides under `mcp`, so one named `shell`
    // never reaches here.
    const SHELL: &str = "shell";

    // The CLI stream's shape: `tool_call: { <name>ToolCall: { args, result } }`.
    fn nested(tool_call: &Value) -> Option<Self> {
        tool_call.as_object()?.iter().find_map(|(key, value)| {
            let tool = key.strip_suffix("ToolCall")?;
            let args = value.get("args").cloned().unwrap_or_else(|| value.clone());
            Some(Self {
                tool: tool.to_owned(),
                args,
                shell: tool == Self::SHELL,
            })
        })
    }

    // `cursor-sdk-bridge`'s shape: `name` and `args` at the top of the
    // payload; a custom tool is `name: "mcp"` with its own name and
    // arguments under `args.toolName` and `args.args`.
    fn flat(payload: &Value) -> Option<Self> {
        let name = payload.get("name").and_then(Value::as_str)?;
        let args = payload.get("args").cloned().unwrap_or(Value::Null);
        let custom = args.get("toolName").and_then(Value::as_str).map(|tool| Self {
            tool: tool.to_owned(),
            args: args.get("args").cloned().unwrap_or(Value::Null),
            shell: false,
        });
        Some(custom.unwrap_or_else(|| Self {
            tool: name.to_owned(),
            args,
            shell: name == Self::SHELL,
        }))
    }

    fn run(&self, cwd: &str) -> Option<CommandRun> {
        let command = self.args.get("command")?.as_str()?.to_owned();
        let directory =
            first_match(&self.args, &["workingDirectory", "working_directory"]).unwrap_or_default();
        Some(CommandRun {
            command,
            directory: subpath(Path::new(cwd), Path::new(directory)),
            exit_status: None,
            output: String::new(),
        })
    }

    fn phase(&self) -> Phase {
        if self.shell { Phase::Shell } else { Phase::Tool(self.tool.clone()) }
    }

    // The one argument worth a log line: a path, a pattern, or the first
    // line of a command, cut to a readable width. Every `<cwd>/` in it is
    // spelled `./`, in a command as in a path, so the width goes on the
    // part that tells one file from another and a command keeps its words.
    fn subject(&self, cwd: Option<&str>) -> Option<String> {
        const KEYS: &[&str] = &["path", "globPattern", "pattern", "command", "query", "url"];
        const WIDTH: usize = 80;
        let text = first_match(&self.args, KEYS)?;
        let line = text.lines().next().unwrap_or_default();
        let line = cwd
            .map(|cwd| cwd.trim_end_matches('/'))
            .filter(|root| !root.is_empty())
            .map_or_else(|| line.to_owned(), |root| line.replace(&format!("{root}/"), "./"));
        Some(match line.char_indices().nth(WIDTH) {
            Some((cut, _)) => format!("{}…", &line[..cut]),
            None => line,
        })
    }
}

fn subpath(workspace: &Path, directory: &Path) -> Option<String> {
    let path =
        if directory.is_absolute() { directory.strip_prefix(workspace).ok()? } else { directory };
    let mut subpath = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(name) => subpath.push(name),
            Component::CurDir => {}
            _ => return None,
        }
    }
    subpath.into_os_string().into_string().ok()
}

fn finish_run(run: &mut CommandRun, result: &Value) -> bool {
    let output = match result.get("status").and_then(Value::as_str) {
        Some("success") => result.get("value"),
        // The CLI spells the same result as a protobuf oneof.
        None => result.get("success").or_else(|| result.get("failure")),
        _ => None,
    };
    let Some(output) = output else {
        return false;
    };
    if output.get("signal").and_then(Value::as_str).is_none_or(str::is_empty) {
        run.exit_status = output
            .get("exitCode")
            .or_else(|| output.get("exit_code"))
            .and_then(lenient_i64)
            .and_then(|code| i32::try_from(code).ok());
    }
    for key in ["stdout", "stderr"] {
        if let Some(text) = output.get(key).and_then(Value::as_str) {
            run.output.push_str(text);
        }
    }
    true
}

// The `thinking_duration_ms` a reasoning block's closing frame carries, in
// either spelling and as a number or a string; a text delta carries none.
fn thinking_duration(payload: &Value) -> Option<u64> {
    ["thinking_duration_ms", "thinkingDurationMs"]
        .iter()
        .find_map(|key| payload.get(key).and_then(lenient_i64))
        .and_then(|duration| u64::try_from(duration).ok())
}

// Find the first string under any of `keys`, tolerating both `snake_case`
// and `camelCase` spellings across `cursor-sdk-bridge` versions.
fn first_match<'a>(payload: &'a Value, keys: &[&str]) -> Option<&'a str> {
    keys.iter().find_map(|key| payload.get(key).and_then(Value::as_str))
}
