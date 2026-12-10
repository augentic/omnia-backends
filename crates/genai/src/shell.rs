//! Sandboxed `shell` tool execution and output formatting.

use std::fmt::Write as _;
use std::os::unix::process::ExitStatusExt as _;
use std::path::PathBuf;
use std::process::{ExitStatus, Output};
use std::time::Duration;

use anyhow::{Context as _, Result};
use omnia_sandbox::{Session, TimedOut};
use omnia_wasi_model::CommandRun;

// Host environment variables inherited by the shell beyond `PATH`.
pub const INHERIT: &[&str] = &["USER", "LOGNAME", "SSL_CERT_FILE", "SSL_CERT_DIR"];

// Provider API keys blocked from worker grants.
pub const REFUSED: &[&str] = &[
    "OPENAI_API_KEY",
    "ANTHROPIC_API_KEY",
    "GEMINI_API_KEY",
    "GROQ_API_KEY",
    "XAI_API_KEY",
    "DEEPSEEK_API_KEY",
    "COHERE_API_KEY",
    "MISTRAL_API_KEY",
    "OLLAMA_API_KEY",
];

pub struct Shell {
    session: Session,
    timeout: Duration,
}

impl Shell {
    pub const fn new(session: Session, timeout: Duration) -> Self {
        Self { session, timeout }
    }

    pub fn cwd(&self) -> Result<PathBuf> {
        self.session.cwd()
    }

    pub async fn run(&self, command: &str) -> Result<Run> {
        let mut process =
            self.session.command("sh").context("resolving `sh` for the shell tool")?;
        process.args(["-c", command]).env("WORKSPACE", self.cwd()?);
        let mut observed = CommandRun {
            command: command.to_owned(),
            directory: Some(String::new()),
            exit_status: None,
            output: String::new(),
        };
        // Keep up to three extra bytes for a UTF-8 character crossing the guest cap.
        let tail_bytes = CommandRun::MAX_OUTPUT + 3;
        match process.output_with_tail(self.timeout, tail_bytes).await {
            Ok((output, tail)) => {
                observed.exit_status = output.status.code();
                observed.output.push_str(&String::from_utf8_lossy(&tail.stdout));
                observed.output.push_str(&String::from_utf8_lossy(&tail.stderr));
                Ok(Run {
                    result: render(&output),
                    exit: exit_of(output.status),
                    observed,
                })
            }
            Err(error) => match error.downcast::<TimedOut>() {
                Ok(timed_out) => Ok(Run {
                    result: format!(
                        "the command did not exit within {}s and was killed with everything it \
                         started",
                        timed_out.bound.as_secs()
                    ),
                    exit: "timed out".to_owned(),
                    observed,
                }),
                Err(error) => Err(error.context(format!(
                    "running `{}` in the shell",
                    command.lines().next().unwrap_or_default()
                ))),
            },
        }
    }
}

// What the model reads of a command, the exit the log line carries, and
// the run the worker observed.
pub struct Run {
    pub result: String,
    pub exit: String,
    pub observed: CommandRun,
}

fn render(output: &Output) -> String {
    let mut text = String::from_utf8_lossy(&output.stdout).into_owned();
    if !output.stderr.is_empty() {
        end_line(&mut text);
        text.push_str("--- stderr ---\n");
        text.push_str(&String::from_utf8_lossy(&output.stderr));
    }
    if !output.status.success() {
        end_line(&mut text);
        text.push_str("--- exit ---\n");
        match (output.status.code(), output.status.signal()) {
            (Some(code), _) => {
                let _ = write!(text, "exit {code}");
            }
            (None, Some(signal)) => {
                let _ = write!(text, "killed by signal {signal}");
            }
            (None, None) => text.push_str("exit unknown"),
        }
    } else if text.is_empty() {
        text.push_str("exit 0");
    }
    text
}

fn end_line(text: &mut String) {
    if !text.is_empty() && !text.ends_with('\n') {
        text.push('\n');
    }
}

fn exit_of(status: ExitStatus) -> String {
    match (status.code(), status.signal()) {
        (Some(code), _) => code.to_string(),
        (None, Some(signal)) => format!("signal {signal}"),
        (None, None) => "unknown".to_owned(),
    }
}
