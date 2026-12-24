#![doc = include_str!("../README.md")]

mod callback;
mod failure;
mod model;
mod pool;
mod protocol;
mod relay;
mod worker;

use std::env;
use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use anyhow::{Result, ensure};
pub use failure::Failure;
use http_body_util::BodyExt as _;
use hyper::body::Incoming;
use omnia::{Connect, FromEnv};
pub use omnia_sandbox::Exit;
use omnia_sandbox::{Options, Sandbox, Session};
pub use protocol::{RpcError, RunStatus};
use tokio::time::Instant;
use tracing::instrument;

use crate::model::Deadlines;
use crate::pool::Pool;

/// Cursor model backend.
#[derive(Clone)]
pub struct Client {
    deadlines: Deadlines,
    model: String,
    api_key: Option<String>,
    sandbox: Arc<Sandbox>,
    pool: Arc<Pool>,
    max_tool_calls: u32,
    log_content: bool,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("deadlines", &self.deadlines)
            .field("model", &self.model)
            .field("max_tool_calls", &self.max_tool_calls)
            .field("log_content", &self.log_content)
            .field("sandbox", self.sandbox.options())
            .field("pool", &self.pool)
            .finish_non_exhaustive()
    }
}

impl Connect for Client {
    type ConnectOptions = ConnectOptions;

    #[instrument]
    async fn connect_with(options: Self::ConnectOptions) -> Result<Self> {
        let api_key = env::var("CURSOR_API_KEY").ok();
        ensure!(options.timeout_secs > 0, "timeout_secs must be greater than 0");
        ensure!(options.inactivity_secs > 0, "inactivity_secs must be greater than 0");
        ensure!(options.max_agents > 0, "max_agents must be greater than 0");
        ensure!(options.max_tool_calls > 0, "max_tool_calls must be greater than 0");

        let sandbox = Sandbox::connect(Options {
            shell_roots: options.shell_roots,
            workspace_denied_dirs: options.workspace_denied_dirs,
            inherit: worker::INHERIT,
            refused: worker::REFUSED,
        })
        .await?;
        let pool =
            Pool::connect(options.max_agents, &options.backend_url, options.log_content).await?;

        Ok(Self {
            deadlines: Deadlines {
                inactivity: Duration::from_secs(options.inactivity_secs),
                cap: Duration::from_secs(options.timeout_secs),
            },
            model: options.model,
            api_key,
            sandbox: Arc::new(sandbox),
            pool: Arc::new(pool),
            max_tool_calls: options.max_tool_calls,
            log_content: options.log_content,
        })
    }
}

/// Connection options for the cursor backend.
#[derive(Debug, Clone, FromEnv)]
#[env(crate = omnia)]
pub struct ConnectOptions {
    /// Model id for a request that opens the model `default`; `auto` is
    /// Cursor's server-side choice.
    #[env(from = "CURSOR_MODEL", default = "auto")]
    pub model: String,
    /// The Cursor backend the client's relay forwards the bridge's API
    /// calls to, an `http` or `https` URL; the bridge itself is pointed
    /// at the relay. Set in code alone, Cursor's own backend from the
    /// environment: nothing in it points the client elsewhere.
    #[env(default = "https://api2.cursor.sh")]
    pub backend_url: String,
    /// Absolute cap in seconds on one agent run; a correction's send gets
    /// a fresh cap.
    #[env(from = "CURSOR_TIMEOUT_SECS", default = "600")]
    pub timeout_secs: u64,
    /// Seconds without stream events before a run waiting on the bridge
    /// (its opening frame, a tool call) is cancelled; a model composing
    /// its answer, or a shell command the bridge bounds itself, is
    /// bounded by `timeout_secs` alone.
    #[env(from = "CURSOR_INACTIVITY_SECS", default = "120")]
    pub inactivity_secs: u64,
    /// Maximum agents live at once.
    #[env(from = "CURSOR_MAX_AGENTS", default = "8")]
    pub max_agents: usize,
    /// Guest tool calls one completion may make before it is ended as
    /// `exhausted`; the host's default is 32.
    #[env(from = "CURSOR_MAX_TOOL_CALLS", default = "128")]
    pub max_tool_calls: u32,
    /// Trees a lent workspace at or beneath which runs with a shell,
    /// `:`-separated and relative to the invocation directory; a
    /// workspace lent elsewhere is read-only. What a worker reaches
    /// beyond its workspace — hosts, `~/` roots, variables — is the
    /// `worker` grant of the completion's lend, held to the sandbox's
    /// own rules and to nothing of the deployment's.
    #[env(from = "CURSOR_SHELL_ROOTS", default = "", with = omnia::env::paths)]
    pub shell_roots: Vec<PathBuf>,
    /// Extra directories a worker may neither read nor write on macOS.
    ///
    /// Each entry is a single directory name at the workspace root, not `.` or `..`.
    /// The list defaults to empty. Seatbelt always denies `.git`.
    #[env(from = "CURSOR_WORKSPACE_DENIED_DIRS", default = "", with = omnia::env::paths)]
    pub workspace_denied_dirs: Vec<PathBuf>,
    /// Whether the logs show what a model reads, writes and runs, which is off by default.
    ///
    /// That content can hold the files a guest lends and the credentials a
    /// model reads. Off, a tool call's lines keep the tool's name and the
    /// size of its result. On, the backend also logs:
    ///
    /// - Each tool call's subject at DEBUG, and its whole arguments at TRACE.
    /// - The head of each bridge frame, and a guest check's correction, at TRACE.
    /// - Each line the bridge writes, at DEBUG.
    #[env(from = "CURSOR_LOG_CONTENT", default = "false")]
    pub log_content: bool,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

// A fresh 256-bit secret, hex-encoded.
fn gen_token() -> Result<String> {
    let mut bytes = [0_u8; 32];
    getrandom::fill(&mut bytes).map_err(|error| anyhow::anyhow!("gathering entropy: {error}"))?;
    let mut hex = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        // writing to a `String` cannot fail
        let _ = write!(hex, "{byte:02x}");
    }
    Ok(hex)
}

const DRAIN_BYTES: usize = 2 * 1024 * 1024;
const DRAIN_TIMEOUT: Duration = Duration::from_secs(1);

// Read and discard a refused request's body, up to `DRAIN_BYTES` and for at
// most `DRAIN_TIMEOUT`; an oversize, slow or failing body is abandoned where
// it stands.
async fn drain(mut body: Incoming) {
    let discard = async {
        let mut seen = 0;
        while let Some(Ok(frame)) = body.frame().await {
            if let Ok(data) = frame.into_data() {
                seen += data.len();
                if seen > DRAIN_BYTES {
                    break;
                }
            }
        }
    };
    let _ = tokio::time::timeout(DRAIN_TIMEOUT, discard).await;
}

fn elapsed_ms(since: Instant) -> u64 {
    u64::try_from(since.elapsed().as_millis()).unwrap_or(u64::MAX)
}
