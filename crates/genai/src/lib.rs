#![doc = include_str!("../README.md")]

mod conversation;
mod model;
mod observe;
mod request;
mod shell;
mod tools;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use genai::ServiceTarget;
use genai::resolver::{Endpoint, ServiceTargetResolver};
use omnia::{Connect, FromEnv};
use omnia_sandbox::{Options, Sandbox};
use tokio::time::Instant;
use tracing::instrument;

use crate::conversation::Budgets;

/// Multi-provider generative-AI model backend.
#[derive(Clone)]
pub struct Client {
    model: String,
    inner: genai::Client,
    sandbox: Option<Arc<Sandbox>>,
    budgets: Budgets,
    max_tool_calls: u32,
    max_tokens: u32,
    shell_timeout: Duration,
    log_content: bool,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("model", &self.model)
            .field("sandbox", &self.sandbox)
            .field("budgets", &self.budgets)
            .field("max_tool_calls", &self.max_tool_calls)
            .field("max_tokens", &self.max_tokens)
            .field("shell_timeout", &self.shell_timeout)
            .field("log_content", &self.log_content)
            .finish_non_exhaustive()
    }
}

impl Connect for Client {
    type ConnectOptions = ConnectOptions;

    #[instrument]
    async fn connect_with(options: Self::ConnectOptions) -> Result<Self> {
        ensure!(options.max_rounds > 0, "max_rounds must be greater than 0");
        ensure!(options.max_tool_calls > 0, "max_tool_calls must be greater than 0");
        ensure!(options.max_candidates > 0, "max_candidates must be greater than 0");
        ensure!(options.max_repeats > 0, "max_repeats must be greater than 0");
        ensure!(options.max_tokens > 0, "max_tokens must be greater than 0");
        ensure!(options.timeout_secs > 0, "timeout_secs must be greater than 0");
        ensure!(options.shell_timeout_secs > 0, "shell_timeout_secs must be greater than 0");
        let inner = options.build_client()?;

        let sandbox = if options.shell_roots.is_empty() {
            None
        } else {
            let sandbox = Sandbox::connect(Options {
                shell_roots: options.shell_roots,
                workspace_denied_dirs: options.workspace_denied_dirs,
                inherit: shell::INHERIT,
                refused: shell::REFUSED,
            })
            .await?;
            Some(Arc::new(sandbox))
        };

        Ok(Self {
            model: options.model,
            inner,
            sandbox,
            budgets: Budgets {
                max_rounds: options.max_rounds,
                max_candidates: options.max_candidates,
                max_repeats: options.max_repeats,
                timeout: Duration::from_secs(options.timeout_secs),
            },
            max_tool_calls: options.max_tool_calls,
            max_tokens: options.max_tokens,
            shell_timeout: Duration::from_secs(options.shell_timeout_secs),
            log_content: options.log_content,
        })
    }
}

/// Connection options for the genai backend.
///
/// Provider API keys are read from the ambient environment per request,
/// routed by the model ID's prefix.
#[derive(Debug, Clone, PartialEq, Eq, FromEnv)]
#[env(crate = omnia)]
pub struct ConnectOptions {
    /// Model ID for a request that opens the model `default`.
    #[env(from = "GENAI_MODEL", default = "gpt-5.5")]
    pub model: String,
    /// Base URL override for a self-hosted gateway or proxy.
    ///
    /// Requests keep the wire format and API key of the provider selected
    /// by the model ID.
    #[env(from = "GENAI_ENDPOINT")]
    pub endpoint: Option<String>,
    /// Colon-separated directories under which a lent workspace gets a
    /// sandboxed `shell` tool.
    ///
    /// Workspaces outside these roots are read-only. When empty, no
    /// sandbox is initialized and worker grants are refused.
    #[env(from = "GENAI_SHELL_ROOTS", default = "", with = omnia::env::paths)]
    pub shell_roots: Vec<PathBuf>,
    /// Extra directories shell commands may neither read nor write on macOS.
    ///
    /// Each entry is a single directory name at the workspace root, not `.` or `..`.
    /// The list defaults to empty and does not enable the shell.
    #[env(from = "GENAI_WORKSPACE_DENIED_DIRS", default = "", with = omnia::env::paths)]
    pub workspace_denied_dirs: Vec<PathBuf>,
    /// Maximum provider round-trips per completion before it is
    /// `exhausted`.
    #[env(from = "GENAI_MAX_ROUNDS", default = "128")]
    pub max_rounds: u32,
    /// Maximum guest tool calls per completion before it is `exhausted`.
    #[env(from = "GENAI_MAX_TOOL_CALLS", default = "128")]
    pub max_tool_calls: u32,
    /// Maximum candidate answers offered to the guest's `check`.
    ///
    /// Rejecting the final candidate ends the completion as `exhausted`,
    /// carrying the guest's correction.
    #[env(from = "GENAI_MAX_CANDIDATES", default = "2")]
    pub max_candidates: u32,
    /// Maximum identical tool-call failures before the completion is
    /// `exhausted`.
    #[env(from = "GENAI_MAX_REPEATS", default = "5")]
    pub max_repeats: u32,
    /// Default per-round `max_tokens` when the request leaves it unset.
    #[env(from = "GENAI_MAX_TOKENS", default = "32768")]
    pub max_tokens: u32,
    /// Timeout in seconds for producing each candidate reply, including
    /// tool rounds.
    #[env(from = "GENAI_TIMEOUT_SECS", default = "600")]
    pub timeout_secs: u64,
    /// Timeout in seconds for a single `shell` command.
    #[env(from = "GENAI_SHELL_TIMEOUT_SECS", default = "600")]
    pub shell_timeout_secs: u64,
    /// Whether the logs show what a model reads, writes and runs, which is off by default.
    ///
    /// That content can hold the files a guest lends and the credentials a
    /// model reads. Off, a tool call's line keeps its tool's name, timings
    /// and sizes. Every line the genai library and its HTTP client log during
    /// a call is discarded too, warnings and errors included, since the
    /// library prints each reply whole at TRACE. On, those lines are kept,
    /// and the backend also logs:
    ///
    /// - Each tool call's subject at DEBUG, and its whole arguments at TRACE.
    /// - The nudge for a reply off the shape asked for, and a guest check's
    ///   correction, at TRACE.
    #[env(from = "GENAI_LOG_CONTENT", default = "false")]
    pub log_content: bool,
}

// Stay under uvicorn's 5s keep-alive timeout to avoid racing server-side close.
const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(2);

impl ConnectOptions {
    fn build_client(&self) -> Result<genai::Client> {
        let builder = genai::Client::builder().with_reqwest(
            genai::WebConfig::default()
                .apply_to_builder(reqwest::Client::builder())
                .pool_idle_timeout(POOL_IDLE_TIMEOUT)
                .build()
                .context("failed to create the web client")?,
        );
        let Some(endpoint) = &self.endpoint else {
            return builder.build().context("failed to create genai client");
        };
        ensure!(
            endpoint.starts_with("http://") || endpoint.starts_with("https://"),
            "endpoint must be an http(s) URL, got `{endpoint}`"
        );
        // Ensure a trailing slash so URL joining preserves the final path segment.
        let base: Arc<str> = if endpoint.ends_with('/') {
            endpoint.as_str().into()
        } else {
            format!("{endpoint}/").into()
        };
        let resolver = ServiceTargetResolver::from_resolver_fn(
            move |mut target: ServiceTarget| -> genai::resolver::Result<ServiceTarget> {
                target.endpoint = Endpoint::from_owned(Arc::clone(&base));
                Ok(target)
            },
        );
        builder
            .with_service_target_resolver(resolver)
            .build()
            .context("failed to create genai client with custom endpoint")
    }
}

fn elapsed_ms(since: Instant) -> u64 {
    u64::try_from(since.elapsed().as_millis()).unwrap_or(u64::MAX)
}
