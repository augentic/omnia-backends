#![doc = include_str!("../README.md")]

mod command;
mod mirror;
mod vcs;

use std::collections::BTreeMap;
use std::fmt;
use std::path::{self, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use anyhow::{Context as _, Result, ensure};
use omnia::{Connect, FromEnv};
use omnia_sandbox::Sandbox;
use omnia_wasi_vcs::{Error, Place};
use tokio::time::Instant;
use tracing::instrument;

use crate::command::Host;

// First git with `config --show-scope`, which host-policy pins read.
const MIN_VERSION: (u32, u32) = (2, 26);

/// Git backend for `omnia:vcs`: one `git` process per operation.
#[derive(Clone)]
pub struct Client {
    binary: String,
    // Working-copy path to the recorded gitdir `add`. Guests can rewrite `.git` files.
    worktrees: Arc<Mutex<BTreeMap<PathBuf, PathBuf>>>,
    host: Arc<Host>,
    timeout: Duration,
    max_output: u64,
    // When the call this clone serves must end. None outside a call.
    deadline: Option<Instant>,
}

impl Client {
    // A clone for one call, every git process it runs held to a deadline
    // `GIT_TIMEOUT_SECS` from now.
    fn call(&self) -> Self {
        Self {
            deadline: Some(Instant::now() + self.timeout),
            ..self.clone()
        }
    }

    // What is left of the call's time, the whole timeout outside a call.
    fn remaining(&self) -> Duration {
        self.deadline
            .map_or(self.timeout, |deadline| deadline.saturating_duration_since(Instant::now()))
    }

    // A call past its deadline, which the guest sees as `unavailable`.
    fn timed_out(&self) -> anyhow::Error {
        let secs = self.timeout.as_secs();
        Error::Access(format!("the operation took longer than GIT_TIMEOUT_SECS ({secs}s)")).into()
    }

    // Record the gitdir a working copy at `at` was laid with.
    fn register(&self, at: &Place, gitdir: PathBuf) {
        if let Some(worktree) = worktree_key(at) {
            self.worktrees().insert(worktree, gitdir);
        }
    }

    // Drop a working copy's gitdir once the copy is gone, or once the place
    // is laid afresh as a repository of its own.
    fn forget(&self, at: &Place) {
        if let Some(worktree) = worktree_key(at) {
            self.worktrees().remove(&worktree);
        }
    }

    // The gitdir a working copy at `at` is addressed through, none for a
    // place this client did not lay.
    fn gitdir(&self, at: &Place) -> Option<PathBuf> {
        worktree_key(at).and_then(|worktree| self.worktrees().get(&worktree).cloned())
    }

    fn worktrees(&self) -> MutexGuard<'_, BTreeMap<PathBuf, PathBuf>> {
        self.worktrees.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Connect for Client {
    type ConnectOptions = ConnectOptions;

    #[instrument(name = "Git::connect")]
    async fn connect_with(options: Self::ConnectOptions) -> Result<Self> {
        ensure!(options.timeout_secs > 0, "timeout_secs must be greater than 0");
        ensure!(options.max_output_bytes > 0, "max_output_bytes must be greater than 0");
        let mut client = Self {
            binary: options.binary,
            worktrees: Arc::default(),
            host: Arc::new(Host::new(options.mirrors.as_deref())?),
            timeout: Duration::from_secs(options.timeout_secs),
            max_output: options.max_output_bytes,
            deadline: None,
        };

        // check git version
        let output = client.git(None, ["--version"], &[]).await?;
        ensure!(output.status.success(), "`git --version` failed: {}", output.stderr.trim());

        let reported = output.text();
        let (major, minor, patch) = version(&reported)
            .with_context(|| format!("unrecognised `git --version`: {}", reported.trim()))?;
        ensure!(
            (major, minor) >= MIN_VERSION,
            "git {major}.{minor}.{patch} is older than {}.{}, the first with `config --show-scope`",
            MIN_VERSION.0,
            MIN_VERSION.1
        );

        // hold every git run for a place to the guest's mounts, unless the
        // operator chose not to
        if options.unbounded {
            tracing::warn!(
                "GIT_UNBOUNDED is set: git runs without the kernel boundary, so a link a guest \
                 lays can still lead it out of the guest's mounts"
            );
            return Ok(client);
        }
        let sandbox = Sandbox::connect(omnia_sandbox::Options::default()).await.context(
            "this host cannot hold git to the guest's mounts; set GIT_UNBOUNDED to run git \
             without the kernel boundary",
        )?;
        let reach = client.reach().await?;
        Arc::get_mut(&mut client.host)
            .context("the backend's host state is shared before connect returns")?
            .bound(sandbox, reach);

        Ok(client)
    }
}

impl fmt::Debug for Client {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Client").field("binary", &self.binary).finish_non_exhaustive()
    }
}

// The place's path as `add` hands it to git, which is how its gitdir is
// keyed; the runtime spells a location the same way every time it resolves.
fn worktree_key(at: &Place) -> Option<PathBuf> {
    path::absolute(at.path()).ok()
}

// `git version 2.50.1 (Apple Git-155)` and `git version 2.47.0.windows.1`
// both read as their first three numbers; a missing patch is zero.
fn version(stdout: &str) -> Option<(u32, u32, u32)> {
    let rest = stdout.trim().strip_prefix("git version ")?;
    let token = rest.split_whitespace().next()?;
    let mut parts = token.split('.').map(leading_number);
    let major = parts.next().flatten()?;
    let minor = parts.next().flatten()?;
    let patch = parts.next().flatten().unwrap_or(0);
    Some((major, minor, patch))
}

fn leading_number(part: &str) -> Option<u32> {
    let digits: String = part.chars().take_while(char::is_ascii_digit).collect();
    digits.parse().ok()
}

/// Connection options for the git backend.
#[derive(Clone, Debug, FromEnv)]
#[env(crate = omnia)]
pub struct ConnectOptions {
    /// The git to run: a name on `PATH` or a path.
    #[env(from = "GIT_BINARY", default = "git")]
    pub binary: String,

    /// Run git without the kernel boundary, which a host that cannot enforce one requires.
    ///
    /// A link a guest lays can then still lead git out of the guest's mounts. The
    /// backend logs a warning at connect.
    #[env(from = "GIT_UNBOUNDED", default = "false")]
    pub unbounded: bool,

    /// Where the backend mirrors network remotes, kept across clients.
    ///
    /// When unset, the mirrors lie in the backend's own directory and are
    /// removed with it. Setting it moves the mirrors alone. A deployment
    /// refuses to start when one of its mounts overlaps the mirrors.
    #[env(from = "GIT_MIRRORS")]
    pub mirrors: Option<PathBuf>,

    /// How long one call may take, in seconds, before it fails `unavailable`.
    ///
    /// Every git process a call runs, and its wait for a mirror, is held to
    /// the time left. Must be greater than 0.
    #[env(from = "GIT_TIMEOUT_SECS", default = "600")]
    pub timeout_secs: u64,

    /// How many bytes one git process may write to a stream before its call fails `invalid`.
    ///
    /// Must be greater than 0.
    #[env(from = "GIT_MAX_OUTPUT_BYTES", default = "268435456")]
    pub max_output_bytes: u64,
}
