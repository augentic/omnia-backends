//! One process in a session: launched, watched to its exit, stopped on
//! request, and killed with everything it forked.
//!
//! The process leads a process group of its own, so one kill reaches
//! everything it forked. Whatever it left in its group is swept as its exit
//! is seen. Nothing of a child outlives it. A one-shot runs the same way,
//! held to a bound and killed past it, or as its run is dropped. Under
//! [`run`] it is held to a cap on what it writes as well.

use std::collections::VecDeque;
use std::ffi::OsStr;
use std::fmt;
use std::path::Path;
use std::pin::Pin;
use std::process::{ExitStatus, Output, Stdio};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use anyhow::{Context as _, Result, bail};
use process_wrap::tokio::{ChildWrapper, CommandWrap, KillOnDrop, ProcessSession};
use tokio::io::{AsyncBufReadExt as _, AsyncRead, AsyncReadExt as _, BufReader};
use tokio::process::{ChildStderr, ChildStdout, Command};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout};
use tracing::{Instrument as _, Span};

#[cfg(target_os = "macos")]
use crate::seatbelt;
use crate::session::Session;

const EXIT_GRACE: Duration = Duration::from_millis(250);
const EXIT_WAIT: Duration = EXIT_GRACE.saturating_mul(2);
// Long enough for git to remove its lock files on `SIGTERM` before the kill.
const TERM_GRACE: Duration = Duration::from_secs(1);
const TAIL_LINES: usize = 20;
// A line is cut here, so an endless one is read in pieces and never held whole.
const LINE_BYTES: u64 = 64 * 1024;
// A one-shot's stream is kept to this much, so a runaway process never fills the host's memory.
const OUTPUT_BYTES: u64 = 16 * 1024 * 1024;

/// A spawned process under supervision. Dropping it kills the process.
///
/// The supervisor waits on the process, publishes its [`Exit`], and sweeps
/// the process group it led:
///
/// - A drop, or a [`Child::stop`] that goes unanswered, kills the whole
///   group before the process is reaped.
/// - Under [`Command::log_output`](crate::Command::log_output), what the
///   process writes is logged at DEBUG, and its last stderr lines are kept
///   as a tail.
/// - An exit nobody asked for is logged at WARN, with the tail behind it.
pub struct Child {
    state: Arc<State>,
    exit: watch::Receiver<Option<Exit>>,
    stop: mpsc::Sender<Stop>,
    ready: Option<oneshot::Receiver<String>>,
}

impl Child {
    // The tasks run under the caller's span, so what the process says and
    // how it exits are reported under the work that spawned it. The session
    // is held for the process's life: its scratch and its proxy go with it.
    pub(crate) fn spawn(
        command: Command, session: Session, ready: Option<&'static str>, log_output: bool,
    ) -> Result<Self> {
        let program = program_of(&command);
        let mut child = launch(command)?;
        let started_at = Instant::now();

        let pid = child.id().with_context(|| format!("no pid for spawned `{program}`"))?;
        let (Some(stdout), Some(stderr)) = (child.stdout().take(), child.stderr().take()) else {
            bail!("no piped stdout and stderr for spawned `{program}`");
        };

        let state = Arc::new(State {
            pid,
            program,
            started_at,
            log_output,
            tail: Tail::default(),
        });

        drain_stdout(stdout, Arc::clone(&state));
        let (ready, stderr) = read_stderr(stderr, Arc::clone(&state), ready);

        let (stop_tx, stop) = mpsc::channel(1);
        let (exit_tx, exit) = watch::channel(None);
        tokio::spawn(
            Supervisor {
                child,
                session,
                stderr,
                state: Arc::clone(&state),
                stop,
                exit: exit_tx,
            }
            .run()
            .instrument(Span::current()),
        );

        Ok(Self {
            state,
            exit,
            stop: stop_tx,
            ready: Some(ready),
        })
    }

    /// The process id.
    #[must_use]
    pub fn pid(&self) -> u32 {
        self.state.pid
    }

    /// Whether the process has not exited yet.
    #[must_use]
    pub fn is_running(&self) -> bool {
        self.exit.borrow().is_none()
    }

    /// Resolves once the process has exited, however it went.
    pub fn exited(&self) -> impl Future<Output = Exit> + Send + 'static {
        let mut exit = self.exit.clone();
        let pid = self.state.pid;
        async move { wait_exit(&mut exit, pid).await }
    }

    /// The payload of the ready line.
    ///
    /// What followed the prefix [`Command::ready_prefix`] named, the first
    /// time the process wrote it to stderr. Resolves to `None` when:
    ///
    /// - no prefix was named
    /// - the process ends, or stderr closes, before a ready line
    /// - the line was already taken
    ///
    /// [`Command::ready_prefix`]: crate::Command::ready_prefix
    pub fn ready(&mut self) -> impl Future<Output = Option<String>> + Send + 'static {
        let ready = self.ready.take();
        async move {
            match ready {
                Some(ready) => ready.await.ok(),
                None => None,
            }
        }
    }

    /// Runs `future` under the process's life.
    ///
    /// Resolves with the future's outcome, unless the process exits first.
    /// A failure the future answers while the process is dying is reported
    /// as the exit, so a connection reset by a dying process is the death,
    /// never the reset.
    ///
    /// # Errors
    ///
    /// Returns the [`Exit`] when the process exited before the future
    /// resolved, or within a short grace of its failure.
    pub async fn fail_on_exit<T, E>(
        &self, future: impl Future<Output = Result<T, E>>,
    ) -> Result<Result<T, E>, Exit> {
        let exited = self.exited();
        tokio::pin!(exited);

        let error = tokio::select! {
            outcome = future => match outcome {
                Ok(value) => return Ok(Ok(value)),
                Err(error) => error,
            },
            exit = &mut exited => return Err(exit),
        };

        // a failure under a dying process is its exit, if it lands in time
        match timeout(EXIT_WAIT, exited).await {
            Ok(exit) => Err(exit),
            Err(_elapsed) => Ok(Err(error)),
        }
    }

    /// Asks the process to exit through `ask`, and kills it when the ask
    /// goes unanswered.
    ///
    /// `ask` is run, then the exit it brings is waited for, both within
    /// `wait`. Past `wait`, or once `ask` is done without an exit, the
    /// process is killed with its group. Only the first `stop` counts. A
    /// drop after it kills nothing before the ask has had its say.
    pub fn stop(&self, ask: impl Future<Output = ()> + Send + 'static, wait: Duration) {
        let _ = self.stop.try_send(Stop {
            ask: Box::pin(ask),
            wait,
        });
    }

    /// Logs the last lines the process wrote to stderr at DEBUG.
    ///
    /// The lines are kept only under
    /// [`Command::log_output`](crate::Command::log_output), so without it
    /// nothing is logged.
    pub fn log_tail(&self) {
        self.state.log_tail();
    }
}

impl fmt::Debug for Child {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Child")
            .field("pid", &self.state.pid)
            .field("program", &self.state.program)
            .field("running", &self.is_running())
            .finish_non_exhaustive()
    }
}

/// How a supervised process ended.
#[derive(Clone, Copy, Debug)]
pub struct Exit {
    /// The exit status, when the wait reported one.
    pub status: Option<ExitStatus>,
    /// The process id.
    pub pid: u32,
}

impl fmt::Display for Exit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.status {
            Some(status) => status.fmt(f),
            None => f.write_str("status unknown"),
        }
    }
}

impl std::error::Error for Exit {}

/// A one-shot that outlived its bound and was killed with everything it
/// forked.
///
/// [`Command::output`](crate::Command::output) and [`run`] return this as a
/// downcastable error. [`Command::output_with_tail`](crate::Command::output_with_tail)
/// returns it in [`CapturedOutput::outcome`].
#[derive(Clone, Debug)]
pub struct TimedOut {
    /// The program, as the command named it.
    pub program: String,
    /// The bound the process outlived.
    pub bound: Duration,
}

impl fmt::Display for TimedOut {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "`{}` did not exit within {:?}", self.program, self.bound)
    }
}

impl std::error::Error for TimedOut {}

/// A run whose process wrote more than its cap to a stream it captured.
///
/// [`run`] fails with one of these, downcastable from its error, once a
/// piped stream passes the cap. The process is stopped with everything it
/// forked, as past its bound.
#[derive(Clone, Debug)]
pub struct Overflow {
    /// The program, as the command named it.
    pub program: String,
    /// The cap the stream passed, in bytes.
    pub cap: u64,
}

impl fmt::Display for Overflow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "`{}` wrote more than {} bytes to one stream", self.program, self.cap)
    }
}

impl std::error::Error for Overflow {}

/// Runs `command` once to its exit, held to `bound` and to `cap` bytes a stream.
///
/// The process leads a process group of its own, and the whole group is
/// killed:
///
/// - once the process exits, so nothing it forked outlives it;
/// - past `bound` or `cap`, after a `SIGTERM` and a short grace to clean up;
/// - when the returned future is dropped.
///
/// Every stream is left as `command` set it. The [`Output`] holds what the
/// process wrote to each stream `command` piped, and nothing for the others.
///
/// # Errors
///
/// - [`TimedOut`], downcastable from the error, when the process had not
///   exited within `bound`.
/// - [`Overflow`], downcastable from the error, when it wrote more than `cap`
///   bytes to a piped stream.
/// - A plain error when the process could not be spawned or waited on.
pub async fn run(command: Command, bound: Duration, cap: u64) -> Result<Output> {
    let program = program_of(&command);
    let child = group(command)?;
    Hold {
        bound,
        cap,
        strict: true,
        tail_bytes: 0,
    }
    .run(child, program)
    .await?
    .outcome
    .map_err(Into::into)
}

// Past `bound` the process is killed with everything it forked. Once it has
// exited on its own, what it forked is killed too, so a pipe left to a fork
// closes with it.
pub async fn output(
    command: Command, bound: Duration, tail_bytes: usize,
) -> Result<CapturedOutput> {
    let program = program_of(&command);
    let child = launch(command)?;
    Hold {
        bound,
        cap: OUTPUT_BYTES,
        strict: false,
        tail_bytes,
    }
    .run(child, program)
    .await
}

/// The outcome of a command and the trailing bytes it wrote.
pub struct CapturedOutput {
    /// The captured head and exit status, or the timeout that stopped the command.
    pub outcome: Result<Output, TimedOut>,
    /// The captured tail, even if the command timed out.
    pub tail: OutputTail,
}

/// The trailing bytes captured from each piped stream of a command.
pub struct OutputTail {
    /// The end of standard output.
    pub stdout: Vec<u8>,
    /// The end of standard error.
    pub stderr: Vec<u8>,
}

// `output` keeps the head and, when requested, the tail of each stream.
// A strict hold fails past its cap and lets the process clean up before the kill.
#[derive(Clone, Copy)]
struct Hold {
    bound: Duration,
    cap: u64,
    strict: bool,
    tail_bytes: usize,
}

impl Hold {
    async fn run(self, child: Box<dyn ChildWrapper>, program: String) -> Result<CapturedOutput> {
        let mut child = OneShot(child);
        let stdout = child.stdout().take();
        let stderr = child.stderr().take();
        let mut out = Vec::new();
        let mut err = Vec::new();
        let mut out_tail = VecDeque::new();
        let mut err_tail = VecDeque::new();
        let mut captured = Box::pin(async {
            tokio::try_join!(
                self.capture(stdout, &mut out, &mut out_tail),
                self.capture(stderr, &mut err, &mut err_tail)
            )
            .map(|((), ())| ())
        });

        // the exit, with the pipes drained meanwhile so a full one never blocks it
        let mut drained = false;
        let ended = async {
            tokio::select! {
                status = child.wait() => Ok(status),
                captured = &mut captured => match captured {
                    Ok(()) => {
                        drained = true;
                        Ok(child.wait().await)
                    }
                    Err(overflowed) => Err(overflowed),
                },
            }
        };
        let status = match timeout(self.bound, ended).await {
            Ok(Ok(status)) => Some(status.with_context(|| format!("waiting on `{program}`"))?),
            Ok(Err(Overflowed)) => {
                self.stop(&mut child).await;
                bail!(Overflow {
                    program,
                    cap: self.cap
                });
            }
            Err(_elapsed) => {
                self.stop(&mut child).await;
                None
            }
        };

        // the sweep, then what the pipes still hold
        if status.is_some() {
            let _ = child.start_kill();
        }
        if !drained
            && (status.is_some() || self.tail_bytes != 0)
            && matches!(timeout(EXIT_GRACE, &mut captured).await, Ok(Err(Overflowed)))
        {
            bail!(Overflow {
                program,
                cap: self.cap
            });
        }
        drop(captured);

        let tail = OutputTail {
            stdout: self.tail(&out, out_tail),
            stderr: self.tail(&err, err_tail),
        };
        Ok(CapturedOutput {
            outcome: status
                .map(|status| Output {
                    status,
                    stdout: out,
                    stderr: err,
                })
                .ok_or(TimedOut {
                    program,
                    bound: self.bound,
                }),
            tail,
        })
    }

    async fn capture(
        self, pipe: Option<impl AsyncRead + Unpin>, into: &mut Vec<u8>, tail: &mut VecDeque<u8>,
    ) -> Result<(), Overflowed> {
        let Some(mut pipe) = pipe else {
            return Ok(());
        };
        let limit = if self.strict { self.cap.saturating_add(1) } else { self.cap };
        if (&mut pipe).take(limit).read_to_end(into).await.is_err() {
            return Ok(());
        }

        if self.strict {
            if u64::try_from(into.len()).unwrap_or(u64::MAX) > self.cap {
                return Err(Overflowed);
            }
        } else if self.tail_bytes == 0 {
            let _ = tokio::io::copy(&mut pipe, &mut tokio::io::sink()).await;
        } else {
            let mut chunk = [0; 8192];
            while let Ok(count) = pipe.read(&mut chunk).await {
                if count == 0 {
                    break;
                }
                self.keep_tail(tail, &chunk[..count]);
            }
        }
        Ok(())
    }

    fn keep_tail(self, tail: &mut VecDeque<u8>, bytes: &[u8]) {
        let suffix = &bytes[bytes.len().saturating_sub(self.tail_bytes)..];
        let discard = (tail.len() + suffix.len()).saturating_sub(self.tail_bytes);
        tail.drain(..discard);
        tail.extend(suffix);
    }

    // Build the tail after capture so it also covers reads interrupted before the head cap.
    fn tail(self, head: &[u8], overflow: VecDeque<u8>) -> Vec<u8> {
        let from_head = self.tail_bytes - overflow.len();
        head[head.len().saturating_sub(from_head)..].iter().copied().chain(overflow).collect()
    }

    async fn stop(self, child: &mut OneShot) {
        if self.strict {
            let _ = child.signal(libc::SIGTERM);
            let _ = timeout(TERM_GRACE, child.wait()).await;
        }
        let _ = child.start_kill();
        let _ = child.wait().await;
    }
}

struct Overflowed;

// The one-shot's process: the group is killed as the run is dropped, so a
// caller that gives up on it mid-command leaves nothing of it behind.
// `KillOnDrop` alone reaches the leader, not what it forked.
struct OneShot(Box<dyn ChildWrapper>);

impl Drop for OneShot {
    fn drop(&mut self) {
        let _ = self.0.start_kill();
    }
}

impl std::ops::Deref for OneShot {
    type Target = dyn ChildWrapper;

    fn deref(&self) -> &Self::Target {
        self.0.as_ref()
    }
}

impl std::ops::DerefMut for OneShot {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.0.as_mut()
    }
}

// Waits on the process, tears it down on request, and publishes its exit.
struct Supervisor {
    child: Box<dyn ChildWrapper>,
    session: Session,
    stderr: JoinHandle<()>,
    state: Arc<State>,
    stop: mpsc::Receiver<Stop>,
    exit: watch::Sender<Option<Exit>>,
}

impl Supervisor {
    async fn run(mut self) {
        let self_exited = tokio::select! {
            // an exit in the same tick as a close is still an exit
            biased;
            _ = self.child.wait() => true,
            stop = self.stop.recv() => {
                // a `Child` dropped without a `stop` is killed outright
                if let Some(stop) = stop {
                    self.ask(stop).await;
                }
                false
            }
        };

        // the one kill of the group: nothing of the process outlives it
        let _ = self.child.start_kill();
        let status = self.child.wait().await.ok();
        let uptime_ms = elapsed_ms(self.state.started_at);

        // a forked process may still hold the stderr pipe, so it is not waited on
        if timeout(EXIT_GRACE, &mut self.stderr).await.is_err() {
            self.stderr.abort();
        }

        let exit = Exit {
            status,
            pid: self.state.pid,
        };

        // an exit nobody asked for is a crash
        if self_exited {
            tracing::warn!(
                pid = exit.pid,
                program = %self.state.program,
                uptime_ms,
                status = %exit,
                "child exited"
            );
            self.state.log_tail();
        }

        let _ = self.exit.send(Some(exit));
        drop(self.session);
    }

    async fn ask(&mut self, stop: Stop) {
        let asked = async {
            stop.ask.await;
            let _ = self.child.wait().await;
        };
        let _ = timeout(stop.wait, asked).await;
    }
}

struct Stop {
    ask: Pin<Box<dyn Future<Output = ()> + Send>>,
    wait: Duration,
}

// What the child, its caller, and its supervisor all see of one process.
struct State {
    pid: u32,
    program: String,
    started_at: Instant,
    log_output: bool,
    tail: Tail,
}

impl State {
    // The tail may carry paths, provider context, or session fragments, so it
    // is logged at DEBUG only.
    fn log_tail(&self) {
        let tail = self.tail.to_string();
        if !tail.is_empty() {
            tracing::debug!(program = %self.program, %tail, "child tail");
        }
    }
}

#[derive(Default)]
struct Tail(Mutex<VecDeque<String>>);

impl Tail {
    fn push(&self, line: String) {
        let mut lines = lock(&self.0);
        if lines.len() == TAIL_LINES {
            lines.pop_front();
        }
        lines.push_back(line);
    }
}

impl fmt::Display for Tail {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, line) in lock(&self.0).iter().enumerate() {
            if index > 0 {
                f.write_str("\n")?;
            }
            write!(f, "  {line}")?;
        }
        Ok(())
    }
}

fn launch(mut command: Command) -> Result<Box<dyn ChildWrapper>> {
    command.stdin(Stdio::null()).stdout(Stdio::piped()).stderr(Stdio::piped());
    group(command)
}

// A process group of its own under `setsid`: a kill reaches everything the
// process forks, and `/dev/tty` opens nothing inside.
fn group(command: Command) -> Result<Box<dyn ChildWrapper>> {
    let program = program_of(&command);
    let mut command = CommandWrap::from(command);
    command.wrap(KillOnDrop);
    command.wrap(ProcessSession);
    command.spawn().with_context(|| format!("spawning `{program}`"))
}

fn program_of(command: &Command) -> String {
    let command = command.as_std();
    let program = launched(command).unwrap_or_else(|| command.get_program());
    Path::new(program).file_name().unwrap_or(program).to_string_lossy().into_owned()
}

// The program the kernel's launcher runs in its place, after its `--`.
cfg_select! {
    target_os = "macos" => {
        fn launched(command: &std::process::Command) -> Option<&OsStr> {
            if command.get_program() == seatbelt::SANDBOX_EXEC {
                let mut args = command.get_args();
                args.find(|arg| *arg == "--")?;
                return args.next();
            }
            None
        }
    }
    _ => {
        const fn launched(_command: &std::process::Command) -> Option<&OsStr> {
            None
        }
    }
}

// A closed channel means the supervisor is gone, and the process with it by
// `KillOnDrop`. The exit is real even if its status never arrives.
async fn wait_exit(exit: &mut watch::Receiver<Option<Exit>>, pid: u32) -> Exit {
    exit.wait_for(Option::is_some)
        .await
        .ok()
        .and_then(|published| *published)
        .unwrap_or(Exit { status: None, pid })
}

// The pipe is held to EOF however the handshake goes, so an abandoned
// handshake never closes it under a live writer. An EOF before the ready
// line reaches the caller as the dropped sender.
fn read_stderr(
    stderr: ChildStderr, state: Arc<State>, ready: Option<&'static str>,
) -> (oneshot::Receiver<String>, JoinHandle<()>) {
    let (ready_tx, ready_rx) = oneshot::channel();

    let reader = tokio::spawn(
        async move {
            let mut pending = Some(ready_tx);
            each_line(stderr, |line| {
                // the ready line may carry a credential: never logged
                if let Some(payload) = ready.and_then(|prefix| line.strip_prefix(prefix)) {
                    if let Some(tx) = pending.take() {
                        let _ = tx.send(payload.to_owned());
                    }
                } else if state.log_output {
                    tracing::debug!(program = %state.program, %line, stream = "stderr", "child output");
                    state.tail.push(line);
                }
            })
            .await;
        }
        .instrument(Span::current()),
    );

    (ready_rx, reader)
}

// Drain stdout so a full pipe never blocks the process.
fn drain_stdout(stdout: ChildStdout, state: Arc<State>) {
    tokio::spawn(
        async move {
            each_line(stdout, |line| {
                if state.log_output {
                    tracing::debug!(program = %state.program, %line, stream = "stdout", "child output");
                }
            })
            .await;
        }
        .instrument(Span::current()),
    );
}

// Every line to EOF, decoded lossily and cut at `LINE_BYTES`. What the child
// writes is untrusted, and nothing in it may end the read and close the pipe
// under a live writer.
async fn each_line(reader: impl AsyncRead + Unpin, mut each: impl FnMut(String)) {
    let mut reader = BufReader::new(reader);
    let mut line = Vec::new();
    loop {
        line.clear();
        match (&mut reader).take(LINE_BYTES).read_until(b'\n', &mut line).await {
            Ok(0) | Err(_) => return,
            Ok(_) => {}
        }
        if line.last() == Some(&b'\n') {
            line.pop();
            if line.last() == Some(&b'\r') {
                line.pop();
            }
        }
        each(String::from_utf8_lossy(&line).into_owned());
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn elapsed_ms(since: Instant) -> u64 {
    u64::try_from(since.elapsed().as_millis()).unwrap_or(u64::MAX)
}
