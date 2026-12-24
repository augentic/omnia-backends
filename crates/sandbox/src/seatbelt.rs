//! The Seatbelt kernel boundary: a profile `sandbox-exec` applies to the
//! program before it runs, so the kernel holds the boundary on macOS.

// Lifted from heel 0.3.0, `src/platform/macos/{mod,profile}.rs` and
// `templates/sandbox.txt`, Copyright (c) 2025 Lexo Liu, MIT OR Apache-2.0:
//
// - the launcher by absolute path
// - the three-pass rule order
// - every path resolved before the kernel sees it

use std::collections::BTreeSet;
use std::ffi::OsString;
use std::fmt::Write as _;
use std::io;
use std::os::fd::{AsRawFd as _, BorrowedFd};
use std::os::unix::ffi::{OsStrExt as _, OsStringExt as _};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context as _, Result, ensure};
use tokio::process::Command;
use tokio::time::timeout;

use crate::session::{Place, Root};

// Named by absolute path, so no `PATH` of the operator's can stand in for it.
pub const SANDBOX_EXEC: &str = "/usr/bin/sandbox-exec";

const BASE: &str = include_str!("../seatbelt.sbpl");

// `(deny default)` leaves `process-info` open on recent macOS, so it is
// denied here, then allowed for the same sandbox, since the last match wins.
// `system-fcntl` 80 and 110 are `F_MAKECOMPRESSED` and `F_TRANSFEREXTENTS`,
// which change a file through a read-only descriptor.
const PROTECTIONS: &str = "
; --- protections ---
(deny process-info*)
(allow process-info* (target same-sandbox))
(deny mach-priv-task-port)
(deny mach-lookup (xpc-service-name-prefix \"\"))
(deny system-fcntl (fcntl-command 80 110))
(allow ipc-posix-shm)
";

const DEVICES: &str = "
; --- devices ---
(allow file-read*
  (literal \"/dev/null\")
  (literal \"/dev/zero\")
  (literal \"/dev/random\")
  (literal \"/dev/urandom\")
  (literal \"/dev/dtracehelper\"))
(allow file-write* (literal \"/dev/null\") (literal \"/dev/zero\"))
(allow file-write-data file-ioctl (literal \"/dev/dtracehelper\"))
(allow file-read-data file-test-existence file-write-data (subpath \"/dev/fd\"))
(allow file-read-metadata (literal \"/dev\"))
";

// Loopback whole: a workspace's own tests serve and connect there on ports
// the system picks, so it cannot be narrowed to one session's. Every
// session's egress proxy and the callback endpoint are there too, which is
// why each proxy demands its own session's secret. No unix socket is
// reachable, so no name resolves inside. Every way out goes through the
// proxy by name. A bounded process gets none of it, since the base policy
// opens no network.
const NETWORK: &str = "
; --- network ---
(deny network*)
(allow network-outbound (remote ip \"localhost:*\"))
(allow network-bind network-inbound (local ip \"*:*\"))
";

// The system a process runs on: the runtime, the toolchains installed
// system-wide, and the timezone database `localtime` resolves into. Each is
// skipped when the host lacks it.
const SYSTEM: [&str; 11] = [
    "/usr",
    "/bin",
    "/sbin",
    "/System",
    "/Library/Frameworks",
    "/Library/Developer/CommandLineTools",
    "/etc",
    "/var/select",
    "/var/db/timezone",
    "/opt/homebrew",
    "/usr/local",
];

// The symlinks every resolution passes through. `realpath` fails without
// their metadata.
const NODES: [&str; 3] = ["/tmp", "/etc", "/var"];
const PROBE: &str = "(version 1)(allow default)";
const PROBE_BOUND: Duration = Duration::from_secs(10);

// The fixed part of every profile, settled at connect.
#[derive(Debug)]
pub struct Seatbelt {
    system: Vec<PathBuf>,
    workspace_denied_dirs: Vec<PathBuf>,
}

impl Seatbelt {
    pub async fn probe(extra_dirs: &[PathBuf]) -> Result<Self> {
        let mut workspace_denied_dirs = vec![PathBuf::from(".git")];
        for dir in extra_dirs {
            let path = dir.as_os_str().as_bytes();
            ensure!(
                !path.is_empty()
                    && dir.is_relative()
                    && !path.contains(&0)
                    && !path.split(|&b| b == b'/').any(|part| matches!(part, b"." | b"..")),
                "workspace_denied_dirs entry `{}` must name a directory beneath the workspace \
                 without `.` or `..`",
                dir.display()
            );
            workspace_denied_dirs.push(dir.components().collect());
        }

        ensure!(Path::new(SANDBOX_EXEC).exists(), "`{SANDBOX_EXEC}` is not available");
        let output = timeout(
            PROBE_BOUND,
            Command::new(SANDBOX_EXEC).args(["-p", PROBE, "/usr/bin/true"]).output(),
        )
        .await
        .with_context(|| format!("`{SANDBOX_EXEC}` did not answer within {PROBE_BOUND:?}"))?
        .with_context(|| format!("running `{SANDBOX_EXEC}`"))?;
        ensure!(
            output.status.success(),
            "`{SANDBOX_EXEC}` cannot apply a profile: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        );

        let mut system = Vec::new();
        for root in SYSTEM {
            if let Ok(root) = tokio::fs::canonicalize(root).await {
                system.push(root);
            }
        }
        Ok(Self {
            system,
            workspace_denied_dirs,
        })
    }

    // `sandbox-exec -p <profile> -D<KEY>=<path>.. -- <program>`: the profile
    // names every path through a parameter, so a path holding a quote or a
    // glob character cannot change what it means. A root arrives canonical
    // or open, and a session's working directory open, each read back
    // through `F_GETPATH` as the command is built; the program is resolved
    // here.
    pub fn command(&self, place: &Place<'_>) -> Result<Command> {
        let program = std::fs::canonicalize(place.program)
            .with_context(|| format!("resolving {}", place.program.display()))?;
        let read = place.read.iter().map(|root| root.path()).collect::<Result<Vec<_>>>()?;
        let write = place.write.iter().map(|root| root.path()).collect::<Result<Vec<_>>>()?;
        let mut params = Params::default();
        let mut profile = String::with_capacity(BASE.len() + 4096);
        profile.push_str(BASE);
        profile.push_str(PROTECTIONS);

        // the system, read
        profile.push_str("\n; --- the system ---\n(allow file-read*");
        for (index, root) in self.system.iter().enumerate() {
            let _ =
                write!(profile, "\n  (subpath {})", params.add(format!("SYSTEM_{index}"), root));
        }
        profile.push_str(")\n");
        profile.push_str(DEVICES);
        let _ = writeln!(
            profile,
            "(allow file-read* (literal {}))",
            params.add("PROGRAM".to_owned(), &program)
        );

        // the grants
        profile.push_str("\n; --- the grants ---\n");
        for (index, root) in read.iter().enumerate() {
            let _ = writeln!(
                profile,
                "(allow file-read* (subpath {}))",
                params.add(format!("ROOT_{index}"), root)
            );
        }
        if !write.is_empty() {
            profile.push_str("(allow file-read* file-write*");
            for (index, root) in write.iter().enumerate() {
                let _ =
                    write!(profile, " (subpath {})", params.add(format!("WRITE_{index}"), root));
            }
            profile.push_str(")\n");
        }

        // session workspace protections
        let workspace = if place.session { Some(Self::held_path(place.dir)?) } else { None };
        if let Some(workspace) = &workspace {
            let cwd = params.add("CWD".to_owned(), workspace);
            let _ = writeln!(
                profile,
                "(deny file-write-unlink (require-all (vnode-type DIRECTORY) (literal {cwd})))"
            );
            for (index, dir) in self.workspace_denied_dirs.iter().enumerate() {
                let path = params.add(format!("DENIED_{index}"), &workspace.join(dir));
                let _ = writeln!(
                    profile,
                    "(deny file-read* file-write* (literal {path}) (subpath {path}))"
                );
            }
        }

        // the root, which a process reads to start, and the metadata a
        // resolution reads on its way to a granted path
        profile.push_str("(allow file-read* (literal \"/\"))\n(allow file-read-metadata");
        for node in NODES {
            let _ = write!(profile, " (literal \"{node}\")");
        }
        let granted = write
            .iter()
            .map(PathBuf::as_path)
            .chain([program.as_path()])
            .chain(read.iter().map(PathBuf::as_path))
            .chain(self.system.iter().map(PathBuf::as_path));
        let above_cwd = ancestors(workspace.as_deref());
        let mut listed = Vec::new();
        for (index, ancestor) in ancestors(granted).iter().enumerate() {
            let param = params.add(format!("ANCESTOR_{index}"), ancestor);
            if above_cwd.contains(ancestor) {
                listed.push(param.clone());
            }
            let _ = write!(profile, "\n  (literal {param})");
        }
        profile.push_str(")\n");

        // a session's working directory's ancestors, readable: a Bun program
        // reads every directory on the way to its working directory before it
        // reads its environment, and runs with none when one is closed. An
        // allow with no filter would open every file, so a directory with
        // nothing above it lists nothing
        if !listed.is_empty() {
            profile.push_str("(allow file-read-data");
            for param in &listed {
                let _ = write!(profile, "\n  (literal {param})");
            }
            profile.push_str(")\n");
        }
        if place.network {
            profile.push_str(NETWORK);
        }

        let mut command = Command::new(SANDBOX_EXEC);
        command.arg("-p").arg(profile);
        for (key, path) in params.0 {
            let mut definition = OsString::from(format!("-D{key}="));
            definition.push(path);
            command.arg(definition);
        }
        command.arg("--").arg(program);
        place.enter(&mut command)?;
        Ok(command)
    }

    // The path the kernel holds for an open descriptor, symlinks resolved.
    #[expect(unsafe_code, reason = "`F_GETPATH` writes into a caller's buffer")]
    pub fn held_path(fd: BorrowedFd<'_>) -> Result<PathBuf> {
        let mut buffer = vec![0_u8; usize::try_from(libc::PATH_MAX).unwrap_or(1024)];
        // SAFETY: the buffer is `PATH_MAX` bytes, as `F_GETPATH` requires, and
        // outlives the call.
        let answered = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETPATH, buffer.as_mut_ptr()) };
        if answered == -1 {
            return Err(io::Error::last_os_error()).context("reading the path of an open root");
        }
        let length = buffer.iter().position(|&byte| byte == 0).unwrap_or(buffer.len());
        buffer.truncate(length);
        Ok(PathBuf::from(OsString::from_vec(buffer)))
    }
}

impl Root<'_> {
    // The path the profile names the root by.
    fn path(self) -> Result<PathBuf> {
        match self {
            Self::Path(path) => Ok(path.to_owned()),
            Self::Open(fd) => Seatbelt::held_path(fd),
        }
    }
}

#[derive(Default)]
struct Params(Vec<(String, PathBuf)>);

impl Params {
    fn add(&mut self, key: String, path: &Path) -> String {
        let reference = format!("(param \"{key}\")");
        self.0.push((key, path.to_owned()));
        reference
    }
}

// Every proper ancestor but the root, once each.
fn ancestors<'a>(paths: impl IntoIterator<Item = &'a Path>) -> BTreeSet<PathBuf> {
    paths
        .into_iter()
        .flat_map(|path| path.ancestors().skip(1))
        .filter(|ancestor| ancestor.parent().is_some())
        .map(Path::to_owned)
        .collect()
}
