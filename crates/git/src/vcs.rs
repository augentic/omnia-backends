//! `VcsClient` over git: one process per operation, run in the place the
//! runtime opened, under the host-policy pins and over the frozen copy of the
//! configuration they were built from, which keep the repository's own
//! configuration from choosing a program git runs, and what git says read
//! into the typed error. Every repository an operation touches, the place's
//! own and each local one it dials, is held to the guest's mounts first.

mod hold;
mod policy;
mod refusal;
mod target;

use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::io;
use std::os::unix::ffi::OsStrExt as _;
use std::path::{self, Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context as _, Result};
use futures::FutureExt as _;
use omnia::{FutureResult, Grants};
use omnia_wasi_vcs::{
    Change, ChangeKind, CloneOptions, Conflict, Entry, Error, LogEntry, Merged, Place,
    Precondition, Rule, VcsClient,
};
use tempfile::TempDir;
use tokio::process::Command;

use self::hold::Hold;
use self::policy::Resolution;
use self::refusal::Class;
use self::target::Target;
use crate::Client;
use crate::command::{Address, Frozen, Listing, Output, Pins, Run, without_user_info};
use crate::mirror::{Mirror, Staging};

impl VcsClient for Client {
    fn private_directories(&self) -> Vec<PathBuf> {
        vec![self.host.root().to_path_buf(), self.host.mirrors().to_path_buf()]
    }

    fn resolve(&self, repo: Place, revision: String) -> FutureResult<String> {
        tracing::trace!("resolving {revision} in {}", repo.path().display());
        let client = self.call();
        async move { client.rev_parse(&repo, &revision).await }.boxed()
    }

    fn read(
        &self, repo: Place, revision: String, path: String, limit: u64,
    ) -> FutureResult<Option<Entry>> {
        tracing::trace!("reading {path} at {revision} in {}", repo.path().display());
        let client = self.call();
        async move {
            let repo = Repo::open(&client, &repo, false).await?;
            repo.entry(&revision, &path, limit).await
        }
        .boxed()
    }

    fn descends(&self, repo: Place, ancestor: String, descendant: String) -> FutureResult<bool> {
        tracing::trace!("asking whether {descendant} descends from {ancestor}");
        let client = self.call();
        async move {
            let repo = Repo::open(&client, &repo, false).await?;
            let ancestor = repo.rev_parse(&ancestor).await?;
            let descendant = repo.rev_parse(&descendant).await?;
            repo.is_ancestor(&ancestor, &descendant).await
        }
        .boxed()
    }

    fn head(&self, at: Place) -> FutureResult<String> {
        tracing::trace!("reading the head of {}", at.path().display());
        let client = self.call();
        async move { client.rev_parse(&at, "HEAD").await }.boxed()
    }

    fn commit(&self, at: Place, message: String) -> FutureResult<Option<String>> {
        tracing::trace!("committing {}", at.path().display());
        let client = self.call();
        async move {
            let repo = Repo::open(&client, &at, true).await?;
            if repo.status().await?.is_empty() {
                return Ok(None);
            }
            repo.run(["add", "-A"], "HEAD").await?;
            repo.run(["commit", "--quiet", "-m", &message], "HEAD").await?;
            Ok(Some(repo.rev_parse("HEAD").await?))
        }
        .boxed()
    }

    fn merge(
        &self, at: Place, revision: String, message: String, policy: Vec<Rule>,
    ) -> FutureResult<Merged> {
        tracing::trace!("merging {revision} into {}", at.path().display());
        let client = self.call();
        async move {
            validate_arg(&revision)?;
            let repo = Repo::open(&client, &at, true).await?;

            // only a working copy with nothing pending takes a merge, so its
            // unwind drops nothing the merge did not write
            let pending = repo.status().await?;
            if !pending.is_empty() {
                let paths = pending.into_iter().map(|change| change.path).collect();
                return Err(Error::Pending(paths).into());
            }

            let head = repo.rev_parse(&revision).await?;
            if !repo.begin_merge(&head, &revision).await? {
                return Ok(Merged {
                    commit: Some(repo.rev_parse("HEAD").await?),
                    conflicts: Vec::new(),
                });
            }
            repo.seal_merge(&policy, &message).await
        }
        .boxed()
    }

    fn log(&self, repo: Place, revision: String, base: String) -> FutureResult<Vec<LogEntry>> {
        tracing::trace!("reading {base}..{revision} in {}", repo.path().display());
        let client = self.call();
        async move {
            let repo = Repo::open(&client, &repo, false).await?;
            let range =
                format!("{}..{}", repo.rev_parse(&base).await?, repo.rev_parse(&revision).await?);
            let args = [
                "log",
                "--first-parent",
                "-z",
                "--no-show-signature",
                "--format=%H%x1f%B",
                "--end-of-options",
                &range,
            ];
            let output = repo.run(args, &revision).await?;
            Ok(entries(&output.text()))
        }
        .boxed()
    }

    fn init(&self, at: Place) -> FutureResult<()> {
        tracing::trace!("initialising {}", at.path().display());
        let client = self.call();
        async move {
            // a repository already there is `exists`: git would reinitialise it clean
            if at.dir().exists(".git") {
                return Err(Error::Exists(display_path(&at)).into());
            }
            let pins = Pins::build(&client.laying(&at).await?);
            let scratch = client.host.scratch()?;
            let run = Run::Place {
                at: &at,
                scratch: scratch.path(),
                mirror: None,
            };
            client.create(run, &pins, ["init", "--quiet"], &[], "HEAD").await
        }
        .boxed()
    }

    fn add(&self, repo: Place, at: Place, revision: String) -> FutureResult<()> {
        tracing::trace!(
            "adding a working copy of {} at {}",
            repo.path().display(),
            at.path().display()
        );
        let client = self.call();
        async move {
            validate_arg(&revision)?;
            let repo = Repo::open(&client, &repo, true).await?;
            repo.add_worktree(&at, &revision).await?;

            // the gitdir git laid the copy with, read while the copy holds
            // nothing but what `worktree add` wrote; every operation at the
            // copy is addressed through it from here on
            let (gitdir, _) = client.git_dirs(&at, &revision).await?;
            client.register(&at, gitdir);

            // the checkout, over a frozen copy of the configuration as it
            // stands now; a working copy it fails in is removed whole
            let checked = async {
                let copy = Repo::open(&client, &at, true).await?;
                copy.run(["reset", "--hard", "--quiet"], &revision).await
            };
            if let Err(error) = checked.await {
                repo.drop_worktree(&at).await;
                client.forget(&at);
                return Err(error);
            }
            Ok(())
        }
        .boxed()
    }

    fn remove(&self, at: Place) -> FutureResult<()> {
        tracing::trace!("removing the working copy at {}", at.path().display());
        let client = self.call();
        async move {
            Repo::open(&client, &at, true).await?.remove_worktree().await?;
            client.forget(&at);
            Ok(())
        }
        .boxed()
    }

    fn pending(&self, at: Place) -> FutureResult<Vec<Change>> {
        tracing::trace!("reading what is pending at {}", at.path().display());
        let client = self.call();
        async move { Repo::open(&client, &at, false).await?.status().await }.boxed()
    }

    fn clone_repo(
        &self, url: String, at: Place, options: CloneOptions, grants: Arc<Grants>,
    ) -> FutureResult<()> {
        tracing::trace!("cloning {} to {}", without_user_info(&url), at.path().display());
        let client = self.call();
        async move {
            validate_arg(&url)?;

            // a place holding anything is `exists`, before anything is fetched
            let occupied = at
                .dir()
                .entries()
                .with_context(|| format!("reading {}", at.path().display()))?
                .next()
                .is_some();
            if occupied {
                return Err(Error::Exists(display_path(&at)).into());
            }
            let listing = client.laying(&at).await?;
            let pins = Pins::build(&listing);

            // what the clone dials, held before anything is fetched
            let address = client.expand_url(&at, &url).await;
            let target = Target::resolve(&client, &at, &address, &url, false).await?;
            target.hold_rewrites(&listing, false)?;
            let hold = Hold::new(grants);
            let hold_pins = if matches!(target, Target::Network(_)) {
                hold.admit([address.to_string_lossy().as_ref()])?
            } else {
                Vec::new()
            };

            // the fetch, into a bare repository the backend owns, so nothing a
            // guest writes meanwhile is configuration git reads: the remote's
            // mirror, filled outside the boundary, or a copy of a local
            // repository, laid inside it
            let scratch = client.host.scratch()?;
            let (protocol, pack) = client.transport_args(true, false);
            let env = [("GIT_ALLOW_PROTOCOL", OsStr::new(protocol))];
            let mirror = match &target {
                Target::Network(address) => Some(Mirror::open(&client, address).await?),
                Target::Local(_) => None,
            };
            let run = Run::Place {
                at: &at,
                scratch: scratch.path(),
                mirror: mirror.as_ref().map(Mirror::path),
            };
            let source = if let Some(mirror) = &mirror {
                let output = mirror.fetch(&client, &target.dial()?, true, &hold_pins).await?;
                if !output.status.success() {
                    return Err(hold.refuse(&output, refuse(&output, &at, &url, None)).into());
                }
                mirror.path().to_path_buf()
            } else {
                let staging = scratch.path().join("staging");
                let dial = target.dial()?;
                let args = ["clone", "--quiet", "--bare", "--no-local", &pack, "--"]
                    .map(OsStr::new)
                    .into_iter()
                    .chain([dial.as_os_str(), staging.as_os_str()]);
                client.create(run, &pins, args, &env, &url).await?;
                staging
            };

            // the repository laid from it unchecked out, its origin the
            // address the guest named; depth cuts history, never the labels,
            // which git's implied --single-branch would
            target::hold_rewrites(source.as_os_str(), &listing, false)?;
            let depth = options.depth.map(|depth| depth.to_string());
            let mut args = ["clone", "--quiet", "--no-checkout", "--no-local", pack.as_str()]
                .map(OsStr::new)
                .to_vec();
            if let Some(depth) = depth.as_deref() {
                args.extend(["--depth", depth, "--no-single-branch"].map(OsStr::new));
            }
            args.extend([OsStr::new("--"), source.as_os_str(), OsStr::new(".")]);
            client.create(run, &pins, args, &env, &url).await?;
            let origin = origin_url(&at, &url)?;
            let args = [OsStr::new("config"), OsStr::new("remote.origin.url"), &origin];
            client.create(run, &pins, args, &[], &url).await?;

            // the checkout, over a frozen copy of whatever configuration the
            // repository holds by now
            let repo = Repo::open(&client, &at, true).await?;
            repo.run(["reset", "--hard", "--quiet"], "HEAD").await?;
            Ok(())
        }
        .boxed()
    }

    fn fetch(&self, repo: Place, remote: String, grants: Arc<Grants>) -> FutureResult<()> {
        tracing::trace!("fetching {} into {}", without_user_info(&remote), repo.path().display());
        let client = self.call();
        async move {
            validate_arg(&remote)?;
            let repo = Repo::open(&client, &repo, true).await?;
            repo.check_transport_config()?;
            let targets = repo.targets(&remote, false).await?;
            let target = targets.first().ok_or_else(|| Error::NotFound(remote.clone()))?;
            let hold = Hold::new(grants);
            let hold_pins = match target {
                Target::Network(address) => hold.admit([address.to_string_lossy().as_ref()])?,
                Target::Local(_) => Vec::new(),
            };

            // a network remote's mirror filled outside the boundary first, the
            // one repository a network fetch writes to
            let mirror = match target {
                Target::Network(address) => {
                    let mirror = Mirror::open(&client, address).await?;
                    let output = mirror.fetch(&client, address, false, &hold_pins).await?;
                    if !output.status.success() {
                        return Err(hold.refuse(&output, repo.refuse(&output, &remote)).into());
                    }
                    Some(mirror)
                }
                Target::Local(_) => None,
            };

            // every branch into the remote's own namespace, by the address
            // resolved or from the mirror
            let source = match &mirror {
                Some(mirror) => mirror.path().as_os_str().to_owned(),
                None => target.dial()?,
            };
            target::hold_rewrites(source.as_os_str(), &repo.listing, false)?;
            let (protocol, pack) = client.transport_args(true, false);
            let refspec = format!("+refs/heads/*:refs/remotes/{remote}/*");
            let args = ["fetch", "--quiet", &pack, "--"]
                .map(OsStr::new)
                .into_iter()
                .chain([source.as_os_str(), OsStr::new(&refspec)]);
            let env = [("GIT_ALLOW_PROTOCOL", OsStr::new(protocol))];
            let output = repo.exec_reading(mirror.as_ref().map(Mirror::path), args, &env).await?;
            if !output.status.success() {
                return Err(hold.refuse(&output, repo.refuse(&output, &remote)).into());
            }
            Ok(())
        }
        .boxed()
    }

    fn label(
        &self, repo: Place, name: String, revision: String, when: Option<Precondition>,
    ) -> FutureResult<Result<(), Conflict>> {
        tracing::trace!("labelling {revision} as {name} in {}", repo.path().display());
        let client = self.call();
        async move {
            validate_arg(&name)?;
            validate_arg(&revision)?;
            let repo = Repo::open(&client, &repo, true).await?;
            let head = repo.rev_parse(&revision).await?;
            if let Some(when) = when {
                return repo.label_while(&name, &head, &when).await;
            }
            repo.detach_from(&name).await?;
            repo.run(["branch", "-f", "--", &name, &head], &revision).await?;
            Ok(Ok(()))
        }
        .boxed()
    }

    fn labelled(&self, repo: Place, name: String) -> FutureResult<String> {
        tracing::trace!("reading the label {name} in {}", repo.path().display());
        let client = self.call();
        async move {
            validate_arg(&name)?;
            client.hold(&repo, false).await?;
            let full = format!("refs/heads/{name}");
            Ok(client.read_ref(&repo, &full).await?.ok_or(Error::NotFound(name))?)
        }
        .boxed()
    }

    fn fetched(&self, repo: Place, remote: String, name: String) -> FutureResult<String> {
        let shown = without_user_info(&remote);
        tracing::trace!("reading {shown}'s label {name} in {}", repo.path().display());
        let client = self.call();
        async move {
            validate_arg(&remote)?;
            validate_arg(&name)?;
            client.hold(&repo, false).await?;
            let full = format!("refs/remotes/{remote}/{name}");
            if let Some(commit) = client.read_ref(&repo, &full).await? {
                return Ok(commit);
            }
            let missing = if client.has_remote(&repo, &remote).await? { name } else { remote };
            Err(Error::NotFound(missing).into())
        }
        .boxed()
    }

    fn push(
        &self, repo: Place, remote: String, label: String, grants: Arc<Grants>,
    ) -> FutureResult<()> {
        let shown = without_user_info(&remote);
        tracing::trace!("pushing {label} to {shown} from {}", repo.path().display());
        let client = self.call();
        async move {
            validate_arg(&remote)?;
            validate_arg(&label)?;
            let repo = Repo::open(&client, &repo, true).await?;
            repo.check_transport_config()?;
            let targets = repo.targets(&remote, true).await?;
            if targets.is_empty() {
                return Err(Error::NotFound(remote).into());
            }
            let full = format!("refs/heads/{label}");
            let commit = client.read_ref(repo.at, &full).await?;
            let commit = commit.ok_or_else(|| Error::NotFound(label.clone()))?;

            // the label's commit to each address in turn, the first refusal
            // ending the push: a local repository inside the boundary, and a
            // network remote from a staging filled from the place, outside it
            let refspec = format!("{commit}:{full}");
            let hold = Hold::new(grants);
            let network: Vec<String> = targets
                .iter()
                .filter_map(|target| match target {
                    Target::Network(address) => Some(address.to_string_lossy().into_owned()),
                    Target::Local(_) => None,
                })
                .collect();
            let hold_pins = if network.is_empty() {
                Vec::new()
            } else {
                hold.admit(network.iter().map(String::as_str))?
            };
            for target in &targets {
                let output = match target {
                    Target::Local(_) => {
                        let dial = target.dial()?;
                        let (protocol, pack) = client.transport_args(true, true);
                        let args = ["push", "--quiet", &pack, "--"]
                            .map(OsStr::new)
                            .into_iter()
                            .chain([dial.as_os_str(), OsStr::new(&refspec)]);
                        repo.exec(args, &[("GIT_ALLOW_PROTOCOL", OsStr::new(protocol))]).await?
                    }
                    Target::Network(address) => {
                        let mirror = Mirror::open(&client, address).await?;
                        let staging = Staging::lay(&client, &mirror).await?;
                        repo.stage(&staging, &commit).await?;
                        staging.push(&client, address, &full, &hold_pins).await?
                    }
                };
                if !output.status.success() {
                    let fallback = repo.refuse_push(&output, &remote, &label);
                    return Err(hold.refuse(&output, fallback).into());
                }
            }

            // the remote's label as the push left it, which a push by address
            // does not record
            let tracking = format!("refs/remotes/{remote}/{label}");
            repo.run(["update-ref", &tracking, &commit], &label).await?;
            Ok(())
        }
        .boxed()
    }
}

impl Client {
    // A revision naming an index path reads the index, which starts any
    // file-system monitor the repository names, so the forced pins apply.
    // The one process prints the repository's directories ahead of the
    // commit, so the commit is read back only once they are held.
    async fn rev_parse(&self, at: &Place, revision: &str) -> Result<String> {
        validate_arg(revision)?;
        let spec = format!("{revision}^{{commit}}");
        let pins = Pins::forced();
        let mut args: Vec<&OsStr> = pins.args().collect();
        args.extend(["rev-parse", "--absolute-git-dir", "--git-common-dir"].map(OsStr::new));
        args.extend(REV_PARSE[1..].iter().map(OsStr::new));
        args.push(OsStr::new(&spec));
        let mut output = self.git(Some(at), args, &[]).await?;
        let lines: Vec<_> =
            output.stdout.split(|&byte| byte == b'\n').map(<[u8]>::to_vec).collect();
        if let [gitdir, common, rest @ ..] = lines.as_slice() {
            let (gitdir, common) = dirs(gitdir, common);
            at.locate(&gitdir, false)?;
            at.locate(&common, false)?;
            output.stdout = rest.join(&b'\n');
        }
        commit_of(&output, revision)
    }

    // The repository at `at` held to the guest's mounts before anything of
    // it is read: its gitdir and the common directory it shares each beneath
    // a mount the guest holds, a writable one where the operation writes.
    // The gitdir and the common directory, located.
    async fn hold(&self, at: &Place, write: bool) -> Result<(Place, Place)> {
        let (gitdir, common) = self.git_dirs(at, "HEAD").await?;
        Ok((at.locate(&gitdir, write)?, at.locate(&common, write)?))
    }

    // The commit the ref at `full` holds, read by its exact path, which
    // `--verify` takes as a name and never as revision syntax: a tag or a
    // remote's branch of the same spelling, which a bare name resolves to
    // first, is never it, and nor is the commit a `~`, `^`, or `@{}` in the
    // name would walk to; a branch holds a commit, so there is nothing to
    // peel. None for a ref the repository lacks. Reading a ref runs no
    // program, so it needs no pins.
    async fn read_ref(&self, at: &Place, full: &str) -> Result<Option<String>> {
        let args = ["show-ref", "--verify", "--hash", "--", full];
        let output = self.git(Some(at), args, &[]).await?;
        if output.status.success() {
            return Ok(Some(output.text().trim().to_owned()));
        }
        if refusal::classify(&output.stderr) == Class::NotARepository {
            return Err(Error::NotARepository.into());
        }
        Ok(None)
    }

    async fn has_remote(&self, at: &Place, remote: &str) -> Result<bool> {
        let output = self.git(Some(at), ["remote", "get-url", "--", remote], &[]).await?;
        Ok(output.status.success())
    }

    // The URL an address reaches as the host's configuration rewrites it
    // (`url.<base>.insteadOf`), for the transport rule; the address as given
    // where git rewrites nothing.
    async fn expand_url(&self, at: &Place, address: &str) -> OsString {
        let output = self.git(Some(at), ["ls-remote", "--get-url", "--", address], &[]).await;
        match output {
            Ok(output) if output.status.success() => {
                let url = output.stdout.strip_suffix(b"\n").unwrap_or(&output.stdout);
                OsStr::from_bytes(url).to_owned()
            }
            _ => OsString::from(address),
        }
    }

    // The gitdir git addresses the repository at `at` through, and the
    // common directory it shares, both absolute.
    async fn git_dirs(&self, at: &Place, missing: &str) -> Result<(PathBuf, PathBuf)> {
        let args = ["rev-parse", "--absolute-git-dir", "--git-common-dir"];
        let output = self.git(Some(at), args, &[]).await?;
        if !output.status.success() {
            return Err(refuse(&output, at, missing, None).into());
        }
        let mut lines = output.stdout.split(|&byte| byte == b'\n');
        Ok(dirs(lines.next().unwrap_or_default(), lines.next().unwrap_or_default()))
    }

    // The configuration a repository is laid at `at` under, read from the
    // host's alone, since the place holds no repository yet. A working copy
    // this client laid there before is forgotten first, so the place is
    // addressed as itself rather than through a gitdir no longer its own.
    async fn laying(&self, at: &Place) -> Result<Listing> {
        self.forget(at);
        Listing::read(self, at).await
    }

    // Run one step of laying a repository at the place `run` holds git to,
    // under `pins`, held to success, else the typed refusal with `missing`
    // naming what the repository lacks. The work tree is git's to lay.
    async fn create<I, S>(
        &self, run: Run<'_>, pins: &Pins, args: I, env: &[(&str, &OsStr)], missing: &str,
    ) -> Result<()>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        let at = run.place().context("a repository is laid at a place")?;
        let mut full: Vec<OsString> = pins.args().map(OsStr::to_owned).collect();
        full.extend(args.into_iter().map(|arg| arg.as_ref().to_owned()));
        let env: Vec<_> = pins.env().chain(env.iter().copied()).collect();
        let output = self.run(run, full, &env).await?;
        if output.status.success() {
            Ok(())
        } else {
            Err(refuse(&output, at, missing, None).into())
        }
    }
}

// `rev-parse` held to one revision, never an option, whatever it names.
const REV_PARSE: [&str; 4] = ["rev-parse", "--verify", "--quiet", "--end-of-options"];

// What a read runs under: a guest's path is a literal pathspec, never a
// pattern, and no replacement ref stands in for an object the commit holds.
const READING: [(&str, &str); 2] =
    [("GIT_LITERAL_PATHSPECS", "1"), ("GIT_NO_REPLACE_OBJECTS", "1")];

// A git before 2.42 lets a repository's `core.useReplaceRefs` override
// `GIT_NO_REPLACE_OBJECTS`. Command-line configuration outranks the
// repository's on every git, so a read sets this too.
const NO_REPLACE: [&str; 2] = ["-c", "core.useReplaceRefs=false"];

// The gitdir and common directory `--absolute-git-dir --git-common-dir`
// printed: the gitdir absolute; the common absolute, worktree-relative as
// `.git` where it is the gitdir itself, or relative to the gitdir where a
// `commondir` file names one.
fn dirs(gitdir: &[u8], common: &[u8]) -> (PathBuf, PathBuf) {
    let gitdir = PathBuf::from(OsStr::from_bytes(gitdir));
    let common = PathBuf::from(OsStr::from_bytes(common));
    let common = if common.is_absolute() {
        common
    } else if common.as_os_str().is_empty()
        || matches!(&common, p if p == Path::new(".") || p == Path::new(".git"))
    {
        gitdir.clone()
    } else {
        gitdir.join(common)
    };
    (gitdir, common)
}

// The URL a clone records for its origin: the guest's own spelling of a URL,
// and a plain path made absolute against the place, as git records one.
fn origin_url(at: &Place, url: &str) -> Result<OsString> {
    if url.contains("://") || !Address::parse(url).is_local() {
        return Ok(OsString::from(url));
    }
    let joined = at.path().join(url);
    Ok(path::absolute(&joined)
        .with_context(|| format!("resolving {}", joined.display()))?
        .into_os_string())
}

// The commit `REV_PARSE` printed for `revision`. `--quiet` leaves an unknown
// revision unsaid, so a failure is `not-found` unless git names a missing
// repository.
fn commit_of(output: &Output, revision: &str) -> Result<String> {
    if output.status.success() {
        return Ok(output.text().trim().to_owned());
    }
    Err(match refusal::classify(&output.stderr) {
        Class::NotARepository => Error::NotARepository,
        _ => Error::NotFound(revision.to_owned()),
    }
    .into())
}

// One repository under one operation's host-policy pins: every command git
// runs for it reads the pins first and the configuration they were built
// from after, frozen, so the repository's own configuration cannot choose a
// program, whatever a guest writes to it while the operation runs.
struct Repo<'a> {
    client: &'a Client,
    at: &'a Place,
    gitdir: Place,
    listing: Listing,
    pins: Pins,
    frozen: Frozen,
    scratch: TempDir,
}

impl<'a> Repo<'a> {
    // Open the repository at `at` for an operation that writes to it where
    // `write`, held to the guest's mounts first.
    async fn open(client: &'a Client, at: &'a Place, write: bool) -> Result<Self> {
        let (gitdir, common) = client.hold(at, write).await?;
        let listing = Listing::read(client, at).await?;
        let scratch = client.host.scratch()?;
        let frozen = Frozen::lay(&common, &listing, scratch.path())?;
        let pins = Pins::build(&listing);
        Ok(Self {
            client,
            at,
            gitdir,
            listing,
            pins,
            frozen,
            scratch,
        })
    }

    // The operation's own directory, beside the guest's mounts, for what it
    // stages.
    fn scratch(&self) -> &Path {
        self.scratch.path()
    }

    // Run git for the repository over the frozen copy and read what it said,
    // whatever its exit.
    async fn exec<I, S>(&self, args: I, env: &[(&str, &OsStr)]) -> Result<Output>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        self.exec_reading(None, args, env).await
    }

    // `exec`, reading `mirror` too where one is named: the one repository
    // outside the guest's mounts a process for it reads.
    async fn exec_reading<I, S>(
        &self, mirror: Option<&Path>, args: I, env: &[(&str, &OsStr)],
    ) -> Result<Output>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        let command = self.command(mirror, args, &self.frozen_env(env))?;
        self.client.exec(command).await
    }

    // Run git for the repository over its own common directory: only for a
    // command that records or finds that directory by its path, and neither
    // checks out a file nor reaches a remote.
    async fn exec_unfrozen<I, S>(&self, args: I, env: &[(&str, &OsStr)]) -> Result<Output>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        let command = self.command(None, args, env)?;
        self.client.exec(command).await
    }

    fn frozen_env<'e>(&'e self, env: &[(&'e str, &'e OsStr)]) -> Vec<(&'e str, &'e OsStr)> {
        let frozen = ("GIT_COMMON_DIR", self.frozen.path().as_os_str());
        env.iter().copied().chain([frozen]).collect()
    }

    // The work tree is the place itself, since a `core.worktree` the
    // repository set would point git at any directory on the host, and the
    // pins lead the arguments.
    fn command<I, S>(
        &self, mirror: Option<&Path>, args: I, env: &[(&str, &OsStr)],
    ) -> Result<Command>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        let mut full = vec![OsString::from("--work-tree=.")];
        full.extend(self.pins.args().map(OsStr::to_owned));
        full.extend(args.into_iter().map(|arg| arg.as_ref().to_owned()));
        let env: Vec<_> = self.pins.env().chain(env.iter().copied()).collect();
        let run = Run::Place {
            at: self.at,
            scratch: self.scratch(),
            mirror,
        };
        self.client.command(run, full, &env)
    }

    // Fill `staging` with `commit`: an upload-pack held to the guest's
    // mounts serves the repository's gitdir over the frozen copy, through a
    // pipe, to the staging's fetch outside the boundary, so neither side
    // reads what the other owns. It serves whatever object it is asked for,
    // since the label may have moved since it was read.
    async fn stage(&self, staging: &Staging, commit: &str) -> Result<()> {
        let (from_pack, to_fetch) = io::pipe().context("opening a pipe")?;
        let (from_fetch, to_pack) = io::pipe().context("opening a pipe")?;
        let gitdir = path::absolute(self.gitdir.path())
            .with_context(|| format!("resolving {}", self.gitdir.path().display()))?;
        let args = [
            OsStr::new("-c"),
            OsStr::new("uploadpack.allowAnySHA1InWant=true"),
            OsStr::new("upload-pack"),
            OsStr::new("--strict"),
            gitdir.as_os_str(),
        ];
        let mut serve = self.command(None, args, &self.frozen_env(&[]))?;
        serve.stdin(from_fetch).stdout(to_fetch);
        let fill = staging.fill(self.client, commit, [from_pack.into(), to_pack.into()])?;

        let (served, filled) = tokio::join!(self.client.exec(serve), self.client.exec(fill));
        let (served, filled) = (served?, filled?);
        if filled.status.success() {
            return Ok(());
        }
        let said = [filled.stderr.trim(), served.stderr.trim()].join("\n");
        let message = format!("{}: cannot stage {commit}: {}", self.display_path(), said.trim());
        Err(Error::Other(message).into())
    }

    // Run git for the repository and hold it to success, else the typed
    // refusal with `missing` naming what the repository lacks.
    async fn run<I, S>(&self, args: I, missing: &str) -> Result<Output>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<OsStr>,
    {
        let output = self.exec(args, &[]).await?;
        if output.status.success() { Ok(output) } else { Err(self.refuse(&output, missing).into()) }
    }

    fn refuse(&self, output: &Output, missing: &str) -> Error {
        refuse(output, self.at, missing, None)
    }

    // The typed refusal for a failed push: `diverged` over `label` where the
    // remote's branch has moved past it; `not-found` naming the label where
    // no refspec names it, the one thing a push can lack, else the remote.
    fn refuse_push(&self, output: &Output, remote: &str, label: &str) -> Error {
        let missing = if output.stderr.contains("src refspec") { label } else { remote };
        refuse(output, self.at, missing, Some(label))
    }

    async fn rev_parse(&self, revision: &str) -> Result<String> {
        self.rev_parse_under(revision, &[], &[]).await
    }

    // `rev_parse` with `config` leading the subcommand and `env` set.
    async fn rev_parse_under(
        &self, revision: &str, config: &[&str], env: &[(&str, &OsStr)],
    ) -> Result<String> {
        validate_arg(revision)?;
        let spec = format!("{revision}^{{commit}}");
        let args = config.iter().copied().chain(REV_PARSE).chain([spec.as_str()]);
        let output = self.exec(args, env).await?;
        commit_of(&output, revision)
    }

    // What `revision` holds at `path`, none where it holds nothing there.
    // Every process runs under `READING` and `NO_REPLACE`. A link leading to
    // the path is never followed. Plain `cat-file` runs no filter or textconv
    // and applies no attribute or end-of-line setting, whatever the
    // configuration says.
    async fn entry(&self, revision: &str, path: &str, limit: u64) -> Result<Option<Entry>> {
        let env = READING.map(|(key, value)| (key, OsStr::new(value)));
        let commit = self.rev_parse_under(revision, &NO_REPLACE, &env).await?;
        let ls_tree = ["ls-tree", "-z", "--long", "--full-tree", &commit, "--", path];
        let output = self.exec(NO_REPLACE.into_iter().chain(ls_tree), &env).await?;
        if !output.status.success() {
            return Err(self.refuse(&output, &commit).into());
        }
        match listed(&output.stdout, path)? {
            None => Ok(None),
            Some(Listed::Other) => Ok(Some(Entry::Other)),
            Some(Listed::File { size, .. }) if size > limit => {
                let message = format!("`{path}` is {size} bytes, over the limit of {limit}");
                Err(Error::Invalid(message).into())
            }
            Some(Listed::File { object, .. }) => {
                Ok(Some(Entry::File(self.blob(&object, &env).await?)))
            }
            Some(Listed::Link { object }) => {
                let target =
                    String::from_utf8(self.blob(&object, &env).await?).map_err(|error| {
                        Error::Invalid(format!(
                            "the link at `{path}` names a target that is not UTF-8: {error}"
                        ))
                    })?;
                Ok(Some(Entry::Link(target)))
            }
        }
    }

    async fn blob(&self, object: &str, env: &[(&str, &OsStr)]) -> Result<Vec<u8>> {
        let args = NO_REPLACE.into_iter().chain(["cat-file", "blob", object]);
        let output = self.exec(args, env).await?;
        if !output.status.success() {
            return Err(self.refuse(&output, object).into());
        }
        Ok(output.stdout)
    }

    // How a transport runs — the URL it reaches, the proxy it crosses, the
    // TLS it trusts — is the host's configuration to set: a setting the
    // repository made is config no pin can put back, so a transport operation
    // refuses the repository whole rather than carry the operator's
    // credentials anywhere or over anything.
    fn check_transport_config(&self) -> Result<()> {
        if let Some(key) = self.pins.blocked_transport_key() {
            let shown = self.display_path();
            let message = format!(
                "{shown}: the repository sets {key}, and how a transport runs is the host's to set"
            );
            return Err(Error::Other(message).into());
        }
        if let Some(key) = self.pins.split_url_key() {
            let shown = self.display_path();
            let message = format!(
                "{shown}: the repository sets {key} across lines, which git would dial whole"
            );
            return Err(Error::Other(message).into());
        }
        Ok(())
    }

    // What a fetch or a push to `remote` dials, every address resolved and
    // held before any is dialled: the first URL the repository records for
    // a fetch, and every push URL for a push, each as the host's
    // configuration expands it. A repository with transport settings of its
    // own was refused before this, so the expansion is the host's alone. A
    // name the repository records no remote for, an address included, is
    // `not-found`.
    async fn targets(&self, remote: &str, push: bool) -> Result<Vec<Target>> {
        let mut args = vec!["remote", "get-url"];
        if push {
            args.extend(["--push", "--all"]);
        }
        args.extend(["--", remote]);
        let output = self.exec(args, &[]).await?;
        if !output.status.success() {
            return Err(Error::NotFound(remote.to_owned()).into());
        }
        let mut targets = Vec::new();
        for address in output.stdout.split(|&byte| byte == b'\n').filter(|line| !line.is_empty()) {
            let address = OsStr::from_bytes(address);
            let target = Target::resolve(self.client, self.at, address, remote, push).await?;
            target.hold_rewrites(&self.listing, push)?;
            targets.push(target);
        }
        if targets.is_empty() {
            return Err(Error::NotFound(remote.to_owned()).into());
        }
        Ok(targets)
    }

    async fn status(&self) -> Result<Vec<Change>> {
        let args = ["status", "--porcelain", "-z", "--no-renames", "--untracked-files=all"];
        let output = self.run(args, "HEAD").await?;
        Ok(pending(&output.text()))
    }

    // `--is-ancestor` answers by exit status alone, 1 writing nothing, so
    // the status is read rather than the stderr.
    async fn is_ancestor(&self, ancestor: &str, descendant: &str) -> Result<bool> {
        let args = ["merge-base", "--is-ancestor", ancestor, descendant];
        let output = self.exec(args, &[]).await?;
        match output.status.code() {
            Some(0) => Ok(true),
            Some(1) => Ok(false),
            _ => Err(self.refuse(&output, descendant).into()),
        }
    }

    // Start merging `head`, held before its commit so the index is the
    // backend's to settle by policy rather than git's attributes. False
    // where there was nothing to merge: an ancestor, which git reports clean
    // without starting one. A merge that never started is the refusal git
    // gave, naming `revision`. One cut off by the call's limits is unwound
    // before its error returns.
    async fn begin_merge(&self, head: &str, revision: &str) -> Result<bool> {
        let args = ["merge", "--no-ff", "--no-commit", "--", head];
        let begun = async { anyhow::Ok((self.exec(args, &[]).await?, self.merging().await?)) };
        let (output, merging) = match begun.await {
            Ok(begun) => begun,
            Err(error) => {
                self.abort().await;
                return Err(error);
            }
        };
        if merging {
            return Ok(true);
        }
        if output.status.success() {
            return Ok(false);
        }
        Err(self.refuse(&output, revision).into())
    }

    // Settle the merge in progress by `policy` and commit it as `message`,
    // or unwind it: the paths no rule resolved come back as data and a step
    // that fails as its error, the working copy on its head either way, so
    // nothing of a failed merge stays for a later commit to finish.
    async fn seal_merge(&self, policy: &[Rule], message: &str) -> Result<Merged> {
        let merged = self.commit_merge(policy, message).await;
        if !matches!(merged, Ok(Merged { commit: Some(_), .. })) {
            self.abort().await;
        }
        merged
    }

    // The merge in progress resolved by `policy` and committed as `message`,
    // or the paths no rule resolved and no commit. The message goes on the
    // command line, never read from `MERGE_MSG`: that carries the
    // `# Conflicts:` hint git appends to a merge it left in conflict, and
    // stripping it would strip the message's own `#` lines too, to nothing
    // where it has no others.
    async fn commit_merge(&self, policy: &[Rule], message: &str) -> Result<Merged> {
        if let Resolution::Unresolved(conflicts) = self.resolve(policy).await? {
            return Ok(Merged {
                commit: None,
                conflicts,
            });
        }
        self.run(["commit", "--quiet", "-m", message], "HEAD").await?;
        Ok(Merged {
            commit: Some(self.rev_parse("HEAD").await?),
            conflicts: Vec::new(),
        })
    }

    // Whether a merge is in progress: a clean `--no-commit` merge and a
    // conflicted one both leave `MERGE_HEAD`, an ancestor leaves none.
    async fn merging(&self) -> Result<bool> {
        let args = ["rev-parse", "--verify", "--quiet", "--end-of-options", "MERGE_HEAD"];
        Ok(self.exec(args, &[]).await?.status.success())
    }

    // Best-effort unwind of a merge git left in progress. A merge killed
    // before it recorded `MERGE_HEAD` leaves `merge --abort` nothing to
    // abort. `merge` only begins on a working copy it found with nothing
    // pending, so dropping every change undoes what the merge wrote.
    async fn abort(&self) {
        if self.unwind(&["merge", "--abort"]).await {
            return;
        }
        if self.unwind(&["reset", "--hard", "--quiet"]).await {
            self.unwind(&["clean", "-d", "--force", "--quiet"]).await;
        }
    }

    async fn unwind(&self, args: &[&str]) -> bool {
        let Ok(command) = self.command(None, args, &self.frozen_env(&[])) else {
            return false;
        };
        let unwound = self.client.exec_unwinding(command).await;
        unwound.is_ok_and(|output| output.status.success())
    }

    // Detach HEAD when the repository is on the branch `name`, so the branch
    // can move without dragging the working copy: a label is a branch, which
    // `branch -f` refuses to force while it is checked out, and the working
    // copy sits on its sealed commit either way. Whether it detached. An
    // unborn branch cannot be detached and is refused.
    async fn detach_from(&self, name: &str) -> Result<bool> {
        let head = self.exec(["symbolic-ref", "--quiet", "HEAD"], &[]).await?;
        if head.text().trim() != format!("refs/heads/{name}") {
            return Ok(false);
        }
        if self.exec(["checkout", "--quiet", "--detach"], &[]).await?.status.success() {
            return Ok(true);
        }
        Err(Error::Other(format!("cannot label the branch {name} the repository is on")).into())
    }

    // Move the branch `name` to `head` while `when` holds over it. A
    // precondition that does not hold as read changes nothing. A move that
    // does not land puts the working copy back on the branch it detached
    // from.
    async fn label_while(
        &self, name: &str, head: &str, when: &Precondition,
    ) -> Result<Result<(), Conflict>> {
        let full = format!("refs/heads/{name}");
        let current = self.client.read_ref(self.at, &full).await?;
        if !when.holds(current.as_deref()) {
            return Ok(Err(Conflict { current }));
        }

        let detached = self.detach_from(name).await?;
        let moved = self.move_while(name, &full, head, current, when).await;
        if detached && !matches!(moved, Ok(Ok(()))) {
            self.reattach(&full).await?;
        }
        moved
    }

    // The move, as one `update-ref` naming the commit read as its old value,
    // which git checks under the ref's lock: a writer that lands after the
    // read fails the move, and that is the conflict over the commit it left.
    // An empty old value is git's spelling of a ref that must not exist.
    // `update-ref` would move a branch another working copy has checked out
    // under that copy's files, so that is refused first, as `branch -f`
    // refuses it.
    async fn move_while(
        &self, name: &str, full: &str, head: &str, current: Option<String>, when: &Precondition,
    ) -> Result<Result<(), Conflict>> {
        if self.checked_out(full).await? {
            let message = format!(
                "cannot label the branch {name}, which another working copy has checked out"
            );
            return Err(Error::Other(message).into());
        }

        let expected = current.unwrap_or_default();
        let output = self.exec(["update-ref", full, head, expected.as_str()], &[]).await?;
        if output.status.success() {
            return Ok(Ok(()));
        }

        let current = self.client.read_ref(self.at, full).await?;
        if when.holds(current.as_deref()) {
            return Err(self.refuse(&output, name).into());
        }
        Ok(Err(Conflict { current }))
    }

    // Whether a working copy has the branch at `full` checked out. Asked once
    // this copy stands detached from it, so any it finds is another's.
    async fn checked_out(&self, full: &str) -> Result<bool> {
        let listed = self.run(["worktree", "list", "--porcelain"], "HEAD").await?;
        let entry = format!("branch {full}");
        Ok(listed.text().lines().any(|line| line == entry))
    }

    // Put HEAD back on the branch at `full` where the branch still names the
    // commit the working copy sits on. A branch another writer moved
    // meanwhile leaves the copy detached on the commit its files hold.
    async fn reattach(&self, full: &str) -> Result<()> {
        let branch = self.client.read_ref(self.at, full).await?;
        let head = self.rev_parse("HEAD").await?;
        if branch.as_deref() == Some(head.as_str()) {
            self.run(["symbolic-ref", "HEAD", full], "HEAD").await?;
        }
        Ok(())
    }

    // Lay a detached working copy of `revision` at `at`, not yet checked out,
    // whose absolute path is the one path handed to git: a working copy is
    // laid at a path git records in the repository, which no handle can
    // stand for; the runtime laid it empty and holds it open meanwhile. git
    // records the common directory in the copy too, so this runs over the
    // repository's own.
    async fn add_worktree(&self, at: &Place, revision: &str) -> Result<()> {
        let destination = path::absolute(at.path())
            .with_context(|| format!("resolving {}", at.path().display()))?;
        let args = [
            OsStr::new("worktree"),
            OsStr::new("add"),
            OsStr::new("--no-checkout"),
            OsStr::new("--detach"),
            OsStr::new("--"),
            destination.as_os_str(),
            OsStr::new(revision),
        ];
        let output = self.exec_unfrozen(args, &[]).await?;
        if output.status.success() {
            Ok(())
        } else {
            Err(refuse(&output, at, revision, None).into())
        }
    }

    // Best-effort removal of the working copy `add_worktree` laid at `at`.
    async fn drop_worktree(&self, at: &Place) {
        let Ok(destination) = path::absolute(at.path()) else { return };
        let args = [
            OsStr::new("worktree"),
            OsStr::new("remove"),
            OsStr::new("--force"),
            OsStr::new("--"),
            destination.as_os_str(),
        ];
        let Ok(command) = self.command(None, args, &[]) else { return };
        let _ = self.client.exec_unwinding(command).await;
    }

    // Remove the working copy, pending changes with it. A copy another
    // process laid is addressed through its `.git` file: a rewritten one
    // leads `worktree remove` to a repository the copy is no working copy of,
    // which refuses rather than removes, and the copy stays for the operator.
    // git finds the main working tree, which it refuses to remove, through
    // the common directory, so this runs over the repository's own.
    async fn remove_worktree(&self) -> Result<()> {
        let output = self.exec_unfrozen(["worktree", "remove", "--force", "."], &[]).await?;
        if output.status.success() {
            Ok(())
        } else {
            Err(self.refuse(&output, &self.display_path()).into())
        }
    }

    fn display_path(&self) -> String {
        display_path(self.at)
    }
}

// A guest string git would read as an option, or the empty string it reads as
// a default, is nothing the repository knows.
fn validate_arg(value: &str) -> Result<()> {
    if value.is_empty() || value.starts_with('-') {
        return Err(Error::NotFound(value.to_owned()).into());
    }
    Ok(())
}

// The typed refusal for a failed process at `at`, which is what `exists`
// names: `missing` names what the repository lacks, and `label` the one a
// push sent, which is what a rejected push is `diverged` over; an operation
// that pushes nothing passes `None` and is never typed so, whatever git said.
fn refuse(output: &Output, at: &Place, missing: &str, label: Option<&str>) -> Error {
    let detail = output.stderr.trim().to_owned();
    match (refusal::classify(&output.stderr), label) {
        (Class::NotARepository, _) => Error::NotARepository,
        (Class::Exists, _) => Error::Exists(display_path(at)),
        (Class::NotFound, _) => Error::NotFound(missing.to_owned()),
        (Class::Denied, _) => Error::Denied(detail),
        (Class::Diverged, Some(label)) => Error::Diverged(label.to_owned()),
        (Class::Access | Class::Redirected, _) => Error::Access(detail),
        (Class::Diverged | Class::Other, None) | (Class::Other, Some(_)) => Error::Other(detail),
    }
}

fn display_path(place: &Place) -> String {
    place.path().display().to_string()
}

// One entry per `-z` record of `log --format=%H%x1f%B`: the id, then the
// message as sealed, without the newline git ends a message with.
fn entries(output: &str) -> Vec<LogEntry> {
    output
        .split('\0')
        .filter_map(|record| record.split_once('\x1f'))
        .map(|(id, message)| LogEntry {
            id: id.to_owned(),
            message: message.trim_end_matches('\n').to_owned(),
        })
        .collect()
}

// What `ls-tree --long` lists at a path.
enum Listed {
    File { object: String, size: u64 },
    Link { object: String },
    // A tree or a submodule.
    Other,
}

// The record of `ls-tree -z --long` naming `path` exactly, none where git
// listed nothing for it. Each record is `<mode> <type> <object> <size>`, a
// tab, then the path.
fn listed(output: &[u8], path: &str) -> Result<Option<Listed>> {
    let record = output.split(|&byte| byte == 0).find_map(|record| {
        let tab = record.iter().position(|&byte| byte == b'\t')?;
        (&record[tab + 1..] == path.as_bytes()).then(|| &record[..tab])
    });
    let Some(record) = record else {
        return Ok(None);
    };
    let shown = String::from_utf8_lossy(record);
    let [mode, _, object, size] = shown.split_whitespace().collect::<Vec<_>>()[..] else {
        let message = format!("unrecognised `ls-tree` record for `{path}`: {shown}");
        return Err(Error::Other(message).into());
    };
    let object = object.to_owned();
    let listed = match mode {
        "100644" | "100755" => {
            let size = size.parse().map_err(|error| {
                Error::Other(format!("`ls-tree` sized `{path}` as {size}: {error}"))
            })?;
            Listed::File { object, size }
        }
        "120000" => Listed::Link { object },
        "040000" | "160000" => Listed::Other,
        mode => {
            let message = format!("`{path}` has mode {mode}, which git does not commit");
            return Err(Error::Other(message).into());
        }
    };
    Ok(Some(listed))
}

// One change per path from `status --porcelain -z`, the index and tree
// columns read together. A path listed twice — deleted from the index and
// back on disk untracked — differs from its head, so it is modified.
fn pending(porcelain: &str) -> Vec<Change> {
    let mut changes: BTreeMap<String, ChangeKind> = BTreeMap::new();
    for entry in porcelain.split('\0').filter(|entry| entry.len() > 3) {
        let (code, path) = entry.split_at(3);
        let mut columns = code.chars();
        let (index, tree) = (columns.next().unwrap_or(' '), columns.next().unwrap_or(' '));
        let Some(kind) = kind(index, tree) else {
            continue;
        };
        let kind = match changes.get(path) {
            Some(previous) if *previous != kind => ChangeKind::Modified,
            _ => kind,
        };
        changes.insert(path.to_owned(), kind);
    }
    changes.into_iter().map(|(path, kind)| Change { path, kind }).collect()
}

// Added then deleted before any commit is nothing the head lacks or holds
// differently.
const fn kind(index: char, tree: char) -> Option<ChangeKind> {
    match (index, tree) {
        ('A', 'D') => None,
        ('?', '?') | ('A', _) => Some(ChangeKind::Added),
        (_, 'D') | ('D', _) => Some(ChangeKind::Deleted),
        _ => Some(ChangeKind::Modified),
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::OsStr;
    use std::path::Path;

    use super::dirs;

    #[test]
    fn dirs_relative_commondir_joins_gitdir() {
        let gitdir = b"/work/tree/.git/worktrees/wt";
        let named = b"../..";
        let (gitdir, common) = dirs(gitdir, named);
        assert_eq!(gitdir, Path::new("/work/tree/.git/worktrees/wt"));
        assert_eq!(common, Path::new("/work/tree/.git/worktrees/wt/../.."));
    }

    #[test]
    fn dirs_dot_commondir_is_gitdir() {
        let gitdir = b"/repo/.git";
        let (resolved, common) = dirs(gitdir, b".");
        assert_eq!(resolved, Path::new("/repo/.git"));
        assert_eq!(common, resolved);
    }

    #[test]
    fn dirs_worktree_relative_git_is_gitdir() {
        let gitdir = b"/repo/.git";
        let (resolved, common) = dirs(gitdir, b".git");
        assert_eq!(resolved, Path::new("/repo/.git"));
        assert_eq!(common, resolved);
    }

    #[test]
    fn dirs_absolute_commondir_unchanged() {
        let gitdir = b"/wt/.git";
        let shared = b"/shared/.git";
        let (gitdir, common) = dirs(gitdir, shared);
        assert_eq!(gitdir, Path::new("/wt/.git"));
        assert_eq!(common, Path::new("/shared/.git"));
    }

    #[test]
    fn dirs_empty_commondir_is_gitdir() {
        let gitdir = OsStr::new("/only/.git");
        let (_, common) = dirs(gitdir.as_encoded_bytes(), b"");
        assert_eq!(common, Path::new("/only/.git"));
    }
}
