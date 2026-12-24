# Omnia Git

Git backend for the `omnia:vcs` interface ([`omnia-wasi-vcs`](https://github.com/augentic/omnia/tree/main/crates/wasi-vcs)): every operation runs the operator's own `git` binary in the directory the runtime opened for the guest's location, held by the kernel to the guest's mounts. The child enters that open handle before it executes (`fchdir`), so git works where the runtime resolved the location and never walks a path a guest could redirect meanwhile; the one path git is handed is a working copy's destination for `worktree add`, which git records in the repository. A working copy the backend laid is addressed through the gitdir `add` read back (`--git-dir`), never through the `.git` file at its root, which a guest lent the copy can rewrite.

> **Warning — Pre-release, pre-hardening software.** `omnia-git` is under active development, and it has not yet been hardened or independently audited for security. Its [trust model](#trust) is what the backend is designed to hold, not a proven boundary around a hostile repository or guest. Expect breaking changes before `1.0`.
>
> Report a vulnerability privately, as the [security policy](https://github.com/augentic/.github/blob/main/SECURITY.md) describes. Until `1.0`, a confirmed vulnerability is tracked as a public `security` issue and fixed on `main`, with no published advisories, CVEs, or backports.

## Operations

| Interface | Operation | What runs |
| --------- | --------- | --------- |
| `store` | `resolve` | `rev-parse --verify --end-of-options <revision>^{commit}` |
| `store` | `descends` | `merge-base --is-ancestor <ancestor> <descendant>`, both resolved first and either unknown `not-found`; read by exit status, 0 true and 1 false |
| `store` | `head` | `rev-parse --verify HEAD^{commit}`; an unborn branch is `not-found` |
| `store` | `commit` | `status --porcelain`, then `add -A` and `commit -m`; nothing pending answers no commit |
| `store` | `merge` | `status --porcelain`, refusing pending changes as `pending`, then `merge --no-ff --no-commit`, the policy applied from the three commits, then `commit -m`, so the commit carries the message as given, never the `# Conflicts:` hint git wrote to `MERGE_MSG`; a conflict no rule resolves is read back and the merge aborted |
| `store` | `log` | `log --first-parent -z --format=%H%x1f%B <base>..<revision>`, both resolved first; newest first, the base left out, a merge one entry |
| `workspace` | `init` | `init` in the place; a repository already there is `exists` |
| `workspace` | `add` | `worktree add --no-checkout --detach -- <at> <revision>` in the repository, `<at>` the destination's absolute path; then `rev-parse --absolute-git-dir` in the copy, the gitdir every later operation at the copy runs under as `--git-dir`; then `reset --hard` in the copy, which checks it out. A copy whose checkout fails is removed |
| `workspace` | `remove` | `worktree remove --force .` in the working copy; pending changes go with it, and the copy's gitdir is forgotten |
| `workspace` | `read` | `ls-tree -z --long --full-tree <commit> -- <path>`, the revision resolved first and unknown `not-found`. Every process runs under `GIT_LITERAL_PATHSPECS=1`, `GIT_NO_REPLACE_OBJECTS=1` and `-c core.useReplaceRefs=false`, so the path is never an option, a revision, or a pattern, and no replacement ref stands in for what the commit holds; no entry answers none, a tree or a submodule `other`. A file or a link's target is then `cat-file blob <object>`, which applies no filter, textconv, attribute, or end-of-line setting, so a file reads as committed. A file over the caller's limit is `invalid` before its bytes are read |
| `workspace` | `pending` | `status --porcelain -z --no-renames --untracked-files=all`, each path once |
| `transport` | `clone` | A network URL fills its [mirror](#trust): `fetch --prune -- <url> +refs/heads/*:refs/heads/* +refs/tags/*:refs/tags/*`, then `ls-remote --symref -- <url> HEAD` for the mirror's `HEAD`. A local address is copied whole into the operation's own directory (`clone --bare --no-local`). Then `clone --no-checkout --no-local [--depth <n> --no-single-branch] -- <mirror or copy> .` in the place, `remote.origin.url` set to the URL the guest named (a plain path made absolute), and `reset --hard`. A place holding anything is `exists` before anything is fetched, and a depth cuts history, never the labels |
| `transport` | `fetch` | The remote's first URL; a network URL fills its mirror as `clone` does, `HEAD` aside. Then `fetch -- <mirror or address> +refs/heads/*:refs/remotes/<remote>/*` in the place |
| `transport` | `label` | `branch -f -- <name> <revision>`, the working copy detached onto its commit first when it sits on that branch. With a precondition, the branch is read first and a precondition that does not hold is the conflict over what it read. A branch another working copy has checked out (`worktree list --porcelain`) is refused, as `branch -f` refuses it. Then `update-ref refs/heads/<name> <commit> <read>`, the read empty for an absent branch, which git checks under the ref's lock; a move that fails because the branch changed meanwhile is the conflict over the commit it found, and a working copy detached for the move is put back on the branch where the branch still names its commit |
| `transport` | `labelled` | `show-ref --verify --hash -- refs/heads/<name>`: the branch alone by its exact ref path, never the tag or remote-tracking ref a bare name resolves to first, nor the commit a `~`, `^`, or `@{}` in the name would walk to; a branch the repository lacks is `not-found` naming it |
| `transport` | `fetched` | `show-ref --verify --hash -- refs/remotes/<remote>/<name>`: the remote-tracking ref alone by its exact ref path, as `labelled` reads the branch; a remote the repository has none of (`remote get-url`) is `not-found` naming the remote, a label it has not fetched `not-found` naming the label |
| `transport` | `push` | Every URL `remote get-url --push --all` gives, each held before any is dialled, then each in turn, the first refusal ending the push. A local address takes `push -- <address> <commit>:refs/heads/<label>`. A network URL takes the commit from the place into a staging that borrows the URL's mirror (`upload-pack --strict` at the place serving `fetch fd::3,4` in the staging), which pushes it as `refs/heads/<label>`. Never forced; a rejection the remote's branch has moved past (`non-fast-forward`, `fetch first`, `stale info`) is `diverged` naming the label. `update-ref refs/remotes/<remote>/<label>` then records what the push left |

A transport resolves the remote by the URLs the repository records for it, so a remote it records none of is `not-found` naming the remote.

A merge is held before its commit, and the policy is the backend's to apply rather than git's: every path both sides changed since their common ancestor that a rule matches is resolved from the commits themselves, byte for byte — `ours` the working copy's side, `theirs` the merged-in side, `union` both sides' lines each once through `merge-file` over files in the operation's own directory — and staged over whatever git's own attributes made of it, so a repository's `.gitattributes` or `info/attributes` never decides a path the policy names; a path one side alone changed is git's clean merge, whatever rule names it. A rename one side made is followed as git follows it — the other side's change to the old path is a change to the new — and each name is ruled on its own, so a rule over both keeps one side whole. A `union` over a path git cannot merge as lines, a binary, fails the merge rather than seal a guess. A conflict no rule matched abandons the merge: the paths come back as data, `merge --abort` puts the working copy on its head, and nothing of a failed merge stays in progress for a later commit to finish. Nothing of a policy touches the working tree but the resolved paths, so it never shows up in `pending`.

What git reports is read into the typed `omnia:vcs` error — `not-a-repository` (a place holding no repository), `exists`, `not-found`, `denied` (a remote that refuses the caller or wants credentials, or a repository or address outside the guest's mounts), `access` (a remote that cannot be reached), `diverged` (a push alone) — and anything else reaches the guest as `other` with git's own words. A location that does not exist is the runtime's refusal, as `not-a-repository`, before any git runs.

Every call is held to the [provider contract's bound](https://github.com/augentic/omnia/blob/main/docs/reference/provider-contract.md#bound-every-call). A call that runs past `GIT_TIMEOUT_SECS` is `access`, which a guest sees as `unavailable`, and a git process that writes more than `GIT_MAX_OUTPUT_BYTES` to a stream fails its call `invalid`. Each names its setting. Either way the process running is stopped with every process it started, and a merge cut off midway is still aborted.

## Trust

A lent repository is the guest's to write, so its configuration is not the operator's: `.git/config`, `.git/hooks`, and `.gitattributes` are files a guest may have laid, and git reads them by default. Every operation is held to the guest's mounts and to host policy instead:

- **The kernel boundary.** Every git the backend runs for a place runs under the boundary [`omnia-sandbox`](https://github.com/augentic/omnia-backends/tree/main/crates/sandbox#a-bounded-process) holds it to.
  - It reads and writes the guest's mounts, each writable only where the mount is.
  - It reads the files the host's git needs, found at connect: its programs, the host's configuration files and every file they include, and the excludes and attributes files they name.
  - It writes the operation's own directory, and opens no socket.
  - Its environment is the operator's `PATH`, `HOME`, `XDG_CONFIG_HOME`, `TZ`, `LANG`, and `EMAIL`, and the `LC_*`, `GIT_CONFIG*`, `GIT_AUTHOR_*`, and `GIT_COMMITTER_*` variables, with `TMPDIR` the operation's own directory. A credential, an agent's socket, or a proxy the operator exports never reaches it.

  So a link, a `.git` file, a `commondir`, an alternate, or an include that leads outside the mounts leads git nowhere, whenever a guest laid it.
- **The guest's repository is held before it is read.** An operation locates the repository's gitdir and common directory beneath the guest's mounts, a writable one where the operation writes, before anything of the repository is read. One outside is `denied`.
- **A local address is held the same way.** A `file://` URL, percent-decoded with its host dropped, or a path with no `scheme:` before its first `/`, must lie beneath a mount the guest holds, a writable one for a push. It must name a repository exactly: its `.git`, or the directory itself, never a bundle or a `<path>.git` beside it.
  - One outside the mounts is `denied`, and one that names no repository is `not-found`.
  - A repository whose gitdir holds a `.git` of its own takes no push.
  - The address must come back unchanged from the host's `insteadOf` and `pushInsteadOf` rules, else the operation is `denied` naming the rule.
- **A network remote is dialled from the backend's own repositories,** outside every mount and outside the boundary: a mirror per URL, named by the URL's digest, and a staging per push.
  - A clone or a fetch fills the URL's mirror with every branch and tag, pruned to the remote, then reads it into the place from inside the boundary, where the mirror is read-only.
  - A push fills a staging that borrows the mirror's objects, from an upload-pack at the place inside the boundary over a pipe, then pushes the staging.
  - One operation holds a mirror at a time.

  So no process outside the boundary reads the guest's tree, and none inside it reaches the network.
- **The backend's directory and the mirrors are declared private.** At assembly, before any guest runs, Omnia refuses to start a deployment when a mount shares, contains, or lies beneath either. That holds for a read-only mount and for one no guest's grants reach. The error names the mount and the directory. [Configuration](#configuration) says how to move each.
- Hooks, the file-system monitor, the alternate-refs command, commit and push signing, signature verification, submodule recursion, bundle URIs, and automatic garbage collection and maintenance are off on every command that can start a program (`core.hooksPath=/dev/null`, `core.fsmonitor=false`, `core.alternateRefsCommand=`, `commit.gpgsign=false`, `push.gpgsign=false`, `merge.verifySignatures=false`, `submodule.recurse=false`, `fetch.recurseSubmodules=no`, `fetch.bundleURI=`, `transfer.bundleURI=false`, `gc.auto=0`, `maintenance.auto=false`), whichever scope set them. That includes `resolve` and `head`, since a revision naming an index path (`:<path>`) reads the index, which starts the file-system monitor. A bundle URI names a file or a URL that git copies into the repository, for a `fetch` from the repository's configuration and for a `clone` from the far side's.
- The work tree is the place itself (`--work-tree=.`) on every command but `clone` and `init`, which lay it, so a `core.worktree` the repository set points git at no other directory on the host.
- Git's search for the repository stops at the place: every process entered in one runs under `GIT_CEILING_DIRECTORIES` naming the place's parent, so a place holding no `.git` of its own — a mount cut from inside a checkout, a location laid for a clone that never landed — is `not-a-repository` rather than a subdirectory of whichever ancestor holds one, while a repository rooted in the place and a working copy whose `.git` file is in it resolve as before.
- A working copy the backend laid is searched for not at all: `add` reads the gitdir git recorded for it (`rev-parse --absolute-git-dir`) and every later process at the copy — the listing included — runs under `--git-dir` naming it, so a `.git` file a guest rewrote at the copy's root to point at a repository it laid is never read, and the copy's head, pending changes, and commits are the repository's it was cut from. The gitdir is held for the client's lifetime: a copy another process laid is addressed through its `.git` file as any place is.
- An operation lists the repository's configuration once (`config --show-scope --list -z`), and every later process reads that listing rather than the repository's own files, so a key a guest writes to `.git/config`, to a file it includes, or to a worktree's `config.worktree` while the operation runs is never read. Each process runs under `GIT_COMMON_DIR` naming a frozen copy: a directory the backend lays for the operation in its own directory, holding a `config` written from the listing's repository entries and a link to every other entry of the repository's common directory, so objects, refs, and reflogs land in the repository. The entries an include or the worktree configuration contributed are written in place, never the switches that would send git back to those files. Git rewrites `config`, `packed-refs`, and `shallow` through a lock it takes beside a link's target, so a write to one the copy links, as a prune writes `packed-refs`, lands in the repository. Where the copy holds no link, as for its own `config` or a `packed-refs` or `shallow` the repository lacks, a write fails rather than land in the copy. A listing that fails refuses the operation (`other`): no pin can be built without it.
- `worktree add` and `worktree remove` alone run over the repository's own common directory, since git records that directory in a working copy it lays and finds the main working tree through it. Neither reaches a remote nor checks out a file, so the pins alone hold them.
- The SSH command and the credential prompt are the operator's on every command that can run either, set in the environment, which git reads before any configuration: `GIT_SSH_COMMAND` is the operator's `GIT_SSH_COMMAND`, else the host's `core.sshCommand`, else `GIT_SSH`, else `ssh`, and `GIT_ASKPASS` is the operator's `GIT_ASKPASS`, else the host's `core.askPass`, else `SSH_ASKPASS`, else none. Those commands also pin:
  - each signing program (`gpg.program`, `gpg.<format>.program`) to the host's value, or to none;
  - the credential helpers to the host's own, every helper reset and the host's `credential.helper` and `credential.<url>.helper` added back in the order git read them;
  - every `filter.<name>.clean` / `smudge` / `process` and `merge.<name>.driver` the repository defined to nothing.

  So the SSH, prompt, signing, credential, and filter programs that run are the host's as at a prompt, never a lent repository's. A repository-scoped key git lists in bytes that are not UTF-8 — a `[filter "\xff"]` subsection — refuses the operation (`other`, naming the key as text reads it): a pin is spelled as text, and one that cannot name the key would leave the program it points at running.
- `clone` lays the place's repository from a repository the backend owns, the URL's mirror or a copy of a local address, so nothing a guest lays in the place meanwhile is configuration the fetch reads. It clones that one locally and unchecked out, which reaches no remote and checks out no file, and checks it out over a frozen copy as any operation runs. `add` lays a working copy unchecked out the same way. `init` and both clones run under the pins built from the host's configuration, and the mirrors and stagings under pins built from the host's configuration alone.
- Every guest string — a revision, a label, a remote, a URL — reaches git after `--`, and one that is empty or that git would read as an option (a leading `-`) is `not-found` before any process runs.
- Every process runs under `GIT_ALLOW_PROTOCOL` and `GIT_NO_LAZY_FETCH=1`: no protocol at all outside a transport operation, so an object the repository lacks is missing rather than fetched from a promisor remote it names — over the URL, proxy, and pack command it chose, whatever `protocol.<name>.allow` it set — and a transport operation runs under the list for its kind, read from the URL as the host's configuration expands it. A local address, or a mirror read into the place, runs under `file` with the far side held through the pack command (`--upload-pack` / `--receive-pack` naming `git -c core.hooksPath=/dev/null -c core.alternateRefsCommand= -c core.fsmonitor=false -c receive.denyCurrentBranch=refuse`), since the near side's `-c` pins reach no process the far side starts: no hooks, no alternate-refs command, no file-system monitor, and no update of a branch a working copy has checked out, which `receive.denyCurrentBranch=updateInstead` would write through the copy's own filters. A network dial runs under `http:https:ssh` with the pack command git's own (`--upload-pack=git-upload-pack` / `--receive-pack=git-receive-pack`), so a `remote.<name>.uploadPack` or `receivePack` the repository set — which a `-c` does not outrank — is never the program the operator's ssh carries to a host.
- How a transport runs is the host's configuration alone: a URL rewrite (`url.<base>.insteadOf`, `pushInsteadOf`), an `http.*` or `http.<url>.*` setting other than the transfer-tuning keys (`postBuffer`, `lowSpeedLimit`, `lowSpeedTime`, `maxRequests`, `minSessions`, `userAgent`, `version`), or a `remote.<name>.proxy` / `proxyAuthMethod`. A repository that sets one is refused on every transport operation (`other`, naming the key): a rewrite is additive configuration no command line can cancel, a proxy or TLS setting pinned empty disables rather than restores (`http.sslVerify=` reads as false), and either would carry the operator's credentials for the real remote anywhere or over anything.
- `GIT_DIR`, `GIT_WORK_TREE`, `GIT_COMMON_DIR`, and `GIT_INDEX_FILE` are removed from the inherited environment, so the operator's shell cannot point an operation at another repository; terminal prompts, editors, and merge-message editing are off, and every process leads a session of its own with no controlling terminal, so a helper git forks can open none; and every process runs under `LC_ALL=C`, over whatever locale the shell exports, so what git says is the English the typed errors are read from.

What stays with the operator:

- A repository's `.gitattributes` still selects a filter or diff driver by name where the operator declared one in their own configuration, so such a driver runs over the lent tree as it would at a prompt, inside the boundary.
- The `.git` file of a working copy this client did not lay names the repository it belongs to, which git follows where it points beneath the guest's mounts. A deployment that lends a working copy it does not trust controls what it lays as `.git`, under it, and as `.gitattributes`.
- The ceiling is the place's host path as it resolved, so a place whose parent is renamed between its resolution and git's start is searched as git searches by default.
- The host's configuration is readable inside the boundary, so a token kept in it is readable there too.
- The private directories are checked once, at assembly, along each mount's own ancestry. A bind mount that presents a directory beneath them as an unrelated one is not refused, and nothing the host moves after assembly is checked again. Omnia's [security model](https://github.com/augentic/omnia/blob/main/docs/security-model.md) states these limits.

## Configuration

| Variable | Default | Purpose |
| -------- | ------- | ------- |
| `GIT_BINARY` | `git` | The git to run, a name on `PATH` or a path |
| `GIT_UNBOUNDED` | `false` | Run git without the kernel boundary, which a host that cannot enforce one requires |
| `GIT_MIRRORS` | `mirrors` in the backend's directory | Where network remotes are mirrored; kept across clients when set |
| `GIT_TIMEOUT_SECS` | `600` | How long one call may take, every git process it runs and its wait for a mirror included; past it the call fails `unavailable` |
| `GIT_MAX_OUTPUT_BYTES` | `268435456`, 256 mebibytes | How much one git process may write to each of its output streams; past it the call fails `invalid` |

Connecting refuses `GIT_TIMEOUT_SECS` or `GIT_MAX_OUTPUT_BYTES` at zero.

Connecting creates the backend's directory, `omnia-git-*`, in the runtime's temporary directory. It holds each operation's scratch, and the mirrors unless `GIT_MIRRORS` names another directory. No mount may overlap either:

- Set `TMPDIR` for the runtime to move the backend's directory.
- Set `GIT_MIRRORS` to move the mirrors alone.

Connecting runs `git --version` once and refuses a git older than 2.26, the first with `config --show-scope`, or one that does not run, so a deployment fails at startup rather than at its first operation.

Connecting also probes the kernel boundary and refuses a host that cannot enforce it, naming why and `GIT_UNBOUNDED`:

- **macOS**: Seatbelt, through `/usr/bin/sandbox-exec`. A runtime already under a Seatbelt profile cannot apply another.
- **Linux**: kernel 6.7 or later for Landlock ABI 4, seccomp, and Yama with `ptrace_scope` at 1. Connecting makes the host process non-dumpable. A container that blocks Landlock cannot enforce the boundary.

With `GIT_UNBOUNDED` set, the backend logs a warning at connect and runs every operation the same way, mirrors included, without the kernel's rules. A link a guest lays can then still lead git out of the guest's mounts.

### What a deployment gives up

- A linked worktree, a submodule, or alternates whose repository lies outside the guest's mounts.
- A local address outside the mounts.
- A runtime already under a Seatbelt profile, unless it sets `GIT_UNBOUNDED`.
- A remote's settings other than its URLs, such as `remote.<name>.fetch`, `prune`, or `tagOpt`, since the backend dials by address. The repository's `fetch.prune` and `fetch.pruneTags` still apply.
- A push to several URLs carrying on past one that refuses it, as git does.
- A driver the operator declared that needs the network, such as git-lfs.
- A background process a helper starts and leaves in git's process group, which ends with the step that started it. git's `cache` credential helper keeps passwords in one, so it keeps none from one step to the next. An ssh connection kept open by `ControlPersist` leaves the group, so it stays.

### Operator limits

- Each mirror is a second, full copy of its remote, so a shallow clone of a network remote still downloads its full history once. The backend's own mirrors go with the client. Mirrors under `GIT_MIRRORS` are kept and never collected.
- The files git reads of the host are found at connect, so a file the host's configuration starts to include later is readable only once the client reconnects.
- On macOS, every git the backend runs for a place starts through `sandbox-exec`.
- A large repository may need either limit raised. A clone over a slow link can take longer than `GIT_TIMEOUT_SECS`, and a merge whose rule keeps a large file, or a long history, can pass `GIT_MAX_OUTPUT_BYTES`.

## Usage

```rust,ignore
use omnia_git::Client as Git;
use omnia_wasi_vcs::WasiVcs;

omnia::runtime!({
    hosts: {
        WasiVcs: Git,
    }
});
```

## Tests

`cargo nextest run -p omnia-git` runs every suite against the `git` on `PATH`, under the kernel boundary, over scratch repositories, origins mounted beside the guest's tree, an ssh fake that serves repositories outside every mount and logs each dial, and one that accepts the connection and never answers, which a client with a deadline of seconds dials. A scratch global configuration holds every git the suites run, so nothing of the developer's git configuration or repositories is read or written. The suites need the kernel a deployment needs, and on macOS run outside any Seatbelt profile, since one cannot nest.

## License

MIT OR Apache-2.0
