# Agents

## Overview

`omnia-backends` provides production backend implementations of the Omnia WASI host
interfaces (Azure Blob/Table/Vault/Identity, Postgres, Redis, NATS, Kafka,
MongoDB, OpenTelemetry, the local filesystem, `git`, and the
`genai`/`cursor` model backends). Each crate
implements the corresponding `omnia-wasi-*` `*Client` trait against a real service.
The two model backends run what a model does to a lent tree under
`omnia-sandbox` — `cursor` the `cursor-sdk-bridge` process, `genai` the
`shell` tool it advertises for a workspace under a configured shell root —
so a completion's processes are held to the lend, a scratch home, and the
request's own worker grant by the kernel, whichever model answers.
`omnia-azure-blob` additionally implements `omnia_plugin::PackageStore` (the
store the `RegistryClient` acquirer reads before any registry and writes
what it fetches to); registry acquisition itself, and the local `FsStore`,
live in `omnia-plugin`. The workspace targets Omnia 0.41.0, declared once
under `[workspace.dependencies]` in the root `Cargo.toml`. Until 0.41.0 is
published, `[patch.crates-io]` points every Omnia crate at `augentic/omnia`
with no rev, tag or branch, so it tracks `main`, by the maintainer's
instruction. `Cargo.lock` records the commit; `cargo update` moves it.

Specification: `README.md`, each crate's `README.md`, the pages under
`docs/`, and the rustdoc of each crate's public items.

## Key commands

| Task               | Command                                                                                                                |
| ------------------ | ---------------------------------------------------------------------------------------------------------------------- |
| Build              | `cargo build --all-features`                                                                                           |
| Lint               | `mise run lint` (native workspace clippy, then `test-programs` and `examples` for `wasm32-wasip3`)                     |
| Format check       | `mise run fmt-check` (`cargo +nightly fmt --all --check`)                                                              |
| Format fix         | `cargo +nightly fmt --all`                                                                                             |
| Test a crate       | `cargo nextest run -p <crate> --all-features` (the local verification step)                                            |
| Test (CI-runnable) | `mise run test` (`cargo nextest run --workspace --all-features --locked --no-tests=pass`)                              |
| Live tests (local) | `cargo nextest run -p <crate> --all-features --run-ignored all` (needs the service + credentials)                      |
| Supply chain       | `mise run vet-regen` after any dependency change (`mise run vet` only checks, as CI does)                              |
| Task runner        | `mise run <task>` (`mise.toml` includes the shared Rust tasks from `augentic/toolkit`; `mise run ci` is the full gate) |

## Verifying a change

- Run the suite of the crate you changed, `mise run lint`, and
  `mise run fmt-check`. `mise run lint` is native workspace clippy over
  all targets, then clippy of `test-programs` and `examples` (their libs,
  bins and examples, never tests) for `wasm32-wasip3`. `mise run test` is
  the full run; leave it to CI.
- Each checkout builds into its own `target/`. Only `.env` is linked
  between Delta checkouts. Never pass `CARGO_TARGET_DIR` or `--target-dir`
  a path outside the checkout, and never create a build directory inside
  another checkout. A checkout's `target/` may be deleted at any time, so
  nothing that must survive lives there. A `target` that is a link was
  left by an older checkout. Remove the link alone, never what it points
  to: `test -L target && unlink target`.
- Builds keep no debugging information, so backtraces lose line numbers.
  A failing test still prints its file and line. Prefix one command with
  `CARGO_PROFILE_DEV_DEBUG=2` to restore full detail.
- Never build or run the `examples` to check a change. They are demos a
  human runs by hand against a real service; nothing they do is a test.
- A question of the form "does this work from a real guest?" is answered by
  a `test-programs` guest run through the e2e suite (below), never by
  driving `Client::complete` from a test and never by instantiating a WASM
  guest ad hoc inside one.

## Testing policy (integration-first, service-free CI)

These crates talk to real services, so the boundary that matters is
`backend ⇄ real service ⇄ omnia *Client`. CI cannot stand those services up,
so the policy splits into three tiers:

- **Guest-driven e2e over a protocol-faithful fake is the primary tier**
  wherever the service's protocol is small enough to fake honestly — today
  the `cursor` and `genai` model backends and `azure-id`. A real guest
  component from [crates/test-programs](crates/test-programs) (compiled for
  `wasm32-wasip3` by that crate's own build script) runs through
  `omnia_test::host::Deployment` over the backend's `Client`, whose service
  is a fake the test owns: `fake-cursor-sdk-bridge` for cursor (a binary
  linked onto the test process's `PATH` as `cursor-sdk-bridge`, which the
  client spawns as one process per lease exactly as it spawns the real
  one), an `OpenAI`-compatible chat-completions endpoint behind
  `GENAI_ENDPOINT` for genai, and an App Service managed-identity endpoint
  behind `IDENTITY_ENDPOINT` for azure-id. The guest asserts what it
  observes across the boundary and traps on failure; the test asserts what
  reached the fake (per-agent RPC sequences, recorded request bodies) and
  that the backend is whole again afterwards (every spawned process gone,
  on cursor). Nothing public exists for the tests' sake — no `#[doc(hidden)]`
  probes, no options the fake alone needs; the fake is reached the way the
  real service is. One
  flat file per boundary in the crate's `tests/`: `tests/model.rs` is the
  `omnia:model` contract, `tests/worker.rs` / `tests/provider.rs` the
  lifecycle and fault matrix (hung or parked RPCs, process death before and
  after the ready line, a completion dropped at every point it can be
  waiting, a `429`/`503`/truncated body). Exemplars:
  [crates/cursor/tests/worker.rs](crates/cursor/tests/worker.rs) and
  [crates/genai/tests/model.rs](crates/genai/tests/model.rs).
  - **Every guest program pairs with a row in every model backend's
    `tests/model.rs`.** Each suite invokes `test_programs::foreach_model!()`,
    which fails to compile until a `model_<scenario>` test exists for each
    `programs/model/<scenario>.rs` — the shared scenarios are the contract
    both backends must meet. A scenario that needs to fail takes the
    expected needle as an operator argument (`expect_error`) rather than
    becoming one program per failure.
  - **Adding a scenario**: write `crates/test-programs/programs/<capability>/<scenario>.rs`
    (`#![cfg(target_arch = "wasm32")]`, entered through
    `omnia_sdk::command::export!(scenario)`, asserting what the guest observes and
    panicking on failure; shared helpers live in `test-programs/src/helpers.rs`),
    then the paired test in each suite. The next `cargo nextest run -p <crate>
    --all-features` compiles the guest, regenerates the `[[example]]` list in
    `crates/test-programs/Cargo.toml` from the `programs/` tree, and emits the
    `<CAPABILITY>_<SCENARIO>` path constant. No separate build, no `--target`
    flag.
  - **Other backends join this tier through `omnia_test::host::Backends`'
    per-host setters** (`Backends::defaults().await.keyvalue(client)`,
    `.blobstore(..)`, `.sql(..)`, …). Every key-value backend runs the
    `omnia_test::contract::state` rows from
    `programs/keyvalue/state_store.rs`, through
    `test_programs::foreach_keyvalue!()`:
    - filesystem over a temporary root in `tests/keyvalue.rs`, so in CI;
    - redis and nats over the real client, as the `#[ignore]`d
      `keyvalue_state_store` in `tests/live.rs`, since no honest in-process
      fake of those services exists. The row empties the `default` and
      `second` buckets, so it runs against a local server only.
  - **Every blob backend runs the `omnia_test::contract::blob` rows** from
    `programs/blobstore/blob_store.rs`, through
    `test_programs::foreach_blobstore!()`:
    - filesystem over a temporary root in `tests/blobstore.rs`, so in CI;
    - Azure Blob, MongoDB, and NATS over the real client, as the
      `#[ignore]`d `blobstore_blob_store` in `tests/live.rs`. The guest's
      first argument prefixes every container the rows make, and a live
      run passes `omnia-live-<pid>`, because Azure holds a deleted
      container's name for a while and a failed run leaves its containers
      behind.
  - **Postgres and Azure Table run the `omnia_test::contract::sql` and
    `omnia_test::contract::document` rows** the same way, from
    `programs/sql/sql_db.rs` and `programs/docstore/document_db.rs`
    through `test_programs::foreach_sql!()` and
    `test_programs::foreach_docstore!()`. Each is the `#[ignore]`d
    `sql_sql_db` or `docstore_document_db` in the crate's `tests/live.rs`.
    Each row clears its tables before it runs, so it runs against a local
    server or an account of your own only.
- **Unit tests are the exception, and none exist today.** No file under
  `crates/*/src` carries a `#[cfg(test)]` module. Cursor's ready-line and
  Connect-frame parsing and genai's request translation are asserted by
  the e2e rows over the fakes. OData filter building, Postgres type
  mapping and the Kafka partitioner are asserted by the live tests alone.
  A unit test earns a place only for a deterministic, service-free branch
  that no guest boundary or public API reaches. A behaviour a guest
  boundary reaches is an e2e row, and a new in-crate loopback server is the
  signal to extend the fake instead.
- **Real-service tests are `#[ignore]`-gated live tests** in `tests/live.rs`,
  env/credential-gated, driving the backend's `XxxClient` against a real
  service. They never run (or spawn a process) in CI. Exemplar:
  [crates/cursor/tests/live.rs](crates/cursor/tests/live.rs). Document the run
  recipe (`cargo nextest run --all-features --run-ignored all` plus required
  env) in each crate's README. A live test may be red on purpose when it
  pins an upstream defect: its `#[ignore]` reason names the env it needs
  and its README entry says what red and green mean.
- **Delete tautological mapping tests.** A unit test that mirrors the
  implementation's output against a hand-copied literal, or asserts against
  mocked SDK types, earns its keep only if a live test — or an e2e row over
  the fake — now proves the real service accepts the mapping. Prefer that
  and drop the mock.
- **Names identify, comments explain.** A test name is the scenario
  (`abandon_during_create`), not a restated expectation.

## Gotchas

- Tasks run through [mise](https://mise.jdx.dev/getting-started.html), which
  must be installed by hand. `make <task>` only forwards to `mise run <task>`
  and fails, rather than installing mise, when it is missing.
- `rust-toolchain.toml` auto-installs the `wasm32-wasip3` target; the
  `test-programs` build script needs it, and it runs on every build of a
  crate that dev-depends on `test-programs`.
- The `wasm32-wasip3` clippy pass covers only `test-programs` and `examples`
  (`WASM32_PACKAGES` in `mise.toml`, mirrored by `wasm-packages` in
  `.github/workflows/ci.yaml` and `publish.yaml`); the backend crates link
  host-only libraries and never build for it. Within that scope every lib,
  bin and example is built, so a host-only example in `examples` must be an
  empty `main` on wasm32: keep the program in a sibling module and gate the
  entry point as `examples/azure_blob/main.rs` does.
- The `[[example]]` list in `crates/test-programs/Cargo.toml` is generated:
  a guest program is added by adding its file, never by editing the manifest.
- The e2e suites JIT-compile each guest through Cranelift on every run, so
  the root `Cargo.toml` builds `cranelift-codegen`, `regalloc2`, and
  `wasmtime-internal-cranelift` optimized under the dev profile (mirroring
  omnia). Without that the suites' in-test waits drift toward their bounds
  under a full-workspace run.
- The fake bridge's spawned processes append to one `flock`-serialised JSONL
  log the test folds back into per-process histories; faults can target one
  spawned process by ordinal, so one guest run can see a healthy process and
  a faulted one side by side.
- The fake bridge is a `[[bin]]` of `omnia-cursor`, so it compiles against
  the crate's `[dependencies]` alone — never a dev-dependency. The suites'
  side of its module (`Spawnable`, the liveness probe and its `libc`) is
  `cfg(test)`, which the binary never is (`test = false`, `bench = false`).
- Bump the Omnia runtime crates together in `[workspace.dependencies]`
  and run `cargo update -p omnia-sdk` to re-lock them as one. Never commit
  a Git or path override to chase an unreleased change unless the
  maintainer instructs it, as for the Omnia 0.41.0 pin in the Overview.
  `cargo publish` ignores patches, so a release first replaces every such
  pin with a published version.
  `.cargo/config.toml` carries
  `registry.global-min-publish-age = "7 days"` commented out. Stable cargo
  enforces it once set, and re-locking onto a freshly published omnia line
  then needs an explicit bypass
  (`CARGO_REGISTRY_GLOBAL_MIN_PUBLISH_AGE="0 days" cargo fetch`). Locked
  versions are exempt, so `--locked` builds are unaffected.

## Code style

clippy (`make lint`) and nightly rustfmt (`make fmt`) are the style gate; beyond them and the rules below, match the surrounding code.

- Suppress a lint with `#[expect(lint, reason = "…")]` at the smallest scope, never `#[allow]`.
- `<module>.rs` plus `<module>/<child>.rs`; `mod.rs` only under `tests/support/`.
- Order a module top-down. Primary `pub` entry-point fns and top-level types come first. A type's inherent `impl`, trait `impl`s, and child types follow it immediately before the next top-level item. A private helper sits immediately below its first caller, and `#[cfg(test)] mod tests` sits last.
- A fn over a type is that type's method, not a free fn taking it as its first argument, where the type's module declares the fn or the fn is a plain lookup or predicate on the type. A constructor is an associated fn. A policy `const` sits beside the type whose method reads it. Values several fns thread through every call become one struct whose methods they are. A fn stays free when it is pure over primitives and iterators, or when it is one module's rule applied to another module's type.

Comments follow the conventions `std`, `serde`, and `tokio` converge on: docs state the observable contract for the crate's user, never the body's mechanics.

- `///` goes on the public API only — the `pub` types, fns, fields, variants, and re-exports a user of the crate can reach — never on a private or `pub(crate)` item, an `impl` block, or a trait-impl method. A clap field's `///` is its `--help` text. A doc opens with one summary sentence (about fifteen words, full stop), then a blank line, then short sentences and bullet lists. `# Examples` holds compiled doctests, for non-obvious usage only; `# Errors` names each class the caller matches on, linked; `# Panics` the rest. Every item mentioned is an intra-doc link. No mechanics, history, or migration notes. A `//!` says what a module is for, in the same shape.
- A private item takes a `//` only for what a senior developer would not see from its name and signature: a constraint, a why, an invariant. Most carry nothing. No restatements, match-arm labels, or body paraphrases.
- Inside a body, a `//` is a section header: lowercase, no full stop, above a blank-line-separated block, naming what the block achieves, so the headers read together outline the fn. A fn readable at a glance carries none, and a header never narrates the line beneath it. The one in-body explanation is `// HACK: …`, for a trick a senior would not see through.
- A test fn takes `//`, never `///`, and only for rationale its scenario name and assertions do not expose.
- No commented-out code.
- Every sentence earns its place and reads once: short plain sentences, one idea each; three or more things are a bullet list, not a colon-and-dash clause; no chained em-dashes, nested parentheticals, or semicolon runs; each fact has one home across `//!`, `///`, and `//`. A comment is as long as its why takes and no longer — concise is not dense, and readable is not verbose.

In this repository the register is the one `crates/cursor/src/{worker,pool,failure}.rs` is written in. Rustdoc renders crate-root items and `pub use` re-exports, including the variants of a re-exported `pub enum` and their named fields, which render and are linted however private they look; `missing_docs` under `-D warnings` is the guard, so a `///` that survives `cargo clippy` being removed was not reachable. Section dividers in a long file are `// --- Name ---`, never box-drawing characters. A test module opens with a `//` above `#[cfg(test)]` saying what the unit tier covers versus the live or e2e tier; `pub` items in a suite's `tests/support` are that suite's shared API and keep a one-line `///`, with no `# Errors` or `# Panics` sections since nothing there is linted.

## Git

During implementation, leave changes uncommitted. A maintainer's invocation of `/merge` (including the **Merge Changes** action) is explicit authorization for that session and the work identified by the thread. No separate confirmation is required. Follow the merge runbook to sign and sign off the intended commits, push the topic branch, open or update its pull request, and push in-scope CI or review fixes to that same branch.

This authorization does not include pushing directly to `main` or a release branch, force-pushing, merging or closing the pull request, enabling auto-merge, or deleting a branch. Outside `/merge`, never commit, push, open or close a pull request, or delete a branch, in this repository or a sibling checkout, unless the maintainer explicitly authorizes the named work for this session. Do not put these actions in a plan or to-do list. Approval to complete a plan is not Git authorization.

Leave `RELEASES.md` to the release workflows. Describe user-visible changes, breaking changes and migration steps in the PR summary. Check the supported Omnia line in the generated notes on the release branch before publication.

## Issues

An issue is written for the maintainer first and the implementer second. Read [`/define`](.agents/skills/define/SKILL.md) before creating, editing or rewriting one. The comment rules under Code style apply to code, not to issue text.

- The glossary is omnia's [docs/glossary.md](https://github.com/augentic/omnia/blob/main/docs/glossary.md).
- Until 1.0, a vulnerability is a public issue labelled `security`, fixed as an ordinary bug. A private advisory is only for a finding the maintainer chooses to embargo.
- An issue labelled `breaking`, `cross-repo` or `security`, or one spanning more than one area, is planned locally with the maintainer, never resolved by a cloud agent alone.
- Name `Cargo.lock` in the issue's scope block if the change touches it.
- Require independent issue approval before claiming or implementing an issue. Approval label: `approved`. Whether using `/code`, working as a `/deliver` worker or working on your own, run the [issue approval check](https://github.com/augentic/toolkit/blob/main/skills/code/SKILL.md#issue-approval) before claiming the issue and again before implementation.

Before you plan an issue with the maintainer, check that its claims still hold on `main`. Where one does not, correct the body so it stays a current statement, and comment on the issue saying what changed and why.

When you implement an issue on your own, check its claims the same way, but never edit it. Tell drift from substance. Drift is a stale claim that changes neither the fix nor an Accepted when item, such as a moved line or a renamed private item: note it in the pull request and carry on. Substance is a stale claim that changes the fix or an Accepted when item, or a fix that is no longer the best one: comment on the issue saying why and stop, without editing the issue or implementing.

## Testing

Tests drive the public boundary: a behaviour is asserted through what a user of the product or crate can reach, over scripted doubles rather than a live filesystem, network, or model, never through private internals. A suite below the root survives only for an independent library contract; a unit test only for a branch no public boundary reaches. A test fn names the scenario (`gen_spec`, `no_sources`), never the outcome. Scripted doubles are strict: script exactly the exchanges a run consumes.

## Pull request checks

During `/merge`, report the checks the implementation ran, with the revision they ran on; do not require a second local suite for submission or repair. The following checks must pass on the actual PR head: `ci / Format`, `ci / Clippy`, `ci / Test`, `ci / Docs`, `ci / Deny` and `ci / Vet`, and `Claude Approvals` on a pull request to `main`.

[Claude Approvals](.claude/approvals.yml) runs in enforce mode. A change normally needs two people. When Claude Code Review passes, one is enough and Claude can submit the approving review. A change to the policy, the governance and contribution rules, agent instructions, skills, lint or format gates, or other review, build or publishing rules always needs approval from a maintainer who is not an author. Report a missing human approval to the maintainer rather than trying to fix it with a push.

CodeQL and automated reviews (Claude Code Review, Cursor Bugbot and Codex) are informational. A neutral result does not block on its own, but only a passing Claude Code Review lowers the approval requirement. Read their findings even when the check is neutral. Wait for reviews in progress and address actionable findings before reporting green. Green checks do not replace an approving review.

## Commands

All from the repository root through `make` ([`Makefile`](Makefile) → mise). The tasks are the shared `mise/rust.toml` of [`augentic/toolkit`](https://github.com/augentic/toolkit), pinned in [`mise.toml`](mise.toml) to the tag every `uses:` under `.github/workflows/` names; bump both together in one pull request.

```bash
make ci # exactly the CI jobs: fmt-check + lint + test + test-docs + docs + vet + deny  — run before handing over
make check # local advisories: audit + fmt (rewrites) + lint + outdated + deps
make test # cargo nextest run --locked --workspace --all-features, under -Dwarnings
make lint # lint-host (cargo clippy --workspace --all-targets --all-features, then cargo hack --each-feature), then lint-wasm (the same over every lib, bin and example for wasm32-wasip3 — never tests)
make fmt # cargo +nightly fmt --all
make vet-regen # regenerate cargo-vet imports/exemptions/unpublished, then vet
make cov # cargo llvm-cov nextest --workspace --all-features --summary-only
```

If `make ci` cannot run, say exactly why and which checks ran instead.
