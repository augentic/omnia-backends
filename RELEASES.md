## 0.34.0

Unreleased

Pairs with omnia 0.40.x
([#300](https://github.com/augentic/omnia-backends/issues/300)).

### Breaking

- Every upstream `omnia-*` dependency moves to the published Omnia 0.40.0
  crates on crates.io. Wasmtime moves to 52 with it. See
  [Omnia's 0.40.0 release notes](https://github.com/augentic/omnia/releases/tag/v0.40.0)
  for the runtime's own breaking changes, among them a named mount grant
  that is read-only unless it asks for `writable = true`.
- `omnia-postgres` implements Omnia 0.40.0's bounded SQL query contract.
  Direct Rust callers pass limits to `Connection::query` and read `columns`
  and `rows` from the `ResultSet` it returns. Guest queries and results are
  unchanged
  ([#286](https://github.com/augentic/omnia-backends/issues/286)).
- `omnia-git` declares its own directory and its mirrors private, so a
  deployment refuses to start, before any guest runs, when a mount shares,
  contains or lies beneath either
  ([#303](https://github.com/augentic/omnia-backends/issues/303)):
  - this holds for a read-only mount and for a mount no guest's grants
    reach, where only an operation for a guest holding such a mount failed;
  - the startup error names the mount and the directory;
  - move the mount, set the runtime's `TMPDIR` to move the backend's
    `omnia-git-*` directory, or set `GIT_MIRRORS` to move the mirrors alone.
- `omnia-nats` fails a send or request whose metadata value holds a carriage
  return or line feed with `unsupported`, where it sent each as a space
  ([#268](https://github.com/augentic/omnia-backends/issues/268)).

### Fixed

- `omnia-nats` fails a send or request with `unsupported` when a metadata
  name is empty, contains `:` or uses characters outside visible ASCII. It
  sent an empty name and panicked on the others
  ([#268](https://github.com/augentic/omnia-backends/issues/268)).
- `omnia-nats` fails a request nothing answers, or one no subscriber hears,
  with `unavailable`, where it failed with `other`. An HTTP guest that passes
  the error up now answers 502 rather than 500
  ([#247](https://github.com/augentic/omnia-backends/issues/247)).
- `omnia-nats` waits up to 10 seconds for a reply when the guest sets no
  timeout, where the wait had no limit
  ([#247](https://github.com/augentic/omnia-backends/issues/247)).
- `omnia-postgres` fails `connect` when the process's TLS crypto provider
  supports no default protocol version, where it panicked.

---

Release notes for previous releases can be found on the respective release
branches of the repository.

<!-- ARCHIVE_START -->
* [0.33.x](https://github.com/augentic/omnia-backends/blob/release-0.33.0/RELEASES.md)
* [0.32.x](https://github.com/augentic/omnia-backends/blob/release-0.32.0/RELEASES.md)
* [0.31.x](https://github.com/augentic/omnia-backends/blob/release-0.31.0/RELEASES.md)
* [0.30.x](https://github.com/augentic/omnia-backends/blob/release-0.30.0/RELEASES.md)
* [0.28.x](https://github.com/augentic/omnia-backends/blob/release-0.28.0/RELEASES.md)
* [0.27.x](https://github.com/augentic/omnia-backends/blob/release-0.27.0/RELEASES.md)
* [0.26.x](https://github.com/augentic/omnia-backends/blob/release-0.26.0/RELEASES.md)

- [0.25.x](https://github.com/augentic/omnia-backends/blob/release-0.25.0/RELEASES.md)
- [0.24.x](https://github.com/augentic/omnia-backends/blob/release-0.24.0/RELEASES.md)
- [0.23.x](https://github.com/augentic/omnia-backends/blob/release-0.23.0/RELEASES.md)
