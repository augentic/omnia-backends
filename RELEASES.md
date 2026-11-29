## 0.33.0

Unreleased

Pairs with omnia 0.39.x.

### Breaking

- Every `omnia-*` dependency moves to omnia 0.39.0.
- `omnia-git` holds each address a `clone`, `fetch`, or `push` dials to the
  guest's `hosts` grant
  ([#190](https://github.com/augentic/omnia-backends/issues/190)). Under a
  `hosts` list:
  - an address whose host the list does not reach, or one the backend
    cannot read a host from, is `denied` before anything connects;
  - a `push` checks every URL its remote pushes to;
  - an http(s) redirect is `denied`, even to the same host.

  A guest without a `hosts` list dials as before.
- `omnia-git` holds every local address and every repository a transport
  operation touches to the guest's mounts
  ([omnia#477](https://github.com/augentic/omnia/issues/477)):
  - a `clone`, `fetch`, or `push` beneath no mount, or a `push` beneath a
    read-only one, is `denied`;
  - a place, gitdir, `commondir`, or local dial outside the mounts is
    `denied` or `not-found` before anything runs;
  - network dials run from backend-owned mirrors and staging, outside every
    mount, while git at the guest's place runs inside the kernel boundary.
- `omnia-git` takes a `fetch` or `push` remote as a name the repository's
  configuration records. An address, or a name only `.git/remotes` or
  `.git/branches` defines, is `not-found`. A repository that sets
  `remote.<name>.vcs`, or a remote URL across lines, is refused on every
  transport operation, as one that rewrites a URL or sets a proxy already
  was.
- `omnia-kafka` hands the host no more records at once than the handler's
  `max_in_flight`, where that is below its own 64.

### Deprecated

- `omnia-opentelemetry`: wire omnia's `OtelDefault` instead. It sends guest
  telemetry to the collector the host's own telemetry goes to, as the
  host's `OTEL_EXPORTER_OTLP_*` variables configure it
  ([omnia#467](https://github.com/augentic/omnia/issues/467)). `Client`
  remains as `OtelDefault` under its old name:
  - it no longer dials `http://localhost:4317` when no endpoint is set,
    and with none, nothing is exported;
  - it no longer fails the boot when the collector does not answer;
  - an export the host's queue has no room for answers `unavailable`, and
    one over 4 MiB `invalid`, where each answered `ok`;
  - a `grpc_url` passed in code through `ConnectOptions` is ignored.

### Fixed

- `omnia-cursor` no longer restarts a completion once a tool has been called,
  by the guest or by the agent, so a lost bridge process can no longer run a
  guest's tool or a shell command twice
  ([#200](https://github.com/augentic/omnia-backends/issues/200)).
- `omnia-postgres` converts a number bound to a parameter of another integer
  or floating-point type when the value fits exactly. It failed when the two
  types differed in size, and stored a different value when they didn't. It
  refuses any other mismatch with `invalid`, where it could store a different
  value or fail as `unavailable`
  ([#203](https://github.com/augentic/omnia-backends/issues/203)).
- `omnia-postgres` returns the column names of a query that selects no rows
  ([#203](https://github.com/augentic/omnia-backends/issues/203)).
- `omnia-azure-blob` checks a container exists when it is opened, so opening
  a missing one fails as `not-found`, at one request per open
  ([#202](https://github.com/augentic/omnia-backends/issues/202)).

---

Release notes for previous releases can be found on the respective release
branches of the repository.

<!-- ARCHIVE_START -->
* [0.32.x](https://github.com/augentic/omnia-backends/blob/release-0.32.0/RELEASES.md)
* [0.31.x](https://github.com/augentic/omnia-backends/blob/release-0.31.0/RELEASES.md)
* [0.30.x](https://github.com/augentic/omnia-backends/blob/release-0.30.0/RELEASES.md)
* [0.28.x](https://github.com/augentic/omnia-backends/blob/release-0.28.0/RELEASES.md)
* [0.27.x](https://github.com/augentic/omnia-backends/blob/release-0.27.0/RELEASES.md)
* [0.26.x](https://github.com/augentic/omnia-backends/blob/release-0.26.0/RELEASES.md)

- [0.25.x](https://github.com/augentic/omnia-backends/blob/release-0.25.0/RELEASES.md)
- [0.24.x](https://github.com/augentic/omnia-backends/blob/release-0.24.0/RELEASES.md)
- [0.23.x](https://github.com/augentic/omnia-backends/blob/release-0.23.0/RELEASES.md)