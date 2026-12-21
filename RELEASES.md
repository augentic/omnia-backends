## 0.34.0

Released 2026-12-21

Pairs with omnia 0.40.x
([#300](https://github.com/augentic/omnia-backends/issues/300)).

### Changed

- **Build on the published Omnia 0.40.0 crates and Wasmtime 52.** Move a host
  that links these backends to Omnia 0.40.x, and see
  [Omnia's 0.40.0 notes](https://github.com/augentic/omnia/releases/tag/v0.40.0)
  for the runtime's own breaking changes ([#317](https://github.com/augentic/omnia-backends/pull/317)).
- **Require limits on every `omnia-postgres` query.** Pass limits to
  `Connection::query` and read `columns` and `rows` from the `ResultSet` it
  returns; guest queries and results are unchanged ([#302](https://github.com/augentic/omnia-backends/pull/302)).
- **Refuse `omnia-nats` metadata that cannot travel as a header.** A send or
  request fails with `unsupported` when a value holds a carriage return or
  line feed, which went out as spaces, or when a name is empty, contains `:`
  or uses characters outside visible ASCII, which panicked the host
  ([#299](https://github.com/augentic/omnia-backends/pull/299)).

### Fixed

- Return `unavailable` from `omnia-nats` for a request nothing answers, and
  wait up to 10 seconds for a reply when the guest sets no timeout. An HTTP
  guest that passes the error up answers 502 rather than 500
  ([#298](https://github.com/augentic/omnia-backends/pull/298)).

### Security

- **Refuse to start a deployment that mounts `omnia-git`'s directory or
  mirrors**, even read-only or reached by no guest's grants. Move the mount,
  set the runtime's `TMPDIR`, or set `GIT_MIRRORS` to move the mirrors alone
  ([#313](https://github.com/augentic/omnia-backends/pull/313)).

**Full Changelog**: https://github.com/augentic/omnia-backends/compare/v0.33.0...v0.34.0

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
