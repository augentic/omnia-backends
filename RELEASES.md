## 0.34.0

Unreleased

### Fixed

- `omnia-nats` fails a request nothing answers, or one no subscriber hears,
  with `unavailable`, where it failed with `other`. An HTTP guest that passes
  the error up now answers 502 rather than 500
  ([#247](https://github.com/augentic/omnia-backends/issues/247)).
- `omnia-nats` waits up to 10 seconds for a reply when the guest sets no
  timeout. Previously the wait for a reply had no limit
  ([#247](https://github.com/augentic/omnia-backends/issues/247)).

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
