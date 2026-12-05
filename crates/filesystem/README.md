# omnia-filesystem

Filesystem provider for `omnia:blobstore` and `wasi:keyvalue`: durable,
local, network-free storage over one shared root directory — the
local-first counterpart to the network-service backends (Azure Blob, Redis,
MongoDB, NATS). One `Client` serves both surfaces from disjoint subtrees of
the root (`blobstore/` with its `blobstore-etag/` digests and
`blobstore-lock/` lock files, and `keyvalue/` with its `keyvalue-ttl/`
deadlines and `keyvalue-lock/` lock files),
so same-named containers and buckets never collide. A local package store for the plugin loader is
omnia's own `FsStore`, named by the deployment's `plugins.store`, not a
backend.

## Blobstore

- Containers map to subdirectories of the `blobstore/` subtree. Object names may contain `/`
  and map to nested paths beneath their container directory (sanitized:
  `..`, absolute paths, and empty segments are rejected), so clients encode
  their own sharding in names.
- A container is a directory only `create-container` makes, and creating
  one that exists opens it. `get-container` on a missing directory fails
  with `omnia_wasi_blobstore::missing_container`, which reaches a
  guest as the code `not-found`. So does a write through a
  handle on a container deleted since, so nothing recreates it.
- `delete-container` and `delete-object` succeed when their target is
  already absent.
- Writes are temp-file + atomic-rename: an object is either fully visible or
  absent, never torn.
- An object's etag is a SHA-256 digest of its bytes, and its modification
  time is the file's.
  - A write records the digest at the same path under `blobstore-etag/`,
    beside the file's size and modification time, before the rename.
  - A record the file no longer matches, such as after an edit behind the
    backend, is digested again and replaced.
  - A read never fails for want of a record: where `blobstore-etag/` cannot
    be written, as on a read-only mount, the digest is computed on every read.
- Every write and delete serializes per object across the host processes
  on one machine, so both preconditions are checked and applied as one step.
  One whose precondition fails returns the current etag. Names that differ
  only in ASCII letter case share a lock. Reads take no lock.
- Scope: writers are serialized across host processes on one machine,
  through a file lock. Network filesystems are out of scope, since a file
  lock there may hold on one machine only, or be refused.

## Keyvalue

- Buckets map to subdirectories of the `keyvalue/` subtree. A guest opens
  only the buckets `KEYVALUE_BUCKETS` declares, and any other name fails with
  `not-found`. A bucket name holds only ASCII letters, digits, `_`, and `-`.
- Keys may contain `/` and map to nested paths beneath their bucket
  directory, sanitized as above, so every portable key qualifies. Any other
  key fails with `invalid`. Keys that differ only in case collide on a
  case-insensitive filesystem, such as macOS's default.
- Writes are temp-file + atomic-rename, so a value is never observed torn. A
  value file holds only the caller's bytes, and an entry's revision is a
  digest of them, so two writes of the same bytes share one.
- An entry's deadline lives at the same path under `keyvalue-ttl/`, as unix
  milliseconds rounded up, so it outlives the client that set it. An entry
  past its deadline reads as absent, and the next call on its key removes it.
  - A `set` that replaces the lifetime sets the TTL it names, and one that
    keeps it applies the TTL only to an entry it creates. An update keeps
    the time the entry has left.
  - `increment` applies its TTL only to an entry it creates.
- Every `set`, `delete` and `increment` serializes per key across the host
  processes on one machine, so a `set` or `delete` conditioned on a
  revision, or on the key being absent, is checked and applied as one step.
  One whose condition fails returns the entry it found. Keys that differ
  only in ASCII letter case share a lock. A read takes no lock unless it
  removes an expired entry, so reads work on a read-only root.
- A counter is decimal text, as Redis keeps one, and incrementing any other
  value, or past the `i64` range, fails with `invalid`.
- A permission-denied I/O error is `denied`. Anything else is `other`.
- Scope: writers are serialized across host processes on one machine, as
  on the blobstore side. Network filesystems are out of scope.

## Configuration

| Variable           | Required | Default          | Description                                         |
| ------------------ | -------- | ---------------- | --------------------------------------------------- |
| `FILESYSTEM_ROOT`  | no       | `.omnia/storage` | Root directory of the store; created when absent.   |
| `KEYVALUE_BUCKETS` | no       | `default`        | Comma-separated key-value buckets a guest may open. |

## Usage

Bind the backend in your host's `runtime!` map — one `Client` can back both
`WasiBlobStore` and `WasiKeyValue`:

```rust,ignore
use omnia_filesystem::Client as Filesystem;
use omnia_wasi_blobstore::WasiBlobStore;
use omnia_wasi_keyvalue::WasiKeyValue;

omnia::runtime!({
    hosts: {
        WasiBlobStore: Filesystem,
        WasiKeyValue: Filesystem,
    }
});
```

Deployments that anchor the root themselves (rather than through the
environment) construct the backend with `Client::open(root)`, which declares
the `default` bucket alone. One that needs more buckets passes them with the
root, through `Client::connect_with(ConnectOptions { root, buckets })`.

## Tests

[`tests/blobstore.rs`](tests/blobstore.rs) and
[`tests/keyvalue.rs`](tests/keyvalue.rs) run the shared
`omnia_test::contract::blob` and `omnia_test::contract::state` rows from a real
guest, over a temporary root, and `blobstore_conditional` runs the conditional
blob writes and deletes, expecting both preconditions checked. The other tests
cover what no guest reaches:

- a write through a stale container handle, and the names the backend refuses;
- `conditional_contention`, 16 conditional writes racing through handles of
  one client, of which one lands, and `blobstore_cross_client`, the same
  through two clients over one root, as two host processes are;
- `keyvalue_cross_client` and `increment_cross_client`, conditional writes
  and increments racing through two clients over one root;
- `case_variant_contention`, in both suites, conditional writes racing
  through names that differ only in case, on macOS and Windows;
- `nested_after_delete`, a nested name written after its parent was deleted,
  and `read_only_root`, reads on a root made read-only;
- `reopen`, an etag that still holds in a second client over the same root;
- `external_write`, a same-size edit behind the backend that changes the etag.

Nothing needs a service, so every test runs on
`cargo nextest run -p omnia-filesystem --all-features`, and in CI.
