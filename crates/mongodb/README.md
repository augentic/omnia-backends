# omnia-mongodb

[![crates.io](https://img.shields.io/crates/v/omnia-mongodb.svg)](https://crates.io/crates/omnia-mongodb)
[![docs.rs](https://docs.rs/omnia-mongodb/badge.svg)](https://docs.rs/omnia-mongodb)

MongoDB blobstore backend for the Omnia WASI runtime, implementing the `wasi-blobstore` interface.

Maps blobstore containers to MongoDB collections using the official `mongodb` driver.

- Only `create-container` makes a collection, and creating one that exists opens it.
- Opening a collection that does not exist fails with
  `omnia_wasi_blobstore::missing_container`, which reaches a guest as
  the code `not-found`. Each open costs one `listCollections`.
- Deleting an absent object or collection succeeds, without a precondition.
- Each object is one document whose `_id` is the object's name, so a
  collection holds one document per name. It keeps the bytes, size,
  modification time, and `etag`, a SHA-256 digest of the bytes.
- Both preconditions are checked. A write that needs the name absent inserts
  the document, and a write or delete that needs an etag replaces or deletes
  only the document holding it. One whose precondition fails returns the
  current etag.
- A listing fails on a document it cannot read, rather than skipping it.
- A write holds at most 16 mebibytes less 64 kibibytes (16,711,680 bytes),
  which leaves room for the document's other fields under MongoDB's
  16-mebibyte document limit. A larger write fails with `invalid` before
  anything is stored.
- A blob document an earlier release stored is not read. Its object reads as
  absent and its collection's listing fails, so empty or re-create those
  collections on upgrade.

MSRV: Rust 1.100

## Configuration

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `MONGODB_URL` | yes | | MongoDB connection URI (must include a default database) |

## Usage

Bind the backend in your host's `runtime!` map — the guest `.wasm` is untouched
(see the [Production Backends guide](https://github.com/augentic/omnia/blob/main/docs/guides/production-backends.md)):

```rust,ignore
use omnia_mongodb::Client as MongoDb;
use omnia_wasi_blobstore::WasiBlobStore;

omnia::runtime!({
    hosts: {
        WasiBlobStore: MongoDb,
    }
});
```

For direct or embedded use, connect it yourself:

```rust,ignore
use omnia::Connect;
use omnia_mongodb::Client;

let options = omnia_mongodb::ConnectOptions::load_env()?;
let client = Client::connect_with(options).await?;
```

## Live tests

[`tests/live.rs`](tests/live.rs) runs against a real MongoDB, where containers
map to collections.

- `blobstore_blob_store` runs the shared `omnia_test::contract::blob` rows from
  a real guest, which cover the container rules above.
- `blobstore_conditional` runs the conditional writes and deletes from a real
  guest, which expects both preconditions checked.
- `racing_writes` writes 20 names from 16 tasks at once, and finds each listed
  once and gone after one delete.
- `unreadable_object` inserts a document without `size`, and finds the listing
  fails.
- `oversized_write` checks the write limit, and reads back a write of exactly
  that many bytes.

Each run prefixes its collections with `omnia-live-<pid>`, so what a failed run
leaves behind never meets the next. The tests are `#[ignore]`d so they never
run in CI; run them explicitly:

```bash
docker run -d --name mongodb -p 27017:27017 mongo:latest

MONGODB_URL=mongodb://localhost:27017/omnia \
  cargo nextest run -p omnia-mongodb --all-features --run-ignored all
```

## License

MIT OR Apache-2.0
