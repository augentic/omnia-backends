## 0.33.0

Unreleased

Pairs with omnia 0.39.x.

### Breaking

- Every upstream `omnia-*` dependency moves to the published Omnia 0.39.0
  crates on crates.io.
- `omnia-azure-vault` and `omnia-azure-table` refuse a locker or collection
  the deployment does not declare with `not-found`, where they opened any
  name ([#209](https://github.com/augentic/omnia-backends/issues/209)):
  - `VAULT_LOCKERS` and `DOCSTORE_COLLECTIONS` declare them, comma-separated,
    and each declares `default` alone when unset;
  - on Azure Table a declared name is a table, which a collection may narrow
    to a partition, as in `orders/tenant-a`;
  - connecting fails on a locker name with anything but ASCII letters,
    digits, `_` and `-`, and on a table name Azure refuses;
  - `omnia-azure-vault`'s `ConnectOptions` gains `lockers`, and
    `omnia-azure-table`'s gains `collections`.
- `omnia-azure-table` reads a nested object or array back as the value it
  stored, where it returned a string of its JSON, for documents written from
  this release on
  ([#204](https://github.com/augentic/omnia-backends/issues/204)):
  - it stores fields named `PartitionKey`, `RowKey` and `Timestamp`, which it
    dropped, and a filter on one compares the document's field;
  - it refuses a field name starting with `_omnia` as `invalid`.
- `omnia-azure-vault` requires `AZURE_KEYVAULT_URL`, where an unset one
  started a backend that failed to open every locker, and
  `ConnectOptions::keyvault_url` is a `String`
  ([#205](https://github.com/augentic/omnia-backends/issues/205)).
- `omnia-azure-vault` stores each secret under a SHA-256 hash of its locker
  and name, which the secret's tags record
  ([#205](https://github.com/augentic/omnia-backends/issues/205)):
  - it no longer reads, lists or deletes a secret an earlier version stored,
    which stays in the vault under its old name;
  - an earlier version reads none of the secrets it stores.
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
- `omnia-git` holds every call to a deadline and every git process to an
  output cap
  ([#201](https://github.com/augentic/omnia-backends/issues/201)):
  - a call past `GIT_TIMEOUT_SECS`, 600 seconds by default, fails
    `unavailable`, its wait for a mirror included;
  - a git process that writes more than `GIT_MAX_OUTPUT_BYTES`, 256 MiB by
    default, to a stream fails its call `invalid`, as a merge that keeps a
    larger file does;
  - a background process a helper starts in git's process group ends with
    the step that started it, so git's `cache` credential helper keeps no
    password from one step to the next;
  - `ConnectOptions` gains `timeout_secs` and `max_output_bytes`, and
    connecting refuses either at zero.
- `omnia-kafka` hands the host no more records at once than the handler's
  `max_in_flight`, where that is below its own 64.
- `omnia-kafka` ends the consumer when it cannot fetch a framed record's
  schema, where it committed past the record and counted it as
  `discarded_messages{reason="registry_unavailable"}`. The restart delivers
  the record again once the registry answers
  ([#199](https://github.com/augentic/omnia-backends/issues/199)).
- `omnia-kafka` commits past a record the guest rejects, and counts it as
  `discarded_messages{reason="rejected"}`, where it ended the consumer
  ([#199](https://github.com/augentic/omnia-backends/issues/199)).
- `omnia-kafka` requires `KAFKA_CONSUMER_GROUP` whenever `KAFKA_TOPICS` is
  set, where an unset one joined `wrt-kafka-consumer`
  ([#215](https://github.com/augentic/omnia-backends/issues/215)):
  - `ConsumerOptions::group_id` is an `Option<String>`, and
    `Client::connect_with` refuses one that is `None` or blank;
  - a service that ran on the default keeps its place by setting
    `KAFKA_CONSUMER_GROUP=wrt-kafka-consumer`, and where several shared
    it, at most one keeps that name;
  - a newly named group starts at the end of each partition, so it skips
    the records already waiting.
- `omnia-kafka` places a keyed message by its topic's partition count, as
  KafkaJS 1.x and Kafka's Java client do. It took every topic to have
  `KAFKA_PARTITION_COUNT` partitions, 12 by default, so on a topic with
  fewer it refused or silently lost some keyed messages
  ([#206](https://github.com/augentic/omnia-backends/issues/206)):
  - on a topic whose count differed from `KAFKA_PARTITION_COUNT`, keys
    move, so a reader may see a key's records out of order around the
    upgrade;
  - `KAFKA_PARTITION_COUNT` and `ConnectOptions::partition_count` are
    removed;
  - a `partition` metadata entry no longer chooses the partition, and
    travels as a header like any other entry.
- `omnia-kafka` ends the consumer without committing the source record when
  a message queued during handling fails delivery, where it committed the
  record and the message was lost. The restart delivers the record again,
  so its handler sends the message again. A message sent outside a handler
  while the consumer runs ends it the same way
  ([#233](https://github.com/augentic/omnia-backends/issues/233)).
- `omnia-mongodb` stores each blob as one document whose `_id` is the
  object's name, and reads no blob document an earlier release stored
  ([#221](https://github.com/augentic/omnia-backends/issues/221)):
  - such an object reads as absent, and listing its container fails;
  - empty or re-create each container an earlier release wrote to before
    upgrading.
- `omnia-mongodb` refuses a blob write over 16 MiB minus 64 KiB
  (16,711,680 bytes) as `invalid` before storing anything, where MongoDB
  refused one over its 16 MiB document limit as `other`
  ([#221](https://github.com/augentic/omnia-backends/issues/221)).
- `omnia-nats` refuses a `NATS_ADDR` that carries a user name or password,
  which async-nats never sent. Sign in with `NATS_JWT` and `NATS_SEED`
  ([#216](https://github.com/augentic/omnia-backends/issues/216)).
- `omnia-nats` requires `NATS_ADDR`, where an unset one connected to the
  public `demo.nats.io`, and its `ConnectOptions` no longer implements
  `Default`
  ([#210](https://github.com/augentic/omnia-backends/issues/210)).
- On Linux, `omnia-sandbox` requires `kernel.yama.ptrace_scope` to be
  exactly 1, where 2 and 3 were accepted, since the host reads a session's
  processes as their ancestor. A host already under a seccomp filter with a
  listener, as a container runtime's syscall interception installs, can no
  longer spawn a session's program
  ([#212](https://github.com/augentic/omnia-backends/issues/212)).
- On Linux, a model session's programs reach loopback at `127.0.0.1` and
  `::1` alone. A connect to the rest of `127.0.0.0/8`, such as the
  `127.0.1.1` Debian and Ubuntu map the machine's name to, or to one of the
  machine's own addresses, fails with `EACCES`. So does every connect from a
  program that leaves the session's process tree or makes itself
  non-dumpable
  ([#212](https://github.com/augentic/omnia-backends/issues/212)).
- On Linux, a model session's programs open only IPv4 and IPv6 TCP sockets
  and route netlink. A Multipath TCP, SCTP, vsock or any other socket fails
  with `EPERM`, as does a send with `MSG_FASTOPEN`, which is TCP fast open
  ([#212](https://github.com/augentic/omnia-backends/issues/212)).

### Added

- Each blob backend checks the preconditions on a write or delete that its
  store can check in one step, and refuses the rest as `unsupported`
  ([#221](https://github.com/augentic/omnia-backends/issues/221)):
  - `omnia-azure-blob` has the service check both, with `If-None-Match: *`
    and `If-Match`;
  - `omnia-filesystem` checks both under a per-object lock within one host
    process, and keeps each object's SHA-256 digest at the same path under
    `blobstore-etag/`;
  - `omnia-mongodb` checks both on the object's document, which keeps the
    digest in its `etag` field, and states its write limit through
    `BlobStoreClient::limits`;
  - `omnia-nats` refuses both.
- `omnia-git` moves a bookmark only while the precondition a guest names
  holds. It checks and moves the bookmark in one `update-ref`, so a writer
  that lands between them fails the move, and a precondition that does not
  hold changes nothing and answers the conflict naming the commit the
  bookmark points at. A branch another working copy has checked out is
  refused, as an unconditional move refuses it. It runs the
  `omnia_test::contract::vcs` rows.
- `omnia_sandbox::run` runs a command once to its exit, held to a bound and
  to a cap on each stream it captures. It kills the process's group once
  the process exits, past the bound and when the run is dropped, and fails
  with `Overflow` past the cap. A stream the caller wired is left alone
  ([#201](https://github.com/augentic/omnia-backends/issues/201)).

### Changed

- `omnia-postgres` installs the `aws-lc-rs` crypto provider where no other
  backend installed one, as omnia does, in place of *ring*'s, which
  `rustls` 0.23.48 deprecates.
- Every dependency moves to its latest release, `serde_json` 1.0.157 among
  them, past RUSTSEC-2026-0649 and RUSTSEC-2026-0650. `async-nats` is
  0.53, `nkeys` 0.6, `rdkafka` 0.40, `deadpool-postgres` 0.15, and
  `jsonschema` 0.65, and the guests take `wasip3` 0.11 and `wit-bindgen`
  0.64 with omnia.
- `omnia-postgres` stops reading a query's result once it passes the host's
  size limit, and cancels the statement on the server. The query fails as
  `invalid`, as the host already failed it, but the backend no longer holds
  the whole result first. A transaction the query ran in rolls back without
  waiting for the rest of the result. A statement whose call is dropped
  still runs to its end, so set Postgres's `statement_timeout` to bound it
  ([#217](https://github.com/augentic/omnia-backends/issues/217)).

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
- Each blob backend reports an etag that changes whenever an object's bytes
  change, and the time the object was last written. The host made an etag
  up from the size and a time, so two same-size writes in one second shared
  one ([#221](https://github.com/augentic/omnia-backends/issues/221)).
- `omnia-mongodb` keeps one document per object name. Two concurrent first
  writes of a name could each insert one, so the name was listed twice and
  outlived one delete
  ([#221](https://github.com/augentic/omnia-backends/issues/221)).
- `omnia-mongodb` fails a listing on a document it cannot read or an error
  from the server, where it skipped them and returned the rest as complete
  ([#221](https://github.com/augentic/omnia-backends/issues/221)).
- `omnia-azure-vault` sets a deleted secret's name again at once, by
  recovering the deleted secret and setting the new value over it, where
  Key Vault refused the name for up to 90 days. Its identity needs the
  recover permission on secrets
  ([#205](https://github.com/augentic/omnia-backends/issues/205)).
- `omnia-azure-vault` answers Key Vault's failures as `invalid`, `denied` or
  `unavailable`, where each was `other`. So a guest built on `omnia-sdk`
  answers `502` while Key Vault throttles it or is down
  ([#205](https://github.com/augentic/omnia-backends/issues/205)).
- `omnia-azure-vault` stores a 63-character name in a locker of any length.
  Key Vault refused one in a locker of 29 or more characters, and every name
  in a locker of 91 or more
  ([#205](https://github.com/augentic/omnia-backends/issues/205)).
- `omnia-kafka` sends a message's content type and metadata as record
  headers, where it dropped them, so they reach the guest that receives it.
  It fails `request` with `unsupported`, where the guest saw `other`
  ([#206](https://github.com/augentic/omnia-backends/issues/206)).
- `omnia-git` kills every process a cancelled call started, where it killed
  git alone and left the ssh client or credential helper git started
  running ([#201](https://github.com/augentic/omnia-backends/issues/201)).
- `omnia-filesystem` holds a conditional write, a delete or an increment
  across the host processes on one machine that share a root, and between
  names that differ only in letter case, where two could both win one
  revision or etag. A host on 0.32 or earlier sharing the root takes no
  file lock
  ([#266](https://github.com/augentic/omnia-backends/issues/266)).

### Security

- `omnia-postgres` logs no parameter values, and tokio-postgres's line prints
  none. Every release up to 0.32.1 logged them at debug
  ([#216](https://github.com/augentic/omnia-backends/issues/216)).
- `omnia-nats` logs no user name or password from `NATS_ADDR`. Every release
  recorded the address at info. 0.30.0 and earlier also recorded `NATS_JWT`
  and `NATS_SEED`, and 0.31.0 `NATS_JWT`. Replace a seed used with 0.30.0 or
  earlier, and a JWT used with 0.31.0 or earlier
  ([#216](https://github.com/augentic/omnia-backends/issues/216)).
- `omnia-git` logs URLs and remotes without their user information. Every
  release up to 0.32.1 logged them whole at trace
  ([#216](https://github.com/augentic/omnia-backends/issues/216)).
- `omnia-cursor` and `omnia-genai` print what a model reads, writes and runs
  only when `CURSOR_LOG_CONTENT` or `GENAI_LOG_CONTENT` is on. With
  `GENAI_LOG_CONTENT` off, `omnia-genai` also discards every line the genai
  library and its HTTP client log during a call, warnings and errors
  included. The library printed each reply whole at trace
  ([#216](https://github.com/augentic/omnia-backends/issues/216)).
- `omnia-sandbox`'s `Command::spawn` prints what a process writes only under
  the new `Command::log_output`, which is off by default. Every release up
  to 0.32.1 logged each line at debug
  ([#216](https://github.com/augentic/omnia-backends/issues/216)).
- `omnia-cursor` hands each `cursor-sdk-bridge` process its tool-callback
  token in a call over the bridge's port, not on its command line, which
  other processes on the machine can read. Every release up to 0.32.1
  passed it as an argument
  ([#208](https://github.com/augentic/omnia-backends/issues/208)).
- On Linux, `omnia-sandbox` refuses every unix socket to a model session's
  programs, as macOS already did, and a datagram socket pair to them and to
  a bounded process. Every release up to 0.32.1 let a session's programs
  connect to any unix socket on the machine, such as a key agent, the
  user's service manager or Docker, and so act outside the sandbox with the
  user's access. A program that serves or connects over a unix socket
  inside a session now fails there, Python 3.14's default process pool
  among them
  ([#211](https://github.com/augentic/omnia-backends/issues/211)).
- `omnia-sandbox`'s egress proxy admits only its own session's programs.
  Each proxy demands a secret minted with it, carried as the password of
  the URL in the proxy variables, and answers any other caller with `407`.
  On macOS, every release from 0.31.0 to 0.32.1 let one session's programs
  tunnel through another session's proxy, to hosts only that session's
  grant listed. A program that ignores a proxy URL's credentials is now
  refused
  ([#213](https://github.com/augentic/omnia-backends/issues/213)).
- `omnia-cursor`'s relay admits only the `cursor-sdk-bridge` processes it
  serves. Each is given a secret of its own as the first path segment of
  its `CURSOR_BACKEND_URL`, revoked when the process exits, and any other
  call is answered `403`. Every release from 0.31.0 to 0.32.1 forwarded a
  call from any process that could reach loopback to Cursor's servers,
  another backend's model session among them
  ([#213](https://github.com/augentic/omnia-backends/issues/213)).
- On Linux, `omnia-sandbox` holds a model session's TCP to loopback, as
  macOS already did. Landlock refuses every connect a session's program
  makes, and the host makes those to `127.0.0.1` and `::1` for it, so the
  egress proxy is the one way out. Every release up to 0.32.1 let a
  session's programs connect over TCP to any address, past the proxy and
  the grant's `egress` list, by ignoring the proxy variables
  ([#212](https://github.com/augentic/omnia-backends/issues/212)).
- `omnia-nats` requires `NATS_ADDR`. Every release up to 0.32.1 connected a
  service started without it to `demo.nats.io`, the NATS project's public
  demo server. There anyone could read its messages, key-value entries and
  object stores, send it messages, and change or delete what it stored
  ([#210](https://github.com/augentic/omnia-backends/issues/210)).
- `omnia-azure-vault` opens only the lockers `VAULT_LOCKERS` declares, and
  `omnia-azure-table` serves and creates only the tables
  `DOCSTORE_COLLECTIONS` declares. Every release up to 0.32.1 let a guest
  read, overwrite and delete the secrets in any locker of the vault. It
  could also read, write and delete the documents in any table of the
  storage account, another application's included, and create tables there
  ([#209](https://github.com/augentic/omnia-backends/issues/209)).
- `omnia-azure-vault` keeps every locker's secrets apart. Key Vault ignores
  letter case in names, and every release up to 0.32.1 gave some lockers'
  secrets names that differed in case alone, such as `Gx`'s and `ax`'s. A
  guest that opened one locker read, overwrote and deleted the other's
  secrets, even another deployment's sharing the vault
  ([#205](https://github.com/augentic/omnia-backends/issues/205)).

<!-- Release notes generated using configuration in .github/release.yaml at 0209d891a880661531bd468f50d543f13492245b -->

## What's Changed
### Other Changes
* Bump to 0.33.0 by @augentic-releases[bot] in https://github.com/augentic/omnia-backends/pull/189
* git: hold a lent repository's configuration for a whole operation by @andrewweston in https://github.com/augentic/omnia-backends/pull/191
* git: restore fetch pruning, and pin the credential and shallow-fetch holds by @andrewweston in https://github.com/augentic/omnia-backends/pull/193
* Restrict omnia-git to the guest's hosts by @andrewweston in https://github.com/augentic/omnia-backends/pull/194
* Hold omnia-git to the guest's mounts (omnia#477) by @andrewweston in https://github.com/augentic/omnia-backends/pull/195
* Drain messaging and WebSocket on shutdown by @andrewweston in https://github.com/augentic/omnia-backends/pull/196
* Deprecate opentelemetry by @andrewweston in https://github.com/augentic/omnia-backends/pull/197
* Harden workspace lends for model backends by @andrewweston in https://github.com/augentic/omnia-backends/pull/214
* Cursor issue resolution by @andrewweston in https://github.com/augentic/omnia-backends/pull/222
* Check Azure Blob container exists when opened by @andrewweston in https://github.com/augentic/omnia-backends/pull/223
* Convert Postgres parameters to types by @andrewweston in https://github.com/augentic/omnia-backends/pull/224
* Don't restart a Cursor completion after a tool is called by @andrewweston in https://github.com/augentic/omnia-backends/pull/225
* Prevent secret logging by @andrewweston in https://github.com/augentic/omnia-backends/pull/226
* Run every provider contract row from the guest programs by @andrewweston in https://github.com/augentic/omnia-backends/pull/227
* Hand the cursor bridge its callback token over RPC by @andrewweston in https://github.com/augentic/omnia-backends/pull/228
* Retain Kafka records on failure or rejection by @andrewweston in https://github.com/augentic/omnia-backends/pull/229
* Refuse unix sockets to a model session on Linux by @andrewweston in https://github.com/augentic/omnia-backends/pull/230
* Cursor session secrets by @andrewweston in https://github.com/augentic/omnia-backends/pull/231
* Require a Kafka consumer group by @andrewweston in https://github.com/augentic/omnia-backends/pull/232
* Prevent Linux model session egress by @andrewweston in https://github.com/augentic/omnia-backends/pull/234
* Require NATS address by @andrewweston in https://github.com/augentic/omnia-backends/pull/235
* Enforce declared lockers and tables by @andrewweston in https://github.com/augentic/omnia-backends/pull/237
* Azure key vault hardening by @andrewweston in https://github.com/augentic/omnia-backends/pull/239
* Fix Kafka headers and partitioning by @andrewweston in https://github.com/augentic/omnia-backends/pull/240
* Replay Kafka failed sends by @andrewweston in https://github.com/augentic/omnia-backends/pull/241
* Azure Table nested values by @andrewweston in https://github.com/augentic/omnia-backends/pull/242
* Blob etags by @andrewweston in https://github.com/augentic/omnia-backends/pull/243
* Postgres result limit by @andrewweston in https://github.com/augentic/omnia-backends/pull/244
* Bound the git backend's processes (#201) by @andrewweston in https://github.com/augentic/omnia-backends/pull/246
* Move the backends to omnia's current host types by @andrewweston in https://github.com/augentic/omnia-backends/pull/269
* Lock filesystem writes across host processes (#266) by @andrewweston in https://github.com/augentic/omnia-backends/pull/271
* Update deps and .agents by @andrewweston in https://github.com/augentic/omnia-backends/pull/274
* deps: Use published Omnia 0.39.0 crates by @andrew-goldie in https://github.com/augentic/omnia-backends/pull/283


**Full Changelog**: https://github.com/augentic/omnia-backends/compare/v0.32.1...v0.33.0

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
