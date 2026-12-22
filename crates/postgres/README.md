# omnia-postgres

[![crates.io](https://img.shields.io/crates/v/omnia-postgres.svg)](https://crates.io/crates/omnia-postgres)
[![docs.rs](https://docs.rs/omnia-postgres/badge.svg)](https://docs.rs/omnia-postgres)

`PostgreSQL` backend for the Omnia WASI runtime, serving `omnia:sql` and the `wasi:sql` draft through `omnia-wasi-sql`'s `SqlClient`.

Uses `deadpool-postgres` connection pooling with optional TLS via `rustls`. Supports multiple named pools for connecting to several databases from a single runtime.

MSRV: Rust 1.100

## Configuration

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `POSTGRES_URL` | yes | | Default pool connection URI |
| `POSTGRES_POOL_SIZE` | no | `10` | Default pool size. The backend refuses to connect if the value is not an unsigned integer. |
| `POSTGRES_POOLS` | no | | Comma-separated extra pool names (matched case-insensitively; normalized to ASCII uppercase for environment variable suffixes) |
| `POSTGRES_URL__<NAME>` | per pool | | URI for named pool |
| `POSTGRES_POOL_SIZE__<NAME>` | no | inherited | Named pool size. The backend refuses to connect if the value is not an unsigned integer. |

Pool size is a ceiling. Connections open on demand and close after a minute
idle, so a quiet runtime holds few of the server's `max_connections`. Each
connection is checked with a round trip before it is handed out, so one the
server or network has dropped is replaced, not returned.

## Statements

Each connection the host opens holds one pooled session, and every statement
run through it lands on that session. The host opens one per `omnia:sql`
call, so session state such as a temporary table does not outlive the call.

- A query's rows are read as they arrive. Once they pass the host's result
  limit, the backend stops reading, cancels the statement on the server, and
  fails the query with `invalid`. A row the backend cannot convert stops it
  the same way, failing with `unsupported`. A transaction the query ran in
  rolls back, as after any failed statement.
- A statement whose call is dropped keeps running on the server until it
  ends. Postgres's `statement_timeout` bounds it, set on the role
  (`ALTER ROLE app SET statement_timeout = '30s'`) or in `POSTGRES_URL`
  (`options=-c%20statement_timeout%3D30s`). A statement past it fails with
  `unavailable`.
- `execute` returns the rows the statement affected.
- `batch` runs its statements in one transaction and returns each statement's
  affected count. A failing statement rolls the whole batch back, and so does
  a batch dropped before it commits. A value that cannot be read, such as a
  malformed date, fails before the transaction begins. A value that does not
  convert to its parameter's type is found as its statement is prepared, and
  rolls the batch back. A failure names the statement's position in the batch.
- A value bound to a parameter of another type converts when that type holds
  it exactly, between integer types, between floating-point types, and between
  the two. These pairings also bind:
  - text to `JSON` or `JSONB`, when it parses as JSON;
  - text and bytes to each other's type, bytes only when they are valid UTF-8;
  - a timestamp with or without a time zone to either timestamp type.

  Any other mismatch fails with `invalid`, naming the parameter.
- A `uint64` above `i64::MAX` cannot bind to any Postgres integer and fails
  with `invalid`.

## Errors

A failure reaches the guest as one of the `omnia:sql` error kinds, chosen by
the server's SQLSTATE class where it sent one.

| Kind | Failure |
|------|---------|
| `not-found` | A database name the deployment does not declare |
| `denied` | Class `28` (invalid authorization), and `42501` (insufficient privilege) |
| `invalid` | Classes `22` (data exception) and `42` (syntax or access rule), a value the column type refuses, a value that does not convert to its parameter's type, a statement given the wrong number of parameters, or a result past the host's size limit |
| `unsupported` | Class `0A` (feature not supported), or a result column of a type the backend does not map |
| `unavailable` | Classes `08` (connection), `53` (insufficient resources) and `57` (operator intervention), a pool that times out or is closed, or a connection lost in transit |
| `other` | Anything else, including a constraint violation (class `23`) |

## Usage

Bind the backend in your host's `runtime!` map — the guest `.wasm` is untouched
(see the [Production Backends guide](https://github.com/augentic/omnia/blob/main/docs/guides/production-backends.md)):

```rust,ignore
use omnia_postgres::Client as Postgres;
use omnia_wasi_sql::WasiSql;

omnia::runtime!({
    hosts: {
        WasiSql: Postgres,
    }
});
```

For direct or embedded use, connect it yourself:

```rust,ignore
use omnia::{Connect, FromEnv};
use omnia_postgres::Client;

let options = omnia_postgres::ConnectOptions::load_env()?;
let client = Client::connect_with(options).await?;
```

## Live tests

[`tests/live.rs`](tests/live.rs) runs against a real database.

- `sql_sql_db` runs the `omnia_test::contract::sql` rows from a real guest.
- `sql_oversized` runs a guest with two queries, each inside a transaction and
  ending in a row that sleeps a minute. One passes a 4,096-byte result limit
  and fails `invalid`. The other selects a column the backend does not map
  and fails `unsupported`. It checks that each transaction rolls back, all
  within 15 seconds. A failed run leaves a query on the server until its
  minute is up.
- `mismatched_types` binds a value to a parameter of another type and reads
  that value back.
- `empty_select` reads the column names of an empty result with a zero-byte limit.
- `query_limits` accepts two rows at their combined byte size and rejects
  the same result with one byte less or a zero-byte limit.
- The round trips are the acceptance gate for the `into_param` /
  `into_wasi_row` mapping pair: scalar, temporal, JSON, binary, and null
  values, uint64 overflow, and `execute` affected counts.
- `batch_abandoned` drops a batch mid-transaction and checks that nothing it
  wrote committed and that its session returned to the pool clean.
- `error_kinds` checks the kinds a guest can cause itself.
- `lowercase_pool` opens a pool declared in code with a lowercase name.
- `terminated_backend` kills a pooled session on the server and checks that
  the next checkout replaces it.
- `secret_params` binds a value to a query, a statement and a `batch`, and
  checks that no line the backend or tokio-postgres logs carries it, at any
  level.

`sql_sql_db` drops the rows' tables (`batch_items`, `rollback_items`,
`conversion_items`, `placeholder_items`, `transaction_items`, `value_items`)
before it runs, and `batch_abandoned` drops `abandoned_items`, so point the
suite at a database of your own. The
tests are `#[ignore]`d so they never run in CI; run them explicitly:

```bash
docker run -d --name postgres -e POSTGRES_PASSWORD=postgres -p 5432:5432 postgres:17

POSTGRES_URL='postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable' \
  cargo nextest run -p omnia-postgres --all-features --run-ignored all
```

## License

MIT OR Apache-2.0
