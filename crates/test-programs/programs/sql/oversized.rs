//! Queries the backend stops reading part-way, each inside a transaction,
//! against a 4,096-byte result limit.
//!
//! - A query past the limit is `invalid`. Its row 201 sleeps a minute on the
//!   server, so a prompt `invalid` shows the backend stopped reading at the
//!   limit.
//! - A query whose rows carry a `void` column is `unsupported` at its first
//!   row, which also comes before a row that sleeps a minute.
//! - After each, `commit` is `invalid`, since the failed query rolled the
//!   transaction back. The rollback waits behind the sleeping row unless the
//!   backend cancelled the query.

#![cfg(target_arch = "wasm32")]

use omnia_sdk::sql::database::Database;
use omnia_sdk::sql::types::Error;
use omnia_sdk::sql::{DEFAULT, store, transactions};

omnia_sdk::command::export!(scenario);

// Rows 1 to 200 come to several times the limit, and only row 201 sleeps.
// `pg_sleep` sits in the `FROM` list, so no result column is `void`.
const PAST: &str = "SELECT n, repeat('x', 64) AS pad FROM generate_series(1, 201) AS n \
                    CROSS JOIN LATERAL pg_sleep(CASE WHEN n > 200 THEN 60 ELSE 0 END)";

// The padding fills the server's send buffer, so row 1 reaches the backend
// while row 201 sleeps. Its `void` column is selected, so no row converts.
const UNMAPPED: &str = "SELECT n, repeat('x', 64) AS pad, \
                        pg_sleep(CASE WHEN n > 200 THEN 60 ELSE 0 END) AS slept \
                        FROM generate_series(1, 201) AS n";

async fn scenario() {
    let db = store::open(DEFAULT.to_owned()).await.expect("open the default database");

    // a result past the limit
    let past = rolled_back(&db, PAST).await;
    assert!(matches!(&past, Err(Error::Invalid(message)) if message.contains("limit")), "{past:?}");

    // a row that does not convert
    let unmapped = rolled_back(&db, UNMAPPED).await;
    assert!(
        matches!(&unmapped, Err(Error::Unsupported(message)) if message.contains("void")),
        "{unmapped:?}"
    );
}

// Runs `sql` in a transaction, checks the transaction rolled back after it,
// and returns how the query ended.
async fn rolled_back(db: &Database, sql: &str) -> Result<(), Error> {
    let transaction = transactions::begin(db).await.expect("begin");
    let queried = transaction.query(sql.to_owned(), vec![]).await.map(drop);
    let committed = transaction.commit().await;
    assert!(
        matches!(&committed, Err(Error::Invalid(message)) if message.contains("rolled back")),
        "{committed:?}"
    );
    queried
}
