//! A query past a backend's 4,096-byte result limit, inside a transaction.
//!
//! - The query is `invalid`. Its row 201 sleeps a minute on the server, so a
//!   prompt `invalid` shows the backend stopped reading at the limit.
//! - `commit` is `invalid`, since the failed query rolled the transaction
//!   back. The rollback waits behind the sleeping row unless the backend
//!   cancelled the query.

#![cfg(target_arch = "wasm32")]

use omnia_sdk::sql::types::Error;
use omnia_sdk::sql::{DEFAULT, store, transactions};

omnia_sdk::command::export!(scenario);

// Rows 1 to 200 come to several times the limit, and only row 201 sleeps.
// `pg_sleep` sits in the `FROM` list, so no result column is `void`.
const PAST: &str = "SELECT n, repeat('x', 64) AS pad FROM generate_series(1, 201) AS n \
                    CROSS JOIN LATERAL pg_sleep(CASE WHEN n > 200 THEN 60 ELSE 0 END)";

async fn scenario() {
    let db = store::open(DEFAULT.to_owned()).await.expect("open the default database");
    let transaction = transactions::begin(&db).await.expect("begin");

    // a result past the limit
    let past = transaction.query(PAST.to_owned(), vec![]).await.map(drop);
    assert!(matches!(&past, Err(Error::Invalid(message)) if message.contains("limit")), "{past:?}");

    // the transaction rolled back
    let committed = transaction.commit().await;
    assert!(
        matches!(&committed, Err(Error::Invalid(message)) if message.contains("rolled back")),
        "{committed:?}"
    );
}
