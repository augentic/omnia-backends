//! What the Azure Table backend refuses before a request is sent: which
//! tables a [`DocStoreClient`] call reaches, which names
//! [`Client::connect_with`] refuses to declare, and which field names a
//! document may not use. No storage account is needed, so the suite runs in
//! CI.

use anyhow::Result;
use omnia::Connect as _;
use omnia_azure_table::{Client, ConnectOptions};
use omnia_wasi_docstore::{DocStoreClient, Document, Error, QueryOpts};

// Nothing listens here, so a call that sends a request fails `unavailable`.
const ENDPOINT: &str = "http://127.0.0.1:1/omnia";

async fn connect(collections: Option<&str>) -> Result<Client> {
    let options = ConnectOptions::load_from(|name| match name {
        "AZURE_STORAGE_ACCOUNT" => Some("omnia".to_owned()),
        "AZURE_STORAGE_KEY" => Some("b21uaWE=".to_owned()),
        "AZURE_TABLE_ENDPOINT" => Some(ENDPOINT.to_owned()),
        "DOCSTORE_COLLECTIONS" => collections.map(str::to_owned),
        _ => None,
    })?;
    Client::connect_with(options).await
}

async fn failures(client: &Client, collection: &str) -> [(&'static str, anyhow::Error); 5] {
    let collection = collection.to_owned();
    let doc = Document {
        id: "doc".to_owned(),
        data: b"{}".to_vec(),
    };
    let opts = QueryOpts {
        order_by: Vec::new(),
        limit: 1,
        continuation: None,
    };
    [
        ("get", client.get(collection.clone(), doc.id.clone()).await.expect_err("get")),
        ("insert", client.insert(collection.clone(), doc.clone()).await.expect_err("insert")),
        ("put", client.put(collection.clone(), doc.clone()).await.expect_err("put")),
        ("delete", client.delete(collection.clone(), doc.id).await.expect_err("delete")),
        ("query", client.query(collection, Vec::new(), opts).await.expect_err("query")),
    ]
}

#[tokio::test]
async fn declared() {
    // an unset `DOCSTORE_COLLECTIONS` declares `default` alone
    let client = connect(None).await.expect("connect");
    for collection in ["orders", "orders/tenant-a"] {
        for (call, err) in failures(&client, collection).await {
            let refused = matches!(err.downcast_ref::<Error>(), Some(Error::NotFound(_)));
            assert!(refused, "{call} on `{collection}`: {err:#}");
        }
    }
    for (call, err) in failures(&client, "default/tenant-a").await {
        let sent = matches!(err.downcast_ref::<Error>(), Some(Error::Unavailable(_)));
        assert!(sent, "{call} on `default/tenant-a`: {err:#}");
    }

    for name in ["my_orders", "ab", "1abc", "tables", "orders/tenant-a"] {
        let err = connect(Some(name)).await.expect_err("must refuse");
        assert!(err.to_string().contains("table name"), "`{name}`: {err}");
    }
}

#[tokio::test]
async fn reserved_name() {
    let client = connect(None).await.expect("connect");
    let doc = Document {
        id: "doc".to_owned(),
        data: br#"{"_omnia_json": "x"}"#.to_vec(),
    };
    let err = client.put("default".to_owned(), doc).await.expect_err("put");
    let refused = matches!(err.downcast_ref::<Error>(), Some(Error::Invalid(_)));
    assert!(refused, "{err:#}");
}
