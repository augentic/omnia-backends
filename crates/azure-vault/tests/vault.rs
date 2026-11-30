//! Connecting to the Azure Key Vault backend and opening a locker: what
//! loading [`ConnectOptions`] refuses, which names [`Client::connect_with`]
//! refuses to declare, and which lockers [`VaultClient::open_locker`] serves.
//! No vault is needed, so the suite runs in CI.

use anyhow::Result;
use omnia::Connect as _;
use omnia_azure_vault::{Client, ConnectOptions};
use omnia_wasi_vault::{Error, VaultClient};

// Nothing answers here. Connecting checks this address and the service
// principal's fields, and opening a locker sends nothing.
const VAULT: &str = "https://vault.invalid";

async fn connect(lockers: Option<&str>) -> Result<Client> {
    let options = ConnectOptions::load_from(|name| match name {
        "AZURE_KEYVAULT_URL" => Some(VAULT.to_owned()),
        "AZURE_TENANT_ID" | "AZURE_CLIENT_ID" | "AZURE_CLIENT_SECRET" => Some("omnia".to_owned()),
        "VAULT_LOCKERS" => lockers.map(str::to_owned),
        _ => None,
    })?;
    Client::connect_with(options).await
}

#[test]
fn no_vault_url() {
    let err = ConnectOptions::load_from(|_| None).expect_err("options without a vault URL load");
    assert!(format!("{err:#}").contains("AZURE_KEYVAULT_URL"), "{err:#}");
}

#[tokio::test]
async fn declared() {
    // an unset `VAULT_LOCKERS` declares `default` alone
    let client = connect(None).await.expect("connect");
    client.open_locker("default".to_owned()).await.expect("a declared locker");
    let err = client.open_locker("second".to_owned()).await.expect_err("undeclared");
    assert!(matches!(err.downcast_ref::<Error>(), Some(Error::NotFound(_))), "{err}");

    let client = connect(Some("default, second")).await.expect("connect");
    client.open_locker("second".to_owned()).await.expect("a declared locker");
    let err = client.open_locker("third".to_owned()).await.expect_err("undeclared");
    assert!(matches!(err.downcast_ref::<Error>(), Some(Error::NotFound(_))), "{err}");

    for name in ["..", "a/b", "a.b", "a:b"] {
        let err = connect(Some(name)).await.expect_err("must refuse");
        assert!(err.to_string().contains("locker name"), "`{name}`: {err}");
    }
}
