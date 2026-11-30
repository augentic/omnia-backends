//! Live secrets for the Azure Key Vault backend: the
//! `omnia_test::contract::vault` rows from a real guest, and the names,
//! deletes and refusals no guest row reaches.
//!
//! `#[ignore]`d so it never touches the network in CI. The rows empty the
//! `default` and `second` lockers first, so run against a vault of your own,
//! with soft delete on (`AZURE_KEYVAULT_URL` plus service-principal
//! credentials):
//! `cargo nextest run -p omnia-azure-vault --all-features --run-ignored all`.

#![cfg(not(target_arch = "wasm32"))]

use std::sync::Arc;

use anyhow::{Context as _, Result};
use omnia::{Connect as _, ExitStatus};
use omnia_azure_vault::{Client, ConnectOptions};
use omnia_test::host::{Backends, Deployment};
use omnia_wasi_vault::{Error, Locker, VaultClient, WasiVault};

// Every vault program in `crates/test-programs` must have a matching test
// here; a new program without one fails to compile.
test_programs::foreach_vault!();

// the locker the tests below share
const LOCKER: &str = "omnia-live";

async fn connect(lockers: &[&str]) -> Result<Client> {
    let mut options = ConnectOptions::load_env()?;
    options.lockers = lockers.iter().map(|&name| name.to_owned()).collect();
    Client::connect_with(options).await
}

async fn open(client: &Client, locker: &str) -> Result<Arc<dyn Locker>> {
    client.open_locker(locker.to_owned()).await
}

// A name of this run's own, so parallel runs never share a secret.
fn unique(prefix: &str) -> String {
    format!("{prefix}-{}", std::process::id())
}

async fn listed(locker: &Arc<dyn Locker>, name: &str) -> Result<usize> {
    Ok(locker.list_ids().await?.iter().filter(|&listed| listed == name).count())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: empties the `default` and `second` lockers of an Azure Key Vault (AZURE_KEYVAULT_URL); run with --run-ignored"]
async fn vault_secret_store() -> Result<()> {
    let client = connect(&["default", "second"]).await?;
    for name in ["default", "second"] {
        let locker = open(&client, name).await?;
        for secret in locker.list_ids().await? {
            locker.delete(secret).await?;
        }
    }
    let backends = Backends::defaults().await.vault(client);

    let status = Deployment::new()
        .guest("guest", test_programs::VAULT_SECRET_STORE)
        .run_host::<WasiVault, _>(backends)
        .await?;
    assert_eq!(status, ExitStatus::SUCCESS, "guest failed");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs an Azure Key Vault (AZURE_KEYVAULT_URL); run with --run-ignored"]
async fn set_get_delete() -> Result<()> {
    let client = connect(&[LOCKER, "omnia"]).await?;
    let locker = open(&client, LOCKER).await?;

    let secret = unique("omnia-live");
    locker.set(secret.clone(), b"s3cr3t".to_vec()).await?;
    assert_eq!(locker.get(secret.clone()).await?.as_deref(), Some(b"s3cr3t".as_slice()));
    assert!(locker.list_ids().await?.contains(&secret));

    let other = open(&client, "omnia").await?;
    assert_eq!(other.get(secret.clone()).await?, None, "prefix locker does not see secret");

    locker.delete(secret.clone()).await?;
    locker.delete(secret).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs an Azure Key Vault with soft delete on (AZURE_KEYVAULT_URL); run with --run-ignored"]
async fn delete_then_set() -> Result<()> {
    let locker = open(&connect(&[LOCKER]).await?, LOCKER).await?;
    let secret = unique("deleted");

    locker.set(secret.clone(), b"first".to_vec()).await?;
    locker.delete(secret.clone()).await?;
    locker.set(secret.clone(), b"second".to_vec()).await?;

    assert_eq!(locker.get(secret.clone()).await?.as_deref(), Some(b"second".as_slice()));
    assert_eq!(listed(&locker, &secret).await?, 1);
    locker.delete(secret).await
}

// A portable locker name has no maximum length.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs an Azure Key Vault (AZURE_KEYVAULT_URL); run with --run-ignored"]
async fn long_names() -> Result<()> {
    let long = "l".repeat(100);
    let locker = open(&connect(&[&long]).await?, &long).await?;
    let suffix = unique("");
    let names = ["a", "b"].map(|letter| format!("{}{suffix}", letter.repeat(63 - suffix.len())));

    for name in &names {
        locker.set(name.clone(), name.as_bytes().to_vec()).await?;
    }
    for name in &names {
        assert_eq!(locker.get(name.clone()).await?.as_deref(), Some(name.as_bytes()));
        assert!(locker.exists(name.clone()).await?, "`{name}` is absent");
        assert_eq!(listed(&locker, name).await?, 1);
    }
    for name in names {
        locker.delete(name.clone()).await?;
        assert!(!locker.exists(name).await?, "a delete left the secret");
    }
    Ok(())
}

// The old names of `Gx`'s and `ax`'s secrets differed in letter case alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs an Azure Key Vault (AZURE_KEYVAULT_URL); run with --run-ignored"]
async fn letter_case() -> Result<()> {
    let client = connect(&["Gx", "ax"]).await?;
    let lockers = [open(&client, "Gx").await?, open(&client, "ax").await?];
    let secret = unique("s");

    for (locker, value) in lockers.iter().zip(["Gx", "ax"]) {
        locker.set(secret.clone(), value.as_bytes().to_vec()).await?;
    }
    for (locker, value) in lockers.iter().zip(["Gx", "ax"]) {
        assert_eq!(locker.get(secret.clone()).await?.as_deref(), Some(value.as_bytes()));
        assert_eq!(listed(locker, &secret).await?, 1);
    }
    for locker in lockers {
        locker.delete(secret.clone()).await?;
    }
    Ok(())
}

// The last case waits out about a minute of the Azure SDK's retries.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "live: needs an Azure Key Vault and a service principal (AZURE_KEYVAULT_URL, AZURE_CLIENT_SECRET); run with --run-ignored"]
async fn refusals() -> Result<()> {
    let locker = open(&connect(&[LOCKER]).await?, LOCKER).await?;
    let err = locker.set(unique("large"), vec![b'v'; 20 * 1024]).await.expect_err("a large set");
    assert!(matches!(err.downcast_ref::<Error>(), Some(Error::Invalid(_))), "{err:#}");

    let mut options = ConnectOptions::load_env()?;
    options.lockers = vec![LOCKER.to_owned()];
    let credential = options.credential.as_mut().context("a service principal")?;
    credential.client_secret = "omnia-refused".to_owned();
    let locker = open(&Client::connect_with(options).await?, LOCKER).await?;
    let err = locker.get(unique("refused")).await.expect_err("a refused credential's get");
    assert!(matches!(err.downcast_ref::<Error>(), Some(Error::Denied(_))), "{err:#}");

    let mut options = ConnectOptions::load_env()?;
    options.lockers = vec![LOCKER.to_owned()];
    options.keyvault_url = "https://127.0.0.1:1".to_owned();
    let locker = open(&Client::connect_with(options).await?, LOCKER).await?;
    let err = locker.get(unique("unanswered")).await.expect_err("an unanswered get");
    assert!(matches!(err.downcast_ref::<Error>(), Some(Error::Unavailable(_))), "{err:#}");
    Ok(())
}
