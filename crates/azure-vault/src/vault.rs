use std::collections::{HashMap, HashSet};
use std::fmt::Debug;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, ensure};
use azure_core::error::ErrorKind;
use azure_core::http::RequestContent;
use azure_security_keyvault_secrets::SecretClient;
use azure_security_keyvault_secrets::models::{Secret, SetSecretParameters};
use base64ct::{Base64UrlUnpadded, Encoding};
use futures::TryStreamExt;
use futures::future::FutureExt;
use omnia::FutureResult;
use omnia_wasi_vault::{Error, Locker, VaultClient};
use sha2::{Digest as _, Sha256};

use crate::Client;

impl VaultClient for Client {
    fn open_locker(&self, identifier: String) -> FutureResult<Arc<dyn Locker>> {
        tracing::trace!("opening locker: {identifier}");
        if !self.lockers.contains(&identifier) {
            let err = Error::NotFound(format!("locker `{identifier}` is not declared"));
            return async move { Err(err.into()) }.boxed();
        }

        let locker = AzLocker {
            tag: sha256_hex(identifier.as_bytes()),
            identifier,
            vault: Arc::clone(&self.key_vault),
        };
        async move { Ok(Arc::new(locker) as Arc<dyn Locker>) }.boxed()
    }
}

// A declared name holds only ASCII letters, digits, `_`, and `-`, the portable
// locker names `omnia:vault` requires every backend to store.
pub fn declare(names: Vec<String>) -> anyhow::Result<HashSet<String>> {
    for name in &names {
        let valid = !name.is_empty()
            && name.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'));
        ensure!(valid, "locker name `{name}` must hold only ASCII letters, digits, `_`, and `-`");
    }
    Ok(names.into_iter().collect())
}

// The tags recording which locker and name a secret holds. A tag holds at
// most 512 characters, so the locker's is its digest.
const LOCKER_TAG: &str = "omnia-locker";
const NAME_TAG: &str = "omnia-name";
const MAX_TAG: usize = 512;

// The whole wait for a deleted secret to be recovered, inside the 30 seconds
// a guest request takes by default.
const RECOVERY_BOUND: Duration = Duration::from_secs(20);
const POLL_INTERVAL: Duration = Duration::from_millis(500);

#[derive(Clone)]
struct AzLocker {
    identifier: String,
    // `LOCKER_TAG` on every secret in the locker
    tag: String,
    vault: Arc<SecretClient>,
}

impl AzLocker {
    // Key Vault keeps one flat list of names of at most 127 characters, and
    // ignores their case, so a secret's name is a lowercase digest.
    fn secret_name(&self, name: &str) -> String {
        let identifier = &self.identifier;
        sha256_hex(format!("{}:{identifier}:{name}", identifier.len()).as_bytes())
    }

    async fn read(&self, name: &str) -> anyhow::Result<Option<Vec<u8>>> {
        let secret: Secret = match self.vault.get_secret(&self.secret_name(name), None).await {
            Ok(response) => response.into_model().context("issue deserializing secret")?,
            Err(err) if status(&err) == Some(404) => return Ok(None),
            Err(err) => return Err(refusal(err, "get")),
        };
        let Some(value) = secret.value else {
            return Ok(None);
        };
        let decoded = Base64UrlUnpadded::decode_vec(&value).context("issue decoding secret")?;
        Ok(Some(decoded))
    }

    async fn write(&self, name: &str, value: &[u8]) -> anyhow::Result<()> {
        if name.chars().count() > MAX_TAG {
            let err = Error::Invalid(format!("a secret name holds at most {MAX_TAG} characters"));
            return Err(err.into());
        }
        let tags = HashMap::from([
            (LOCKER_TAG.to_owned(), self.tag.clone()),
            (NAME_TAG.to_owned(), name.to_owned()),
        ]);
        let params = SetSecretParameters {
            value: Some(Base64UrlUnpadded::encode_string(value)),
            tags: Some(tags),
            ..SetSecretParameters::default()
        };
        let content: RequestContent<SetSecretParameters> =
            params.try_into().context("converting params to content")?;

        let secret = self.secret_name(name);
        match self.vault.set_secret(&secret, content.clone(), None).await {
            Ok(_) => Ok(()),
            Err(err) if status(&err) == Some(409) => {
                let recovered = self.set_over_deleted(&secret, content);
                tokio::time::timeout(RECOVERY_BOUND, recovered).await.unwrap_or_else(|_| {
                    let message = format!("Azure Key Vault did not recover `{name}` in time");
                    Err(Error::Unavailable(message).into())
                })
            }
            Err(err) => Err(refusal(err, "set")),
        }
    }

    // Key Vault refuses a set with `409` while a deleted secret holds the
    // name, or while it is still deleting or recovering one. It finishes a
    // delete or a recover after it answers, so the secret is recovered once
    // Key Vault holds it as deleted, and the value is set once it reads back.
    async fn set_over_deleted(
        &self, secret: &str, content: RequestContent<SetSecretParameters>,
    ) -> anyhow::Result<()> {
        loop {
            match self.vault.recover_deleted_secret(secret, None).await {
                Ok(_) => self.until_live(secret).await?,
                Err(err) if matches!(status(&err), Some(404 | 409)) => {
                    tokio::time::sleep(POLL_INTERVAL).await;
                }
                Err(err) => return Err(refusal(err, "recover")),
            }
            match self.vault.set_secret(secret, content.clone(), None).await {
                Ok(_) => return Ok(()),
                Err(err) if status(&err) == Some(409) => {}
                Err(err) => return Err(refusal(err, "set")),
            }
        }
    }

    async fn until_live(&self, secret: &str) -> anyhow::Result<()> {
        loop {
            match self.vault.get_secret(secret, None).await {
                Ok(_) => return Ok(()),
                Err(err) if status(&err) == Some(404) => tokio::time::sleep(POLL_INTERVAL).await,
                Err(err) => return Err(refusal(err, "get")),
            }
        }
    }

    async fn remove(&self, name: &str) -> anyhow::Result<()> {
        match self.vault.delete_secret(&self.secret_name(name), None).await {
            Ok(_) => Ok(()),
            Err(err) if status(&err) == Some(404) => Ok(()),
            Err(err) => Err(refusal(err, "delete")),
        }
    }

    async fn names(&self) -> anyhow::Result<Vec<String>> {
        let pages = self.vault.list_secret_properties(None).map_err(|err| refusal(err, "list"))?;
        let tag = &self.tag;
        pages
            .map_err(|err| refusal(err, "list"))
            .try_filter_map(|props| async move {
                let mut tags = props.tags.unwrap_or_default();
                let held = tags.get(LOCKER_TAG) == Some(tag);
                Ok(held.then(|| tags.remove(NAME_TAG)).flatten())
            })
            .try_collect()
            .await
    }
}

impl Debug for AzLocker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AzLocker").field("identifier", &self.identifier).finish_non_exhaustive()
    }
}

impl Locker for AzLocker {
    fn get(&self, name: String) -> FutureResult<Option<Vec<u8>>> {
        tracing::debug!("getting secret: {name}");
        let locker = self.clone();
        async move { locker.read(&name).await }.boxed()
    }

    fn set(&self, name: String, value: Vec<u8>) -> FutureResult<()> {
        tracing::debug!("setting secret: {name}");
        let locker = self.clone();
        async move { locker.write(&name, &value).await }.boxed()
    }

    fn delete(&self, name: String) -> FutureResult<()> {
        tracing::trace!("deleting secret: {name}");
        let locker = self.clone();
        async move { locker.remove(&name).await }.boxed()
    }

    fn exists(&self, name: String) -> FutureResult<bool> {
        tracing::trace!("checking existence of {name}");
        let future_result = self.get(name);
        async move { Ok(future_result.await?.is_some()) }.boxed()
    }

    fn list_ids(&self) -> FutureResult<Vec<String>> {
        tracing::trace!("listing keys");
        let locker = self.clone();
        async move { locker.names().await }.boxed()
    }
}

// --- Failures ---

fn status(err: &azure_core::Error) -> Option<u16> {
    err.http_status().map(u16::from)
}

// A failure the guest can act on takes its code, and anything else stays
// `other`.
fn refusal(err: azure_core::Error, action: &str) -> anyhow::Error {
    let code = code(&err);
    let err = anyhow::Error::new(err).context(format!("Azure Key Vault {action} failed"));
    match code {
        Some(code) => code(format!("{err:#}")).into(),
        None => err,
    }
}

fn code(err: &azure_core::Error) -> Option<fn(String) -> Error> {
    match err.kind() {
        ErrorKind::HttpResponse { status, .. } => match u16::from(*status) {
            400 | 413 => Some(Error::Invalid),
            401 | 403 => Some(Error::Denied),
            408 | 429 | 500..=599 => Some(Error::Unavailable),
            _ => None,
        },
        ErrorKind::Connection | ErrorKind::Io => Some(Error::Unavailable),
        ErrorKind::Credential => credential_code(err),
        _ => None,
    }
}

// A credential failure wraps the token request's own. Entra ID refusing that
// request is `denied`, and not answering it is `unavailable`.
fn credential_code(err: &azure_core::Error) -> Option<fn(String) -> Error> {
    let mut cause = err;
    while matches!(cause.kind(), ErrorKind::Credential) {
        cause = cause.downcast_ref::<azure_core::Error>()?;
    }
    match cause.kind() {
        ErrorKind::HttpResponse { status, .. } => match u16::from(*status) {
            408 | 429 | 500..=599 => Some(Error::Unavailable),
            400..=499 => Some(Error::Denied),
            _ => None,
        },
        ErrorKind::Connection | ErrorKind::Io => Some(Error::Unavailable),
        _ => None,
    }
}

// --- Helpers ---

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .flat_map(|byte| [byte >> 4, byte & 0xf])
        .filter_map(|nibble| char::from_digit(nibble.into(), 16))
        .collect()
}
