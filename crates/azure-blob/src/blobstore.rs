use std::fmt::Debug;
use std::ops::Range;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Context;
use azure_core::error::ErrorKind;
use azure_core::time::OffsetDateTime;
use azure_storage_blob::models::{
    BlobClientDeleteOptions, BlobClientDownloadOptions, BlobClientGetPropertiesResultHeaders,
    BlobClientUploadOptions, BlobContainerClientCreateOptions, BlobContainerClientDeleteOptions,
    BlobContainerClientListBlobsOptions, HttpRange, StorageErrorCode,
};
use azure_storage_blob::{BlobClient, BlobServiceClient};
use bytes::Bytes;
use futures::{FutureExt, TryStreamExt};
use omnia::FutureResult;
use omnia_wasi_blobstore::{
    BlobStoreClient, Container, ContainerMetadata, Etag, ObjectMetadata, Page, Precondition,
    missing_container,
};

use crate::{Client, STORE_CONTAINER};

impl BlobStoreClient for Client {
    fn create_container(&self, name: String) -> FutureResult<Arc<dyn Container>> {
        tracing::trace!("creating container: {name}");
        let service = Arc::clone(&self.service);

        async move {
            ensure_not_reserved(&name)?;
            let created = service
                .blob_container_client(&name)
                .create(Option::<BlobContainerClientCreateOptions<'_>>::None)
                .await;
            if let Err(err) = created
                && storage_code(&err) != Some(StorageErrorCode::ContainerAlreadyExists)
            {
                return Err(err).context("creating container");
            }

            let created_at = now_unix_secs();

            Ok(Arc::new(AzureBlobContainer {
                name,
                service,
                created_at,
            }) as Arc<dyn Container>)
        }
        .boxed()
    }

    fn get_container(&self, name: String) -> FutureResult<Arc<dyn Container>> {
        tracing::trace!("getting container: {name}");
        let service = Arc::clone(&self.service);

        async move {
            ensure_not_reserved(&name)?;
            let found = service
                .blob_container_client(&name)
                .exists()
                .await
                .context("checking container existence")?;
            if !found {
                return Err(missing_container(&name).into());
            }

            Ok(Arc::new(AzureBlobContainer {
                name,
                service,
                created_at: 0,
            }) as Arc<dyn Container>)
        }
        .boxed()
    }

    fn delete_container(&self, name: String) -> FutureResult<()> {
        tracing::trace!("deleting container: {name}");
        let service = Arc::clone(&self.service);

        async move {
            ensure_not_reserved(&name)?;
            let deleted = service
                .blob_container_client(&name)
                .delete(Option::<BlobContainerClientDeleteOptions<'_>>::None)
                .await;
            match deleted {
                Err(err) if storage_code(&err) != Some(StorageErrorCode::ContainerNotFound) => {
                    Err(err).context("deleting container")
                }
                _ => Ok(()),
            }
        }
        .boxed()
    }

    fn container_exists(&self, name: String) -> FutureResult<bool> {
        tracing::trace!("checking existence of container: {name}");
        let service = Arc::clone(&self.service);

        async move {
            ensure_not_reserved(&name)?;
            service
                .blob_container_client(&name)
                .exists()
                .await
                .context("checking container existence")
        }
        .boxed()
    }
}

// SECURITY: the store's container holds the releases the host loads, and the
// acquirer serves a stored one before any registry; a guest handle on it
// could plant, replace, or delete a release, so the blobstore view never
// opens it. A guest's copy and rename take a destination container the
// guest opened, so the four entry points cover every guest path.
fn ensure_not_reserved(name: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        name != STORE_CONTAINER,
        "container `{name}` is reserved for the package store"
    );
    Ok(())
}

// a failed request names what it found absent, a blob or its container, in
// its storage error code
fn storage_code(err: &azure_core::Error) -> Option<StorageErrorCode> {
    match err.kind() {
        ErrorKind::HttpResponse {
            error_code: Some(code),
            ..
        } => code.parse().ok(),
        _ => None,
    }
}

fn now_unix_secs() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()
}

struct AzureBlobContainer {
    name: String,
    service: Arc<BlobServiceClient>,
    created_at: u64,
}

impl Debug for AzureBlobContainer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AzureBlobContainer").field("name", &self.name).finish_non_exhaustive()
    }
}

impl Container for AzureBlobContainer {
    fn info(&self) -> anyhow::Result<ContainerMetadata> {
        tracing::trace!("getting container info");
        Ok(ContainerMetadata {
            created_at: self.created_at,
        })
    }

    fn get_data(&self, name: String, range: Range<u64>) -> FutureResult<Option<Bytes>> {
        tracing::trace!("getting object data: {name}");

        // an HTTP range cannot be empty, so an empty read only asks whether the blob exists
        if range.is_empty() {
            let exists = self.has_object(name);
            return async move { Ok(exists.await?.then(Bytes::new)) }.boxed();
        }

        let blob_client = self.service.blob_client(&self.name, &name);
        let container = self.name.clone();

        async move {
            let options = BlobClientDownloadOptions {
                range: http_range(range),
                ..Default::default()
            };
            let response = match blob_client.download(Some(options)).await {
                Ok(response) => response,
                Err(err) if storage_code(&err) == Some(StorageErrorCode::BlobNotFound) => {
                    return Ok(None);
                }
                // the service refuses a range that starts past the end, which
                // the contract reads as empty
                Err(err) if storage_code(&err) == Some(StorageErrorCode::InvalidRange) => {
                    return Ok(Some(Bytes::new()));
                }
                Err(err) => return Err(fault(err, &container, "downloading blob")),
            };
            let data = response.body.collect().await.context("reading blob body")?;
            Ok(Some(data))
        }
        .boxed()
    }

    fn write_data(
        &self, name: String, data: Bytes, when: Option<Precondition>,
    ) -> FutureResult<Result<Etag, Option<Etag>>> {
        tracing::trace!("writing object data: {name}");
        let blob_client = self.service.blob_client(&self.name, &name);
        let container = self.name.clone();

        async move {
            let conditional = when.is_some();
            let options = match when {
                None => BlobClientUploadOptions::default(),
                Some(Precondition::Absent) => BlobClientUploadOptions::default().if_not_exists(),
                Some(Precondition::Matches(etag)) => BlobClientUploadOptions {
                    if_match: Some(String::from(etag).into()),
                    ..Default::default()
                },
            };
            match blob_client.upload(data.into(), Some(options)).await {
                Ok(uploaded) => Ok(Ok(token(uploaded.etag)?)),
                Err(err)
                    if conditional
                        && storage_code(&err) == Some(StorageErrorCode::BlobNotFound) =>
                {
                    Ok(Err(None))
                }
                Err(err) if conditional && refused(&err) => {
                    Ok(Err(current_etag(&blob_client, &container).await?))
                }
                Err(err) => Err(fault(err, &container, "uploading blob")),
            }
        }
        .boxed()
    }

    fn list_objects(&self, prefix: String, after: Option<String>) -> FutureResult<Page> {
        tracing::trace!("listing objects");
        let container_client = self.service.blob_container_client(&self.name);
        let container = self.name.clone();

        async move {
            let options = BlobContainerClientListBlobsOptions {
                prefix: Some(prefix),
                ..Default::default()
            };
            let pager = container_client.list_blobs(Some(options)).context("listing blobs")?;
            let items: Vec<_> = pager
                .try_collect()
                .await
                .map_err(|err| fault(err, &container, "paginating blob list"))?;

            let mut objects = Vec::with_capacity(items.len());
            for item in items {
                let Some(name) = item.name else { continue };
                if after.as_ref().is_some_and(|after| &name <= after) {
                    continue;
                }
                let properties = item.properties.unwrap_or_default();
                objects.push(ObjectMetadata::new(
                    name,
                    properties.content_length.unwrap_or(0),
                    properties.last_modified.map_or(0, unix_secs),
                    token(properties.etag)?,
                ));
            }
            objects.sort_unstable_by(|a, b| a.name.cmp(&b.name));
            Ok(Page { objects, next: None })
        }
        .boxed()
    }

    fn delete_object(
        &self, name: String, when: Option<Etag>,
    ) -> FutureResult<Result<(), Option<Etag>>> {
        tracing::trace!("deleting object: {name}");
        let blob_client = self.service.blob_client(&self.name, &name);
        let container = self.name.clone();

        async move {
            let conditional = when.is_some();
            let options = BlobClientDeleteOptions {
                if_match: when.map(|etag| String::from(etag).into()),
                ..Default::default()
            };
            match blob_client.delete(Some(options)).await {
                Ok(_) => Ok(Ok(())),
                Err(err) if storage_code(&err) == Some(StorageErrorCode::BlobNotFound) => {
                    Ok(if conditional { Err(None) } else { Ok(()) })
                }
                Err(err) if conditional && refused(&err) => {
                    Ok(Err(current_etag(&blob_client, &container).await?))
                }
                Err(err) => Err(fault(err, &container, "deleting blob")),
            }
        }
        .boxed()
    }

    fn has_object(&self, name: String) -> FutureResult<bool> {
        tracing::trace!("checking existence of object: {name}");
        let blob_client = self.service.blob_client(&self.name, &name);
        let container = self.name.clone();

        async move {
            match blob_client.get_properties(None).await {
                Ok(_) => Ok(true),
                Err(err) if storage_code(&err) == Some(StorageErrorCode::BlobNotFound) => Ok(false),
                Err(err) => Err(fault(err, &container, "checking blob existence")),
            }
        }
        .boxed()
    }

    fn object_info(&self, name: String) -> FutureResult<Option<ObjectMetadata>> {
        tracing::trace!("getting object info: {name}");
        let blob_client = self.service.blob_client(&self.name, &name);
        let container_name = self.name.clone();

        async move {
            let response = match blob_client.get_properties(None).await {
                Ok(response) => response,
                Err(err) if storage_code(&err) == Some(StorageErrorCode::BlobNotFound) => {
                    return Ok(None);
                }
                Err(err) => return Err(fault(err, &container_name, "getting blob properties")),
            };
            Ok(Some(ObjectMetadata::new(
                name,
                response.content_length().ok().flatten().unwrap_or(0),
                response.last_modified().ok().flatten().map_or(0, unix_secs),
                token(response.etag()?)?,
            )))
        }
        .boxed()
    }
}

// a refused `If-None-Match: *` is `BlobAlreadyExists`, and a refused
// `If-Match` on a blob that exists is `ConditionNotMet`
fn refused(err: &azure_core::Error) -> bool {
    matches!(
        storage_code(err),
        Some(StorageErrorCode::BlobAlreadyExists | StorageErrorCode::ConditionNotMet)
    )
}

// the service names no etag in a refusal, so the conflict reads it afterwards
async fn current_etag(blob_client: &BlobClient, container: &str) -> anyhow::Result<Option<Etag>> {
    match blob_client.get_properties(None).await {
        Ok(response) => Ok(Some(token(response.etag()?)?)),
        Err(err) if storage_code(&err) == Some(StorageErrorCode::BlobNotFound) => Ok(None),
        Err(err) => Err(fault(err, container, "getting blob properties")),
    }
}

// a listing reports a blob's etag bare where a response header quotes it, so
// every etag takes the quoted form `If-Match` sends back
fn token(etag: Option<azure_core::http::Etag>) -> anyhow::Result<Etag> {
    let etag = String::from(etag.context("the service reported no etag for the blob")?);
    let quoted = if etag.starts_with('"') { etag } else { format!("\"{etag}\"") };
    Ok(Etag::from(quoted))
}

// the whole blob takes no `Range` header, and a read to the end no last byte
fn http_range(range: Range<u64>) -> Option<HttpRange> {
    match range {
        Range {
            start: 0,
            end: u64::MAX,
        } => None,
        Range { start, end: u64::MAX } => Some(HttpRange::from_offset(start)),
        range => Some(range.into()),
    }
}

// a request in a container that does not exist fails as the container's
// absence, and any other failure keeps the request's context
fn fault(err: azure_core::Error, container: &str, action: &'static str) -> anyhow::Error {
    if storage_code(&err) == Some(StorageErrorCode::ContainerNotFound) {
        return missing_container(container).into();
    }
    anyhow::Error::new(err).context(action)
}

fn unix_secs(time: OffsetDateTime) -> u64 {
    u64::try_from(time.unix_timestamp()).unwrap_or(0)
}
