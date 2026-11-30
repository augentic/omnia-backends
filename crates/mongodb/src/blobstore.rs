use std::fmt::Debug;
use std::ops::Range;
use std::sync::Arc;

use anyhow::{Context, anyhow};
use bytes::Bytes;
use chrono::Utc;
use futures::{FutureExt, TryStreamExt};
use mongodb::Collection;
use mongodb::bson::spec::BinarySubtype;
use mongodb::bson::{self, Binary};
use mongodb::error::{ErrorKind, WriteFailure};
use omnia::FutureResult;
use omnia_wasi_blobstore::{
    BlobStoreClient, Container, ContainerMetadata, Etag, Limits, ObjectMetadata, Page,
    Precondition, missing_container,
};
use serde::{Deserialize, Serialize};

use crate::Client;

// The name is the document's `_id`, which MongoDB keeps unique, so a
// container holds one document per name.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Blob {
    #[serde(rename = "_id")]
    name: String,
    data: Binary,
    size: u64,
    modified_at: u64,
    etag: String,
}

impl Blob {
    fn new(name: String, data: &[u8]) -> Self {
        Self {
            name,
            size: data.len() as u64,
            modified_at: u64::try_from(Utc::now().timestamp()).unwrap_or_default(),
            etag: Etag::of(data).into(),
            data: Binary {
                subtype: BinarySubtype::Generic,
                bytes: data.to_vec(),
            },
        }
    }
}

// a `Blob` read without its data
#[derive(Debug, Deserialize)]
struct BlobInfo {
    #[serde(rename = "_id")]
    name: String,
    size: u64,
    modified_at: u64,
    etag: String,
}

impl BlobInfo {
    fn metadata(self) -> ObjectMetadata {
        ObjectMetadata::new(self.name, self.size, self.modified_at, Etag::from(self.etag))
    }
}

// MongoDB refuses a document over 16 MiB, and 64 KiB leaves room for the
// fields beside a blob's bytes
const MAX_BYTES: u64 = 16 * 1024 * 1024 - 64 * 1024;

impl BlobStoreClient for Client {
    fn create_container(&self, name: String) -> FutureResult<Arc<dyn Container>> {
        tracing::trace!("creating container: {name}");
        let client = self.0.clone();

        async move {
            let db = client.default_database().ok_or_else(|| anyhow!("No default database"))?;
            if let Err(err) = db.create_collection(&name).await
                && !already_exists(&err)
            {
                return Err(err).context("creating container");
            }
            let collection = db.collection::<Blob>(&name);
            Ok(Arc::new(MongoDbContainer { collection }) as Arc<dyn Container>)
        }
        .boxed()
    }

    fn get_container(&self, name: String) -> FutureResult<Arc<dyn Container>> {
        tracing::trace!("getting container: {name}");
        let client = self.0.clone();
        let exists = self.container_exists(name.clone());

        async move {
            if !exists.await? {
                anyhow::bail!(missing_container(&name));
            }
            let db = client.default_database().ok_or_else(|| anyhow!("No default database"))?;
            let collection = db.collection::<Blob>(&name);
            Ok(Arc::new(MongoDbContainer { collection }) as Arc<dyn Container>)
        }
        .boxed()
    }

    fn delete_container(&self, name: String) -> FutureResult<()> {
        tracing::trace!("deleting container: {name}");
        let client = self.0.clone();

        async move {
            let db = client.default_database().ok_or_else(|| anyhow!("No default database"))?;
            db.collection::<Blob>(&name).drop().await.context("deleting container")
        }
        .boxed()
    }

    fn container_exists(&self, name: String) -> FutureResult<bool> {
        tracing::trace!("checking existence of container: {name}");
        let client = self.0.clone();

        async move {
            let db = client.default_database().ok_or_else(|| anyhow!("No default database"))?;
            let names = db
                .list_collection_names()
                .filter(bson::doc! { "name": name })
                .await
                .context("checking container existence")?;
            Ok(!names.is_empty())
        }
        .boxed()
    }

    fn limits(&self) -> Limits {
        Limits { max_bytes: MAX_BYTES }
    }
}

// `NamespaceExists`: the collection is already there
fn already_exists(err: &mongodb::error::Error) -> bool {
    matches!(err.kind.as_ref(), ErrorKind::Command(command) if command.code == 48)
}
#[derive(Clone, Debug)]
struct MongoDbContainer {
    collection: Collection<Blob>,
}

impl MongoDbContainer {
    async fn info_of(&self, name: &str) -> anyhow::Result<Option<BlobInfo>> {
        self.collection
            .clone_with_type::<BlobInfo>()
            .find_one(bson::doc! { "_id": name })
            .projection(bson::doc! { "data": 0 })
            .await
            .context("getting object info")
    }

    async fn current_etag(&self, name: &str) -> anyhow::Result<Option<Etag>> {
        Ok(self.info_of(name).await?.map(|info| Etag::from(info.etag)))
    }
}

impl Container for MongoDbContainer {
    fn info(&self) -> anyhow::Result<ContainerMetadata> {
        tracing::trace!("getting container info");
        Ok(ContainerMetadata { created_at: 0 })
    }

    fn get_data(&self, name: String, range: Range<u64>) -> FutureResult<Option<Bytes>> {
        tracing::trace!("getting object data: {name}");
        let collection = self.collection.clone();

        async move {
            let Some(blob) = collection.find_one(bson::doc! { "_id": name }).await? else {
                return Ok(None);
            };
            let data = Bytes::from(blob.data.bytes);
            let len = data.len();
            let clamp = |bound: u64| usize::try_from(bound).map_or(len, |bound| bound.min(len));
            let end = clamp(range.end);
            Ok(Some(data.slice(clamp(range.start).min(end)..end)))
        }
        .boxed()
    }

    fn write_data(
        &self, name: String, data: Bytes, when: Option<Precondition>,
    ) -> FutureResult<Result<Etag, Option<Etag>>> {
        tracing::trace!("writing object data: {name}");
        let container = self.clone();

        async move {
            let blob = Blob::new(name.clone(), &data);
            let etag = Etag::from(blob.etag.clone());
            let collection = &container.collection;

            match when {
                None => {
                    collection
                        .replace_one(bson::doc! { "_id": &name }, blob)
                        .upsert(true)
                        .await
                        .context("writing object")?;
                }
                Some(Precondition::Absent) => match collection.insert_one(blob).await {
                    Ok(_) => {}
                    Err(err) if duplicate_key(&err) => {
                        return Ok(Err(container.current_etag(&name).await?));
                    }
                    Err(err) => return Err(err).context("writing object"),
                },
                Some(Precondition::Matches(expected)) => {
                    let replaced = collection
                        .replace_one(bson::doc! { "_id": &name, "etag": expected.as_str() }, blob)
                        .await
                        .context("writing object")?;
                    if replaced.matched_count == 0 {
                        return Ok(Err(container.current_etag(&name).await?));
                    }
                }
            }
            Ok(Ok(etag))
        }
        .boxed()
    }

    fn list_objects(&self, prefix: String, after: Option<String>) -> FutureResult<Page> {
        tracing::trace!("listing objects");
        let collection = self.collection.clone_with_type::<BlobInfo>();

        async move {
            let listed: Vec<BlobInfo> = collection
                .find(bson::doc! {})
                .projection(bson::doc! { "data": 0 })
                .await
                .context("listing objects")?
                .try_collect()
                .await
                .context("listing objects")?;

            let mut objects: Vec<_> = listed
                .into_iter()
                .filter(|info| {
                    info.name.starts_with(&prefix)
                        && after.as_ref().is_none_or(|after| &info.name > after)
                })
                .map(BlobInfo::metadata)
                .collect();
            objects.sort_unstable_by(|a, b| a.name.cmp(&b.name));
            Ok(Page { objects, next: None })
        }
        .boxed()
    }

    fn delete_object(
        &self, name: String, when: Option<Etag>,
    ) -> FutureResult<Result<(), Option<Etag>>> {
        tracing::trace!("deleting object: {name}");
        let container = self.clone();

        async move {
            let mut filter = bson::doc! { "_id": &name };
            if let Some(etag) = &when {
                filter.insert("etag", etag.as_str());
            }
            let deleted =
                container.collection.delete_one(filter).await.context("deleting object")?;
            if when.is_some() && deleted.deleted_count == 0 {
                return Ok(Err(container.current_etag(&name).await?));
            }
            Ok(Ok(()))
        }
        .boxed()
    }

    fn has_object(&self, name: String) -> FutureResult<bool> {
        tracing::trace!("checking existence of object: {name}");
        let container = self.clone();

        async move { Ok(container.info_of(&name).await?.is_some()) }.boxed()
    }

    fn object_info(&self, name: String) -> FutureResult<Option<ObjectMetadata>> {
        tracing::trace!("getting object info: {name}");
        let container = self.clone();

        async move { Ok(container.info_of(&name).await?.map(BlobInfo::metadata)) }.boxed()
    }
}

// `DuplicateKey`: a document already holds the `_id`
fn duplicate_key(err: &mongodb::error::Error) -> bool {
    matches!(
        err.kind.as_ref(),
        ErrorKind::Write(WriteFailure::WriteError(write)) if write.code == 11000
    )
}
