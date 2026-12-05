//! `wasi-blobstore` backed by a local directory tree.
//!
//! A container is a directory only `create_container` makes. Writes replace
//! files atomically and are serialized per object, across the host processes
//! on one machine, through a lock file in a parallel `blobstore-lock` tree.
//! Reads take no lock. An object's etag is a SHA-256 digest of its bytes,
//! recorded at the same path in a parallel `blobstore-etag` tree beside the
//! file's size and modification time, and digested again once the file no
//! longer matches them.

use std::collections::HashMap;
use std::fs::File;
use std::io::{self, Read as _, Write as _};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, Weak};
use std::time::UNIX_EPOCH;

use anyhow::{Context as _, Result, bail};
use bytes::Bytes;
use omnia::FutureResult;
use omnia_wasi_blobstore::{
    BlobStoreClient, Container, ContainerMetadata, Etag, ObjectMetadata, Page, Precondition,
    missing_container,
};

use crate::{Client, blocking, collect, lock, segment_ok};

pub type ObjectLocks = Arc<Mutex<HashMap<PathBuf, Weak<Mutex<()>>>>>;

impl Client {
    fn container(&self, name: String) -> FsContainer {
        FsContainer {
            dir: self.root.join("blobstore").join(&name),
            etags: self.root.join("blobstore-etag").join(&name),
            lock_dir: self.root.join("blobstore-lock").join(&name),
            locks: Arc::clone(&self.objects),
            name,
        }
    }
}

impl BlobStoreClient for Client {
    fn create_container(&self, name: String) -> FutureResult<Arc<dyn Container>> {
        tracing::trace!("creating container: {name}");
        let client = self.clone();

        blocking(move || {
            let container = client.container(container_name(name)?);
            std::fs::create_dir_all(&container.dir)
                .with_context(|| format!("creating container `{}`", container.name))?;
            Ok(Arc::new(container) as Arc<dyn Container>)
        })
    }

    fn get_container(&self, name: String) -> FutureResult<Arc<dyn Container>> {
        tracing::trace!("getting container: {name}");
        let client = self.clone();

        blocking(move || {
            let container = client.container(container_name(name)?);
            if !container.dir.is_dir() {
                bail!(missing_container(&container.name));
            }
            Ok(Arc::new(container) as Arc<dyn Container>)
        })
    }

    fn delete_container(&self, name: String) -> FutureResult<()> {
        tracing::trace!("deleting container: {name}");
        let client = self.clone();

        blocking(move || {
            let container = client.container(container_name(name)?);
            for dir in [&container.dir, &container.etags] {
                match std::fs::remove_dir_all(dir) {
                    Ok(()) => {}
                    Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                    Err(err) => {
                        return Err(err)
                            .with_context(|| format!("deleting container `{}`", container.name));
                    }
                }
            }
            Ok(())
        })
    }

    fn container_exists(&self, name: String) -> FutureResult<bool> {
        tracing::trace!("checking existence of container: {name}");
        let client = self.clone();

        blocking(move || Ok(client.container(container_name(name)?).dir.is_dir()))
    }
}

fn container_name(name: String) -> Result<String> {
    if segment_ok(&name) {
        Ok(name)
    } else {
        bail!("container name `{name}` must be a plain directory name");
    }
}

#[derive(Clone, Debug)]
struct FsContainer {
    name: String,
    dir: PathBuf,
    etags: PathBuf,
    lock_dir: PathBuf,
    locks: ObjectLocks,
}

impl FsContainer {
    // Runs `task` on the object's path holding its in-memory lock, then its
    // lock file. The in-memory lock keeps one process's guarantee where a
    // network filesystem emulates file locks per process.
    fn exclusive<T>(&self, name: &str, task: impl FnOnce(&Path) -> Result<T>) -> Result<T> {
        let path = object_path(&self.dir, name)?;
        let lock = self.object_lock(&path);
        let _guard = lock.lock().expect("object lock poisoned");
        let _file = lock::exclusive(&self.lock_dir, name)?;
        task(&path)
    }

    fn object_lock(&self, path: &Path) -> Arc<Mutex<()>> {
        let mut locks = self.locks.lock().expect("object lock registry poisoned");
        if let Some(existing) = locks.get(path).and_then(Weak::upgrade) {
            return existing;
        }
        locks.retain(|_, weak| weak.strong_count() > 0);
        let lock = Arc::new(Mutex::new(()));
        locks.insert(path.to_path_buf(), Arc::downgrade(&lock));
        lock
    }

    // A name that is not a file, such as one deleted since it was listed, is
    // absent. A record that no longer matches the file is replaced without
    // the object's lock, and one that cannot be written is skipped: a stale
    // or missing record only costs a later digest.
    fn stat(&self, name: String) -> Result<Option<ObjectMetadata>> {
        let path = object_path(&self.dir, &name)?;
        let mut file = match File::open(&path) {
            Ok(file) => file,
            Err(err) if err.kind() == io::ErrorKind::NotFound || path.is_dir() => return Ok(None),
            Err(err) => return Err(err).with_context(|| format!("reading object `{name}`")),
        };
        let meta = file.metadata().with_context(|| format!("reading object `{name}`"))?;
        if !meta.is_file() {
            return Ok(None);
        }

        let stamp = Stamp::of(&meta);
        let recorded = stamp.and_then(|stamp| self.recorded(&name, stamp));
        let etag = if let Some(etag) = recorded {
            etag
        } else {
            let mut data = Vec::new();
            file.read_to_end(&mut data).with_context(|| format!("reading object `{name}`"))?;
            let etag = Etag::of(&data);
            if let Some(stamp) = stamp
                && let Err(err) = self.record(&name, stamp, &etag)
            {
                tracing::debug!("skipping the etag record of `{name}`: {err:#}");
            }
            etag
        };

        let modified_at = meta
            .modified()
            .ok()
            .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
            .map_or(0, |elapsed| elapsed.as_secs());
        Ok(Some(ObjectMetadata::new(name, meta.len(), modified_at, etag)))
    }

    // An unreadable or mismatched record reads as none, so the object is
    // digested again.
    fn recorded(&self, name: &str, stamp: Stamp) -> Option<Etag> {
        let text = std::fs::read_to_string(object_path(&self.etags, name).ok()?).ok()?;
        let mut fields = text.split_whitespace();
        let size = fields.next()?.parse().ok()?;
        let modified = fields.next()?.parse().ok()?;
        let etag = fields.next()?;
        (Stamp { size, modified } == stamp && fields.next().is_none())
            .then(|| Etag::from(etag.to_owned()))
    }

    fn record(&self, name: &str, stamp: Stamp, etag: &Etag) -> Result<()> {
        let path = object_path(&self.etags, name)?;
        if let Some(parent) = path.parent() {
            self.record_parents(parent)
                .with_context(|| format!("creating parents for the etag of `{name}`"))?;
        }
        let record = format!("{} {} {}\n", stamp.size, stamp.modified, etag.as_str());
        let mut temp = tempfile::NamedTempFile::new_in(&self.etags)
            .with_context(|| format!("creating temp file for the etag of `{name}`"))?;
        temp.write_all(record.as_bytes())
            .with_context(|| format!("writing the etag of `{name}`"))?;
        temp.as_file().sync_all().with_context(|| format!("syncing the etag of `{name}`"))?;
        temp.persist(&path)
            .map_err(|err| err.error)
            .with_context(|| format!("persisting the etag of `{name}`"))?;
        Ok(())
    }

    // The object tree holds a directory wherever a record needs one, so a
    // file in the way is a record that outlived its object, as a crash or a
    // stat racing a delete leaves one.
    fn record_parents(&self, parent: &Path) -> io::Result<()> {
        if std::fs::create_dir_all(parent).is_ok() {
            return Ok(());
        }
        let mut ancestor = self.etags.clone();
        for segment in parent.strip_prefix(&self.etags).unwrap_or(parent) {
            ancestor.push(segment);
            if ancestor.symlink_metadata().is_ok_and(|meta| meta.is_file()) {
                std::fs::remove_file(&ancestor)?;
            }
        }
        std::fs::create_dir_all(parent)
    }
}

impl Container for FsContainer {
    fn info(&self) -> Result<ContainerMetadata> {
        let meta = std::fs::metadata(&self.dir)
            .with_context(|| format!("reading container `{}`", self.name))?;
        let created_at = meta
            .created()
            .or_else(|_err| meta.modified())
            .ok()
            .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
            .map_or(0, |elapsed| elapsed.as_secs());
        Ok(ContainerMetadata { created_at })
    }

    fn get_data(&self, name: String, range: Range<u64>) -> FutureResult<Option<Bytes>> {
        tracing::trace!("getting object: {name} from container: {}", self.name);
        let dir = self.dir.clone();

        blocking(move || {
            let path = object_path(&dir, &name)?;
            let data = match std::fs::read(&path) {
                Ok(data) => Bytes::from(data),
                Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
                Err(err) => return Err(err).with_context(|| format!("reading object `{name}`")),
            };

            let len = data.len();
            let clamp = |bound: u64| usize::try_from(bound).map_or(len, |bound| bound.min(len));
            let end = clamp(range.end);
            Ok(Some(data.slice(clamp(range.start).min(end)..end)))
        })
    }

    fn write_data(
        &self, name: String, data: Bytes, when: Option<Precondition>,
    ) -> FutureResult<Result<Etag, Option<Etag>>> {
        tracing::trace!("writing object: {name} to container: {}", self.name);
        let container = self.clone();

        blocking(move || {
            if !container.dir.is_dir() {
                bail!(missing_container(&container.name));
            }

            container.exclusive(&name, |path| {
                if let Some(when) = when {
                    let current = container.stat(name.clone())?.map(|object| object.etag);
                    if !when.holds(current.as_ref()) {
                        return Ok(Err(current));
                    }
                }

                // record the etag before the rename publishes the bytes, so a
                // crash between the two leaves a record the old file fails
                if let Some(parent) = path.parent() {
                    std::fs::create_dir_all(parent)
                        .with_context(|| format!("creating parents for object `{name}`"))?;
                }
                let mut temp = tempfile::NamedTempFile::new_in(&container.dir)
                    .with_context(|| format!("creating temp file for object `{name}`"))?;
                temp.write_all(&data).with_context(|| format!("writing object `{name}`"))?;
                temp.as_file().sync_all().with_context(|| format!("syncing object `{name}`"))?;
                let etag = Etag::of(&data);
                let meta = temp
                    .as_file()
                    .metadata()
                    .with_context(|| format!("reading object `{name}`"))?;
                if let Some(stamp) = Stamp::of(&meta) {
                    container.record(&name, stamp, &etag)?;
                }

                temp.persist(path).with_context(|| format!("persisting object `{name}`"))?;
                Ok(Ok(etag))
            })
        })
    }

    fn list_objects(&self, prefix: String, after: Option<String>) -> FutureResult<Page> {
        tracing::trace!("listing objects in container: {}", self.name);
        let container = self.clone();

        blocking(move || {
            let mut names = collect(&container.dir, "")?;
            names.retain(|name| {
                name.starts_with(&prefix) && after.as_ref().is_none_or(|after| name > after)
            });
            names.sort_unstable();
            let objects = names
                .into_iter()
                .map(|name| container.stat(name))
                .filter_map(Result::transpose)
                .collect::<Result<_>>()?;
            Ok(Page { objects, next: None })
        })
    }

    fn delete_object(
        &self, name: String, when: Option<Etag>,
    ) -> FutureResult<Result<(), Option<Etag>>> {
        tracing::trace!("deleting object: {name} from container: {}", self.name);
        let container = self.clone();

        blocking(move || {
            container.exclusive(&name, |path| {
                if let Some(when) = when {
                    let current = container.stat(name.clone())?.map(|object| object.etag);
                    if current.as_ref() != Some(&when) {
                        return Ok(Err(current));
                    }
                }

                for path in [path.to_path_buf(), object_path(&container.etags, &name)?] {
                    match std::fs::remove_file(&path) {
                        Ok(()) => {}
                        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                        Err(err) => {
                            return Err(err).with_context(|| format!("deleting object `{name}`"));
                        }
                    }
                }
                Ok(Ok(()))
            })
        })
    }

    fn has_object(&self, name: String) -> FutureResult<bool> {
        tracing::trace!("checking existence of object: {name} in container: {}", self.name);
        let dir = self.dir.clone();

        blocking(move || Ok(object_path(&dir, &name)?.is_file()))
    }

    fn object_info(&self, name: String) -> FutureResult<Option<ObjectMetadata>> {
        tracing::trace!("getting info for object: {name} in container: {}", self.name);
        let container = self.clone();

        blocking(move || container.stat(name))
    }
}

// The size and modification time, in nanoseconds, a record was taken at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Stamp {
    size: u64,
    modified: u128,
}

impl Stamp {
    // A filesystem that keeps no modification time gets no record, so each
    // stat digests the object.
    fn of(meta: &std::fs::Metadata) -> Option<Self> {
        let modified = meta.modified().ok()?.duration_since(UNIX_EPOCH).ok()?.as_nanos();
        Some(Self {
            size: meta.len(),
            modified,
        })
    }
}

fn object_path(dir: &Path, name: &str) -> Result<PathBuf> {
    if !name.is_empty() && name.split('/').all(segment_ok) {
        Ok(dir.join(name))
    } else {
        bail!("object name `{name}` must be a container-relative path");
    }
}
