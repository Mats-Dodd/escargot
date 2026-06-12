//! Step 2: split the data out of the manifest.
//!
//! The manifest stops *being* the data and becomes a small, ordered list of
//! pointers to immutable **segment** objects. A write uploads one new segment
//! (write-once, never mutated) and then CAS-appends its pointer to the
//! manifest. Reads merge segments newest-first; a delete writes a tombstone.
//!
//! This knocks down the *byte* wall — a write now uploads one small value plus
//! a tiny manifest append, not the whole dataset. It does **not** touch the
//! *contention* wall (every writer still races on the one manifest), and it
//! deliberately creates read-amplification (reads scan the segment list),
//! which is what later steps tear down with compaction and indexes.

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use kv::{Kv, KvError};
use object_storage::{
    Error as StoreError, ObjectStore, ObjectStoreExt, PutMode, UpdateVersion, path::Path,
};
use serde::{Deserialize, Serialize};

/// Retries for a lost compare-and-swap before reporting a conflict.
const MAX_RETRIES: usize = 16;

/// Source of unique, immutable segment object names.
///
/// Naming is a dependency, not an ambient global: injecting it keeps the store
/// deterministic to test and lets us later swap in content-addressing.
trait SegmentIds: Send + Sync + fmt::Debug {
    /// Returns a fresh identifier, unique for the lifetime of this source.
    fn next(&self) -> String;
}

/// A monotonic counter; unique because all writers share one instance.
#[derive(Debug, Default)]
struct CounterIds(AtomicU64);

impl SegmentIds for CounterIds {
    fn next(&self) -> String {
        format!("{:016}", self.0.fetch_add(1, Ordering::Relaxed))
    }
}

/// One immutable record: a value, or a tombstone (`value == None`).
#[derive(Debug, Serialize, Deserialize)]
struct Record {
    key: String,
    value: Option<Vec<u8>>,
}

/// A pointer to an immutable segment, ordered by `seq` (higher is newer).
#[derive(Debug, Serialize, Deserialize)]
struct SegmentRef {
    seq: u64,
    path: String,
}

/// The manifest: an append-only, ordered list of segment pointers.
#[derive(Debug, Default, Serialize, Deserialize)]
struct Manifest {
    segments: Vec<SegmentRef>,
}

/// A key/value store whose manifest only points at immutable segment objects.
#[derive(Debug)]
pub(crate) struct ManifestAsPointerKv {
    store: Arc<dyn ObjectStore>,
    prefix: Path,
    manifest_path: Path,
    ids: Arc<dyn SegmentIds>,
}

impl ManifestAsPointerKv {
    /// Creates a store rooted at `prefix`, with the manifest at
    /// `<prefix>/manifest.json` and segments under `<prefix>/data/`.
    pub(crate) fn new(store: Arc<dyn ObjectStore>, prefix: Path) -> Self {
        let manifest_path = Path::from(format!("{prefix}/manifest.json"));
        Self {
            store,
            prefix,
            manifest_path,
            ids: Arc::new(CounterIds::default()),
        }
    }

    /// Loads the manifest along with its current version, if it exists yet.
    async fn load_manifest(&self) -> Result<(Manifest, Option<UpdateVersion>), KvError> {
        match self.store.get(&self.manifest_path).await {
            Ok(result) => {
                let version = UpdateVersion {
                    e_tag: result.meta.e_tag.clone(),
                    version: result.meta.version.clone(),
                };
                let bytes = result
                    .bytes()
                    .await
                    .map_err(|e| KvError::Backend(Box::new(e)))?;
                let manifest =
                    serde_json::from_slice(&bytes).map_err(|e| KvError::Corrupt(Box::new(e)))?;
                Ok((manifest, Some(version)))
            }
            Err(StoreError::NotFound { .. }) => Ok((Manifest::default(), None)),
            Err(e) => Err(KvError::Backend(Box::new(e))),
        }
    }

    /// Fetches and decodes an immutable segment.
    async fn load_segment(&self, path: &str) -> Result<Record, KvError> {
        let result = self
            .store
            .get(&Path::from(path.to_owned()))
            .await
            .map_err(|e| KvError::Backend(Box::new(e)))?;
        let bytes = result
            .bytes()
            .await
            .map_err(|e| KvError::Backend(Box::new(e)))?;
        serde_json::from_slice(&bytes).map_err(|e| KvError::Corrupt(Box::new(e)))
    }

    /// Uploads `record` as a new immutable segment, then CAS-appends its
    /// pointer to the manifest. The segment is uploaded once; only the cheap
    /// manifest swap is retried under contention.
    async fn append(&self, record: Record) -> Result<(), KvError> {
        let path = Path::from(format!("{}/data/{}.json", self.prefix, self.ids.next()));
        let segment = serde_json::to_vec(&record).expect("record serialization");
        self.store
            .put_opts(&path, segment.into(), PutMode::Create.into())
            .await
            .map_err(|e| KvError::Backend(Box::new(e)))?;
        let path = path.to_string();

        for _ in 0..MAX_RETRIES {
            let (mut manifest, version) = self.load_manifest().await?;
            let seq = manifest.segments.last().map_or(0, |last| last.seq + 1);
            manifest.segments.push(SegmentRef {
                seq,
                path: path.clone(),
            });
            let payload = serde_json::to_vec(&manifest).expect("manifest serialization");
            let mode = match version {
                Some(version) => PutMode::Update(version),
                None => PutMode::Create,
            };

            match self
                .store
                .put_opts(&self.manifest_path, payload.into(), mode.into())
                .await
            {
                Ok(_) => return Ok(()),
                Err(StoreError::Precondition { .. } | StoreError::AlreadyExists { .. }) => {}
                Err(e) => return Err(KvError::Backend(Box::new(e))),
            }
        }

        Err(KvError::Conflict)
    }
}

#[async_trait]
impl Kv for ManifestAsPointerKv {
    async fn get(&self, key: &str) -> Result<Option<Bytes>, KvError> {
        let (manifest, _) = self.load_manifest().await?;
        for segment in manifest.segments.iter().rev() {
            let record = self.load_segment(&segment.path).await?;
            if record.key == key {
                return Ok(record.value.map(Bytes::from));
            }
        }
        Ok(None)
    }

    async fn put(&self, key: &str, value: Bytes) -> Result<(), KvError> {
        self.append(Record {
            key: key.to_owned(),
            value: Some(value.to_vec()),
        })
        .await
    }

    async fn delete(&self, key: &str) -> Result<(), KvError> {
        self.append(Record {
            key: key.to_owned(),
            value: None,
        })
        .await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>, KvError> {
        let (manifest, _) = self.load_manifest().await?;
        let mut seen = HashSet::new();
        let mut keys = Vec::new();
        for segment in manifest.segments.iter().rev() {
            let record = self.load_segment(&segment.path).await?;
            // `seen.insert` runs first for every record so older versions and
            // tombstones still shadow, even when the prefix doesn't match.
            if seen.insert(record.key.clone())
                && record.value.is_some()
                && record.key.starts_with(prefix)
            {
                keys.push(record.key);
            }
        }
        keys.sort();
        Ok(keys)
    }
}
