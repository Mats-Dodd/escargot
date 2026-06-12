//! Step 1: the entire store lives in one manifest object, mutated under CAS.
//!
//! Every write read-modify-writes the whole manifest behind an `If-Match`
//! guard. It is correct and contention-safe, but each write rewrites the
//! entire dataset and every writer races on the same object — the two walls
//! the rest of the walkthrough tears down.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use kv::{Kv, KvError};
use object_storage::{
    Error as StoreError, ObjectStore, ObjectStoreExt, PutMode, UpdateVersion, path::Path,
};
use serde::{Deserialize, Serialize};

/// Retries for a lost compare-and-swap before reporting a conflict.
const MAX_RETRIES: usize = 16;

/// The stored manifest: a sorted map of key to raw value bytes.
#[derive(Debug, Default, Serialize, Deserialize)]
struct Manifest {
    entries: BTreeMap<String, Vec<u8>>,
}

/// A key/value store whose entire contents live in one manifest object.
#[derive(Debug)]
pub(crate) struct SingleManifestKv {
    store: Arc<dyn ObjectStore>,
    location: Path,
}

impl SingleManifestKv {
    /// Creates a store backed by the manifest object at `location`.
    pub(crate) fn new(store: Arc<dyn ObjectStore>, location: Path) -> Self {
        Self { store, location }
    }

    /// Loads the manifest along with its current version, if it exists yet.
    async fn load(&self) -> Result<(Manifest, Option<UpdateVersion>), KvError> {
        match self.store.get(&self.location).await {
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

    /// Read-modify-writes the manifest, retrying on a lost CAS race up to
    /// [`MAX_RETRIES`] times before reporting [`KvError::Conflict`].
    async fn mutate(&self, change: impl Fn(&mut Manifest)) -> Result<(), KvError> {
        for _ in 0..MAX_RETRIES {
            let (mut manifest, version) = self.load().await?;
            change(&mut manifest);
            // Serializing our own manifest type cannot fail; a failure here is a
            // broken invariant, not a runtime condition callers can handle.
            let payload = serde_json::to_vec(&manifest).expect("manifest serialization");
            let mode = match version {
                Some(version) => PutMode::Update(version),
                None => PutMode::Create,
            };

            match self
                .store
                .put_opts(&self.location, payload.into(), mode.into())
                .await
            {
                Ok(_) => return Ok(()),
                // Lost the CAS race: reload and retry.
                Err(StoreError::Precondition { .. } | StoreError::AlreadyExists { .. }) => {}
                Err(e) => return Err(KvError::Backend(Box::new(e))),
            }
        }

        Err(KvError::Conflict)
    }
}

#[async_trait]
impl Kv for SingleManifestKv {
    async fn get(&self, key: &str) -> Result<Option<Bytes>, KvError> {
        let (manifest, _) = self.load().await?;
        Ok(manifest.entries.get(key).cloned().map(Bytes::from))
    }

    async fn put(&self, key: &str, value: Bytes) -> Result<(), KvError> {
        let key = key.to_owned();
        let value = value.to_vec();
        self.mutate(move |manifest| {
            manifest.entries.insert(key.clone(), value.clone());
        })
        .await
    }

    async fn delete(&self, key: &str) -> Result<(), KvError> {
        self.mutate(|manifest| {
            manifest.entries.remove(key);
        })
        .await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<String>, KvError> {
        let (manifest, _) = self.load().await?;
        Ok(manifest
            .entries
            .keys()
            .filter(|key| key.starts_with(prefix))
            .cloned()
            .collect())
    }
}
