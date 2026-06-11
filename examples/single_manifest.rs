//! A [`Kv`] implementation that keeps every entry in a single manifest object.
//!
//! Reads load the whole manifest; writes read-modify-write it under a
//! compare-and-swap (`If-Match`) guard, so concurrent writers can't clobber
//! each other.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use kv::{Kv, KvError};
use object_storage::{
    Error as StoreError, ObjectStore, ObjectStoreExt, PutMode, UpdateVersion, memory::InMemory,
    path::Path,
};
use serde::{Deserialize, Serialize};

/// How many times to retry a read-modify-write before giving up with a conflict.
const MAX_RETRIES: usize = 16;

/// The stored manifest: a sorted map of key to raw value bytes.
#[derive(Debug, Default, Serialize, Deserialize)]
struct Manifest {
    entries: BTreeMap<String, Vec<u8>>,
}

/// A key/value store whose entire contents live in one manifest object.
struct SingleManifestKv {
    store: Arc<dyn ObjectStore>,
    location: Path,
}

impl SingleManifestKv {
    fn new(store: Arc<dyn ObjectStore>, location: Path) -> Self {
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

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let kv: Box<dyn Kv> = Box::new(SingleManifestKv::new(
        store,
        Path::from("manifests/single.json"),
    ));

    kv.put("users/ada", Bytes::from_static(b"Ada Lovelace"))
        .await?;
    kv.put("users/alan", Bytes::from_static(b"Alan Turing"))
        .await?;

    let ada = kv.get("users/ada").await?;
    println!(
        "users/ada = {:?}",
        ada.as_deref().map(String::from_utf8_lossy)
    );

    println!("keys under users/: {:?}", kv.list("users/").await?);

    kv.delete("users/alan").await?;
    println!("after delete: {:?}", kv.list("users/").await?);

    Ok(())
}
