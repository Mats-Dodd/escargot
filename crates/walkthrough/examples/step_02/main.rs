//! Benchmark entry point for step 2 (manifest-as-pointer KV).

mod manifest_as_pointer;

use std::sync::Arc;

use anyhow::Result;
use kv::Kv;
use object_storage::{ObjectStore, path::Path};

use manifest_as_pointer::ManifestAsPointerKv;

#[tokio::main]
async fn main() -> Result<()> {
    bench::run_from_env(|store: Arc<dyn ObjectStore>, prefix: Path| {
        let kv: Arc<dyn Kv + Send + Sync> = Arc::new(ManifestAsPointerKv::new(store, prefix));
        kv
    })
    .await
}
