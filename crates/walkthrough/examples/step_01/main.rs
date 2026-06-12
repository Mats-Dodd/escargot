//! Benchmark entry point for step 1 (single-manifest KV).

mod single_manifest;

use std::sync::Arc;

use anyhow::Result;
use kv::Kv;
use object_storage::{ObjectStore, path::Path};

use single_manifest::SingleManifestKv;

#[tokio::main]
async fn main() -> Result<()> {
    bench::run_from_env(|store: Arc<dyn ObjectStore>, prefix: Path| {
        let kv: Arc<dyn Kv + Send + Sync> = Arc::new(SingleManifestKv::new(
            store,
            Path::from(format!("{prefix}/manifest.json")),
        ));
        kv
    })
    .await
}
