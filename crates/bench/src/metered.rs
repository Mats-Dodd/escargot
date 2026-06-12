//! An [`ObjectStore`] decorator that tallies request counts and byte volume.
//!
//! `object_store` exposes no per-request counters, so we wrap the real store
//! and count the operations that flow through it. The counts are *logical
//! object-store operations*; for the small datasets in this walkthrough they
//! map 1:1 to S3 requests (list pagination is the only case where they would
//! diverge, and our key counts never trigger it).

use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use object_storage::{
    CopyOptions, Error as StoreError, GetOptions, GetResult, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
    Result, path::Path,
};

/// Saturating `usize -> u64`, infallible on every target we build for.
pub(crate) fn as_u64(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

/// Atomic tallies accumulated by a [`MeteredStore`].
#[derive(Debug, Default)]
pub struct Metrics {
    get_requests: AtomicU64,
    put_requests: AtomicU64,
    delete_requests: AtomicU64,
    list_requests: AtomicU64,
    cas_conflicts: AtomicU64,
    bytes_up: AtomicU64,
    bytes_down: AtomicU64,
}

/// A point-in-time, plain-data copy of [`Metrics`].
#[derive(Debug, Clone, Copy)]
pub struct MetricsSnapshot {
    /// Number of GET requests issued.
    pub get_requests: u64,
    /// Number of PUT requests issued (includes CAS retries).
    pub put_requests: u64,
    /// Number of objects deleted.
    pub delete_requests: u64,
    /// Number of LIST operations issued.
    pub list_requests: u64,
    /// Conditional PUTs rejected with `412 Precondition Failed` (lost CAS races).
    pub cas_conflicts: u64,
    /// Bytes uploaded in PUT payloads.
    pub bytes_up: u64,
    /// Bytes downloaded in GET responses.
    pub bytes_down: u64,
}

impl Metrics {
    /// Reads the current counter values.
    pub fn snapshot(&self) -> MetricsSnapshot {
        MetricsSnapshot {
            get_requests: self.get_requests.load(Ordering::Relaxed),
            put_requests: self.put_requests.load(Ordering::Relaxed),
            delete_requests: self.delete_requests.load(Ordering::Relaxed),
            list_requests: self.list_requests.load(Ordering::Relaxed),
            cas_conflicts: self.cas_conflicts.load(Ordering::Relaxed),
            bytes_up: self.bytes_up.load(Ordering::Relaxed),
            bytes_down: self.bytes_down.load(Ordering::Relaxed),
        }
    }
}

/// Wraps an [`ObjectStore`], counting requests and bytes that pass through it.
#[derive(Debug)]
pub struct MeteredStore {
    inner: Arc<dyn ObjectStore>,
    metrics: Arc<Metrics>,
}

impl MeteredStore {
    /// Wraps `inner` with a fresh set of counters.
    pub fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            metrics: Arc::new(Metrics::default()),
        }
    }

    /// A handle to the shared counters, readable while the store is in use.
    pub fn metrics(&self) -> Arc<Metrics> {
        Arc::clone(&self.metrics)
    }
}

impl fmt::Display for MeteredStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MeteredStore({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for MeteredStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.metrics.put_requests.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .bytes_up
            .fetch_add(as_u64(payload.content_length()), Ordering::Relaxed);
        let result = self.inner.put_opts(location, payload, opts).await;
        if matches!(
            result,
            Err(StoreError::Precondition { .. } | StoreError::AlreadyExists { .. })
        ) {
            self.metrics.cas_conflicts.fetch_add(1, Ordering::Relaxed);
        }
        result
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.metrics.get_requests.fetch_add(1, Ordering::Relaxed);
        let result = self.inner.get_opts(location, options).await?;
        let downloaded = result.range.end.saturating_sub(result.range.start);
        self.metrics
            .bytes_down
            .fetch_add(downloaded, Ordering::Relaxed);
        Ok(result)
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        self.metrics
            .get_requests
            .fetch_add(as_u64(ranges.len()), Ordering::Relaxed);
        let downloaded: u64 = ranges.iter().map(|r| r.end.saturating_sub(r.start)).sum();
        self.metrics
            .bytes_down
            .fetch_add(downloaded, Ordering::Relaxed);
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let metrics = Arc::clone(&self.metrics);
        self.inner
            .delete_stream(locations)
            .inspect(move |result| {
                if result.is_ok() {
                    metrics.delete_requests.fetch_add(1, Ordering::Relaxed);
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.metrics.list_requests.fetch_add(1, Ordering::Relaxed);
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.metrics.list_requests.fetch_add(1, Ordering::Relaxed);
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.metrics.list_requests.fetch_add(1, Ordering::Relaxed);
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}
