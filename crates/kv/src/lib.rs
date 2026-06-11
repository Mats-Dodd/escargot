//! A minimal, storage-agnostic key/value abstraction.
//!
//! [`Kv`] exposes the four primitive operations a key/value store needs;
//! implementations decide how keys and values are persisted and map their
//! backend failures onto [`KvError`].
//!
//! The trait is `dyn`-compatible (via [`async_trait`]) so callers can hold a
//! `Box<dyn Kv>` / `Arc<dyn Kv>` and swap implementations at runtime.

use async_trait::async_trait;
use bytes::Bytes;

/// Error returned by [`Kv`] operations.
///
/// Absence is never an error: a missing key yields `Ok(None)` from
/// [`Kv::get`], an idempotent `Ok(())` from [`Kv::delete`], and an empty list
/// from [`Kv::list`].
#[derive(Debug, thiserror::Error)]
pub enum KvError {
    /// A write could not be committed because the store changed concurrently.
    #[error("write conflict")]
    Conflict,

    /// Stored data could not be decoded into the expected shape.
    #[error("corrupt data: {0}")]
    Corrupt(#[source] Box<dyn std::error::Error + Send + Sync>),

    /// The underlying storage backend failed.
    #[error("backend failure: {0}")]
    Backend(#[source] Box<dyn std::error::Error + Send + Sync>),
}

/// A simple key/value store.
#[async_trait]
pub trait Kv {
    /// Returns the value stored at `key`, or `None` if it is absent.
    async fn get(&self, key: &str) -> Result<Option<Bytes>, KvError>;

    /// Stores `value` at `key`, overwriting any existing value.
    async fn put(&self, key: &str, value: Bytes) -> Result<(), KvError>;

    /// Removes `key` and its value. Removing an absent key is not an error.
    async fn delete(&self, key: &str) -> Result<(), KvError>;

    /// Returns every key that begins with `prefix`, in sorted order.
    async fn list(&self, prefix: &str) -> Result<Vec<String>, KvError>;
}
