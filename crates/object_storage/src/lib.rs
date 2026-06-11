//! Re-export of the [`object_store`] crate.
//!
//! This crate exists so the rest of the workspace depends on `object_storage`
//! rather than the upstream crate directly, giving us a single seam to wrap or
//! swap the implementation later.

pub use object_store::*;
