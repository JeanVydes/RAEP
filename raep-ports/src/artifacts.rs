#![warn(missing_docs)]

//! Artifact storage port.
//!
//! One contract for uploads, output parts and snapshots. There is deliberately
//! no second, range-less artifact trait: a reader either gets the whole object
//! or an explicit bounded range, and every read is bounded by the caller's
//! buffer budget.

use crate::{AdapterError, BoxFuture};

/// Immutable artifact reference returned by an artifact adapter.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ArtifactRef {
    /// Opaque adapter-owned identifier.
    pub id: String,
    /// MIME type, if known.
    pub mime_type: Option<String>,
    /// Size in bytes, if known.
    pub bytes: Option<u64>,
}

/// Storage port for uploads, output parts and snapshots.
pub trait ArtifactStore {
    /// Adapter-specific failure.
    type Error: AdapterError;

    /// Stores bytes and returns an opaque reference.
    fn put<'a>(
        &'a mut self,
        mime_type: &'a str,
        bytes: &'a [u8],
    ) -> BoxFuture<'a, Result<ArtifactRef, Self::Error>>;

    /// Reads a whole artifact or one explicit byte range.
    ///
    /// The adapter must reject a range that is inverted or beyond the stored
    /// size with its typed error, and must never allocate more than the range
    /// it was asked for.
    fn get<'a>(
        &'a self,
        id: &'a str,
        range: Option<std::ops::Range<u64>>,
    ) -> BoxFuture<'a, Result<Option<Vec<u8>>, Self::Error>>;
}
