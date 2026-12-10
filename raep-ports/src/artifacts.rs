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

/// One bounded read of an artifact.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ArtifactRead {
    /// Opaque adapter-owned identifier.
    pub id: String,
    /// MIME type, if known.
    pub mime_type: Option<String>,
    /// Bytes actually returned.
    pub bytes: Vec<u8>,
    /// Byte offset of the first returned byte.
    pub offset: u64,
    /// Total size of the stored artifact.
    pub total_bytes: u64,
    /// Whether more bytes remain after this read.
    pub has_more: bool,
}

/// Storage port for uploads, output parts and snapshots.
///
/// Uploads and downloads are bounded: a caller always states how many bytes it
/// is willing to hold, so an adapter never allocates an unbounded buffer.
pub trait ArtifactStore {
    /// Adapter-specific failure.
    type Error: AdapterError;

    /// Stores bytes and returns an opaque reference.
    fn put<'a>(
        &'a mut self,
        mime_type: &'a str,
        bytes: &'a [u8],
    ) -> BoxFuture<'a, Result<ArtifactRef, Self::Error>>;

    /// Reads at most `max_bytes` starting at `offset`.
    ///
    /// The adapter must reject an offset beyond the stored size with its
    /// typed error, must never allocate more than `max_bytes`, and reports
    /// whether more bytes remain so a caller can page without guessing.
    fn read<'a>(
        &'a self,
        id: &'a str,
        offset: u64,
        max_bytes: usize,
    ) -> BoxFuture<'a, Result<Option<ArtifactRead>, Self::Error>>;
}
