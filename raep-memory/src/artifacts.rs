#![warn(missing_docs)]

use raep_ports::{ArtifactRef, ArtifactStore};
use std::collections::HashMap;
use thiserror::Error;

/// Failure of a [`MemoryArtifactStore`] operation.
#[derive(Clone, Debug, Error, PartialEq, Eq)]
pub enum MemoryArtifactError {
    /// The requested byte range is inverted or beyond the stored object.
    #[error("invalid artifact range {start}..{end} for {len} bytes")]
    InvalidRange {
        /// Requested start.
        start: u64,
        /// Requested end (exclusive).
        end: u64,
        /// Stored size.
        len: u64,
    },
    /// The artifact id space is exhausted.
    #[error("the artifact id space is exhausted")]
    IdExhausted,
}

/// In-memory artifact store with bounded range reads.
#[derive(Clone, Debug, Default)]
pub struct MemoryArtifactStore {
    artifacts: HashMap<String, (String, Vec<u8>)>,
    next_id: u64,
}

impl ArtifactStore for MemoryArtifactStore {
    type Error = MemoryArtifactError;

    fn put<'a>(
        &'a mut self,
        mime_type: &'a str,
        bytes: &'a [u8],
    ) -> raep_ports::BoxFuture<'a, Result<ArtifactRef, Self::Error>> {
        Box::pin(async move {
            self.next_id = self
                .next_id
                .checked_add(1)
                .ok_or(MemoryArtifactError::IdExhausted)?;
            let id = format!("artifact-{}", self.next_id);
            self.artifacts
                .insert(id.clone(), (mime_type.to_owned(), bytes.to_vec()));
            Ok(ArtifactRef {
                id,
                mime_type: Some(mime_type.to_owned()),
                bytes: u64::try_from(bytes.len()).ok(),
            })
        })
    }

    fn get<'a>(
        &'a self,
        id: &'a str,
        range: Option<std::ops::Range<u64>>,
    ) -> raep_ports::BoxFuture<'a, Result<Option<Vec<u8>>, Self::Error>> {
        Box::pin(async move {
            let Some((_, bytes)) = self.artifacts.get(id) else {
                return Ok(None);
            };
            let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
            let Some(range) = range else {
                return Ok(Some(bytes.clone()));
            };
            if range.start > range.end || range.end > len {
                return Err(MemoryArtifactError::InvalidRange {
                    start: range.start,
                    end: range.end,
                    len,
                });
            }
            let start = usize::try_from(range.start).unwrap_or(usize::MAX);
            let end = usize::try_from(range.end).unwrap_or(usize::MAX);
            Ok(bytes.get(start..end).map(<[u8]>::to_vec))
        })
    }
}
