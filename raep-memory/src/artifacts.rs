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

    fn read<'a>(
        &'a self,
        id: &'a str,
        offset: u64,
        max_bytes: usize,
    ) -> raep_ports::BoxFuture<'a, Result<Option<raep_ports::ArtifactRead>, Self::Error>> {
        Box::pin(async move {
            let Some((mime_type, bytes)) = self.artifacts.get(id) else {
                return Ok(None);
            };
            let len = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
            if offset > len {
                return Err(MemoryArtifactError::InvalidRange {
                    start: offset,
                    end: offset,
                    len,
                });
            }
            let start = usize::try_from(offset).unwrap_or(usize::MAX);
            let end = start.saturating_add(max_bytes).min(bytes.len());
            let window = bytes.get(start..end).unwrap_or_default().to_vec();
            Ok(Some(raep_ports::ArtifactRead {
                id: id.to_owned(),
                mime_type: Some(mime_type.clone()),
                bytes: window,
                offset,
                total_bytes: len,
                has_more: u64::try_from(end).unwrap_or(u64::MAX) < len,
            }))
        })
    }
}
