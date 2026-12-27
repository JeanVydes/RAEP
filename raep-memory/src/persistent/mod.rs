//! Local persistent WAL-and-checkpoint implementation of [`DurableSessionJournal`].

mod codec;
mod contract;
mod wal;

use std::{
    num::NonZeroUsize,
    path::Path,
    sync::{Mutex, MutexGuard},
};

use raep_ports::DurableStorageError;
use raep_types::Domain;

use crate::journal::{Durability, State};
use wal::Storage;

pub(crate) struct Inner<D: Domain> {
    pub(crate) state: State<D>,
    storage: Storage,
}

/// Exclusive local persistent implementation of [`raep_ports::DurableSessionJournal`].
///
/// Reuses the exact state machine and invariants of [`crate::MemoryJournal`] while
/// persisting every committed mutation to a SHA-256-checksummed write-ahead log
/// before publishing it in memory, with periodic atomic checkpoints. Opening the
/// same directory concurrently from another handle or process fails with
/// [`DurableStorageError::LeaseHeld`].
pub struct PersistentJournal<D: Domain> {
    inner: Mutex<Inner<D>>,
    max_entries: NonZeroUsize,
    max_operations: NonZeroUsize,
}

impl<D: Domain> std::fmt::Debug for PersistentJournal<D> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PersistentJournal")
            .field("max_entries", &self.max_entries)
            .field("max_operations", &self.max_operations)
            .finish_non_exhaustive()
    }
}

impl<D: Domain> PersistentJournal<D> {
    /// Declares this adapter's durability.
    pub const DURABILITY: Durability = Durability::Persistent;

    /// Opens or creates a persistent local journal under `dir` with exclusive ownership.
    ///
    /// Rejects concurrent owners with [`DurableStorageError::LeaseHeld`] and rejects
    /// corrupt checksums, truncated frames, unsupported format versions, or mismatched
    /// domain identities with [`DurableStorageError::Integrity`] without modifying files.
    pub fn open(
        dir: impl AsRef<Path>,
        max_entries: NonZeroUsize,
        max_operations: NonZeroUsize,
    ) -> Result<Self, DurableStorageError> {
        let (storage, state) = Storage::open::<D>(dir.as_ref().to_path_buf())?;
        Ok(Self {
            inner: Mutex::new(Inner { state, storage }),
            max_entries,
            max_operations,
        })
    }

    pub(crate) fn lock(&self) -> MutexGuard<'_, Inner<D>> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn mutate<T>(
        &self,
        apply: impl FnOnce(&mut State<D>) -> Result<T, DurableStorageError>,
    ) -> Result<T, DurableStorageError> {
        let mut guard = self.lock();
        let mut next = guard.state.clone();
        let output = apply(&mut next)?;
        guard.storage.commit(&next)?;
        guard.state = next;
        Ok(output)
    }
}
