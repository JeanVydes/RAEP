//! Local persistent WAL-and-checkpoint implementation of [`DurableSessionJournal`].

mod codec;
mod contract;
mod wal;
mod worker;

use std::{num::NonZeroUsize, path::Path, sync::Arc};

use raep_ports::DurableStorageError;
use raep_types::Domain;

use crate::journal::{Durability, State};
use wal::Storage;
use worker::{DispatchFuture, Worker};

pub(crate) struct Inner<D: Domain> {
    pub(crate) state: State<D>,
    storage: Storage,
}

/// Exclusive local persistent implementation of [`raep_ports::DurableSessionJournal`].
///
/// Reuses the exact state machine and invariants of [`crate::MemoryJournal`] while
/// isolating blocking filesystem I/O onto a dedicated OS worker thread, syncing
/// SHA-256-checksummed WAL frames before publishing state in memory, poisoning the
/// writer on ambiguous I/O failures, and compacting atomically into `checkpoint.json`.
pub struct PersistentJournal<D: Domain> {
    worker: Arc<Worker<D>>,
    max_entries: NonZeroUsize,
    max_operations: NonZeroUsize,
}

impl<D: Domain> Drop for PersistentJournal<D> {
    fn drop(&mut self) {
        self.worker.shutdown();
    }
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
        let worker = Worker::spawn(Inner { state, storage })?;
        Ok(Self {
            worker,
            max_entries,
            max_operations,
        })
    }

    fn read<T: Send + 'static>(
        &self,
        op: impl FnOnce(&State<D>) -> Result<T, DurableStorageError> + Send + 'static,
    ) -> DispatchFuture<D, T> {
        DispatchFuture::new(Arc::clone(&self.worker), move |inner| {
            inner.storage.ensure_healthy()?;
            op(&inner.state)
        })
    }

    fn mutate<T: Send + 'static>(
        &self,
        apply: impl FnOnce(&mut State<D>) -> Result<T, DurableStorageError> + Send + 'static,
    ) -> DispatchFuture<D, T> {
        DispatchFuture::new(Arc::clone(&self.worker), move |inner| {
            inner.storage.ensure_healthy()?;
            let mut next = inner.state.clone();
            let output = apply(&mut next)?;
            inner.storage.append_durable(&next)?;
            inner.state = next;
            inner.storage.maybe_compact(&inner.state);
            Ok(output)
        })
    }
}

#[cfg(test)]
#[path = "../../tests/private/persistent_faults.rs"]
mod fault_tests;
