//! Fault-injection and I/O-isolation tests for [`super::PersistentJournal`].

use std::{num::NonZeroUsize, path::PathBuf, thread};

use futures_lite::future::block_on;
use raep_ports::DurableStorageError;
use raep_reference::{Domain, ReferenceDomain, SessionId};

use super::wal::{FaultKind, Storage, CHECKPOINT_INTERVAL};
use super::PersistentJournal;

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!(
            "raep-faults-{label}-{}-{nanos}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn nz(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

#[test]
fn wal_sync_failure_poisons_writer_and_reopen_reconciles() {
    let dir = TempDir::new("sync-poison");
    let (mut storage, mut state) = Storage::open::<ReferenceDomain>(dir.0.clone()).unwrap();
    let s1 = SessionId::new("ok-1").unwrap();
    state.acquire(s1.as_str(), "owner", 60_000).unwrap();
    storage.append_durable(&state).unwrap();
    assert!(!storage.is_poisoned());

    storage.set_fault(Some(FaultKind::WalSync));
    let s2 = SessionId::new("ambiguous-2").unwrap();
    state.acquire(s2.as_str(), "owner", 60_000).unwrap();
    assert!(matches!(
        storage.append_durable(&state),
        Err(DurableStorageError::Backend(_))
    ));
    assert!(storage.is_poisoned());

    assert!(matches!(
        storage.ensure_healthy(),
        Err(DurableStorageError::Backend(_))
    ));
    assert!(matches!(
        storage.append_durable(&state),
        Err(DurableStorageError::Backend(_))
    ));
    drop(storage);

    let (_reopened, recovered) = Storage::open::<ReferenceDomain>(dir.0.clone()).unwrap();
    assert!(recovered.leases.contains_key(s1.as_str()));
    assert!(recovered.leases.contains_key(s2.as_str()));
}

#[test]
fn compaction_stage_failure_keeps_committed_state_in_ram_and_wal() {
    let dir = TempDir::new("compact-fail");
    let (mut storage, mut state) = Storage::open::<ReferenceDomain>(dir.0.clone()).unwrap();
    std::fs::create_dir(dir.0.join("checkpoint.json.tmp")).unwrap();

    for i in 1..=CHECKPOINT_INTERVAL {
        let name = format!("s-{i}");
        state.acquire(&name, "owner", 60_000).unwrap();
        storage.append_durable(&state).unwrap();
        storage.maybe_compact(&state);
    }
    assert!(!storage.is_poisoned());
    assert!(state.leases.contains_key("s-64"));
    drop(storage);

    let (_reopened, recovered) = Storage::open::<ReferenceDomain>(dir.0.clone()).unwrap();
    assert!(recovered.leases.contains_key("s-64"));
    assert_eq!(recovered.leases.len(), 64);
}

#[test]
fn truncate_failure_after_checkpoint_poisons_future_appends_only() {
    let dir = TempDir::new("truncate-poison");
    let (mut storage, mut state) = Storage::open::<ReferenceDomain>(dir.0.clone()).unwrap();
    for i in 1..=CHECKPOINT_INTERVAL {
        let name = format!("t-{i}");
        state.acquire(&name, "owner", 60_000).unwrap();
        storage.append_durable(&state).unwrap();
        if i == CHECKPOINT_INTERVAL {
            storage.set_fault(Some(FaultKind::WalTruncate));
        }
        storage.maybe_compact(&state);
    }
    assert!(storage.is_poisoned());
    assert!(matches!(
        storage.ensure_healthy(),
        Err(DurableStorageError::Backend(_))
    ));
    drop(storage);

    let (_reopened, recovered) = Storage::open::<ReferenceDomain>(dir.0.clone()).unwrap();
    assert!(recovered.leases.contains_key("t-64"));
    assert_eq!(recovered.leases.len(), 64);
}

#[test]
fn persistent_journal_runs_io_off_caller_thread() {
    let dir = TempDir::new("worker-thread");
    let _ = ReferenceDomain::identity().unwrap();
    let journal = PersistentJournal::<ReferenceDomain>::open(&dir.0, nz(8), nz(8)).unwrap();
    let caller = thread::current().id();
    let worker_id = block_on(journal.mutate(move |state| {
        state.acquire("off-thread", "owner", 60_000)?;
        Ok(thread::current().id())
    }))
    .unwrap();
    assert_ne!(caller, worker_id);
}
