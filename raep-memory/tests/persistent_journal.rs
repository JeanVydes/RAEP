#![cfg(test)]
use std::num::NonZeroUsize;
use std::path::PathBuf;

use futures_lite::future::block_on;
use raep_core::{Fingerprint, OperationKey};
use raep_memory::{Durability, PersistentJournal};
use raep_ports::{
    DurableAdmission, DurableSessionJournal, DurableStorageError, JournalEntry, ObservationCursor,
    OperationIntent, OperationReservation,
};
use raep_reference::{
    Domain, Envelope, Event, EventPosition, ExecutionAccepted, ExecutionId, ExecutionLifecycle,
    ExecutionObservation, ExecutionObservationPayload, FrameId, InvocationId, Principal,
    ReferenceDomain, ResourceRef, Response, Sequence, SessionId, StreamId, StreamPosition,
    SubjectId,
};

struct TempDir(PathBuf);

impl TempDir {
    fn new(label: &str) -> Self {
        let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
            "persistent-journal-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
    fn path(&self) -> &std::path::Path {
        &self.0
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

fn entry(
    session: &SessionId,
    stream: &StreamId,
    seq: u64,
    execution: &ExecutionId,
) -> JournalEntry<ReferenceDomain> {
    let metadata = EventPosition {
        session: session.clone(),
        position: StreamPosition {
            stream: stream.clone(),
            sequence: Sequence::new(seq).unwrap(),
        },
        request: Some(FrameId::generate()),
    };
    let observation = if seq == 1 {
        ExecutionObservation::Lifecycle(ExecutionLifecycle::Active)
    } else {
        ExecutionObservation::UnknownState {
            state: format!("step-{seq}"),
        }
    };
    let message = Event::Execution(ExecutionObservationPayload {
        execution_id: execution.clone(),
        observation,
    });
    JournalEntry {
        domain: ReferenceDomain::identity().unwrap(),
        envelope: Envelope::new(FrameId::generate(), 1, metadata, message),
        operation: None,
        cursor: Some(ObservationCursor::new(format!("c-{seq}")).unwrap()),
    }
}

fn seed_reservation(
    session: &SessionId,
    key: &OperationKey<raep_reference::ReferenceResource>,
    fp: &Fingerprint,
) -> OperationReservation<ReferenceDomain> {
    let input = raep_reference::Message {
        id: raep_reference::MessageId::generate(),
        content: raep_reference::Content::new(vec![raep_reference::ContentPart::Text(
            "persistent test".into(),
        )])
        .unwrap(),
    };
    OperationReservation {
        allow_effect: true,
        session: session.clone(),
        key: key.clone(),
        fingerprint: fp.clone(),
        now_millis: 100,
        retention_millis: 60_000,
        intent: OperationIntent::Submission {
            input: Box::new(input),
            negotiated: raep_reference::CapabilitySet::new(),
        },
        retry_with_stable_key: false,
    }
}

#[test]
fn persistent_journal_reopens_with_leases_entries_and_receipts() {
    let dir = TempDir::new("reopen");
    assert_eq!(
        PersistentJournal::<ReferenceDomain>::DURABILITY,
        Durability::Persistent
    );
    let session = SessionId::new("sess-persist").unwrap();
    let stream = StreamId::generate();
    let exec = ExecutionId::new("exec-1").unwrap();
    let key = OperationKey::new(
        Principal {
            subject: SubjectId::new("alice").unwrap(),
            tenant: None,
        },
        ResourceRef::Session(session.clone()),
        InvocationId::generate(),
    );
    let fp = Fingerprint::new([7; 32]);
    let first_token = block_on(async {
        let journal =
            PersistentJournal::<ReferenceDomain>::open(dir.path(), nz(32), nz(32)).unwrap();
        let token = journal
            .acquire(session.as_str(), "owner-a", 60_000)
            .await
            .unwrap()
            .fencing_token;
        let reservation = seed_reservation(&session, &key, &fp);
        assert_eq!(
            journal
                .reserve_operation(&reservation, token)
                .await
                .unwrap(),
            DurableAdmission::Fresh
        );
        let accepted = Response::Accepted(ExecutionAccepted {
            execution: exec.clone(),
        });
        journal
            .settle_operation(&session, &key, &fp, &accepted, 100, token)
            .await
            .unwrap();
        journal
            .append(entry(&session, &stream, 1, &exec), token)
            .await
            .unwrap();
        token
    });
    block_on(async {
        let reopened =
            PersistentJournal::<ReferenceDomain>::open(dir.path(), nz(32), nz(32)).unwrap();
        assert_eq!(
            reopened.acquire(session.as_str(), "owner-b", 60_000).await,
            Err(DurableStorageError::LeaseHeld)
        );
        let renewed = reopened
            .acquire(session.as_str(), "owner-a", 60_000)
            .await
            .unwrap();
        assert_eq!(renewed.fencing_token, first_token);
        let recovered = reopened
            .recover(session.as_str(), 32, 65_536, 32, renewed.fencing_token)
            .await
            .unwrap();
        assert_eq!(recovered.stream, stream);
        assert_eq!(recovered.high_water, 1);
        assert_eq!(recovered.entries.len(), 1);
        assert_eq!(recovered.pending_executions.len(), 1);
    });
}

#[test]
fn persistent_journal_enforces_exclusive_lock() {
    let dir = TempDir::new("lock");
    let first = PersistentJournal::<ReferenceDomain>::open(dir.path(), nz(8), nz(8)).unwrap();
    let second = PersistentJournal::<ReferenceDomain>::open(dir.path(), nz(8), nz(8));
    assert!(matches!(second, Err(DurableStorageError::LeaseHeld)));
    drop(first);
    assert!(PersistentJournal::<ReferenceDomain>::open(dir.path(), nz(8), nz(8)).is_ok());
}

#[test]
fn persistent_journal_fails_closed_on_corruption_and_domain_mismatch() {
    let dir = TempDir::new("corrupt");
    let session = SessionId::new("sess-corrupt").unwrap();
    block_on(async {
        let journal = PersistentJournal::<ReferenceDomain>::open(dir.path(), nz(8), nz(8)).unwrap();
        journal
            .acquire(session.as_str(), "owner", 60_000)
            .await
            .unwrap();
    });

    let wal_path = dir.path().join("wal.log");
    let before = std::fs::read_to_string(&wal_path).unwrap();
    let expected_version = ReferenceDomain::identity().unwrap().version.to_string();
    let mismatched = before.replace(
        &format!("\"version\":\"{expected_version}\""),
        "\"version\":\"9.9.9\"",
    );
    assert_ne!(mismatched, before);
    std::fs::write(&wal_path, &mismatched).unwrap();
    let wrong_domain = PersistentJournal::<ReferenceDomain>::open(dir.path(), nz(8), nz(8));
    assert!(matches!(
        wrong_domain,
        Err(DurableStorageError::Integrity(_))
    ));
    assert_eq!(std::fs::read_to_string(&wal_path).unwrap(), mismatched);

    std::fs::write(&wal_path, &before).unwrap();
    let mut corrupted = before.into_bytes();
    let first_o = corrupted.iter_mut().find(|b| **b == b'o').unwrap();
    *first_o = b'x';
    std::fs::write(&wal_path, &corrupted).unwrap();
    let failed = PersistentJournal::<ReferenceDomain>::open(dir.path(), nz(8), nz(8));
    assert!(matches!(failed, Err(DurableStorageError::Integrity(_))));
    assert_eq!(std::fs::read(&wal_path).unwrap(), corrupted);
}

#[test]
fn persistent_journal_compacts_checkpoint_and_reopens_cleanly() {
    let dir = TempDir::new("compact");
    let session = SessionId::new("sess-compact").unwrap();
    let stream = StreamId::generate();
    let exec = ExecutionId::new("exec-compact").unwrap();
    block_on(async {
        let journal =
            PersistentJournal::<ReferenceDomain>::open(dir.path(), nz(128), nz(32)).unwrap();
        let token = journal
            .acquire(session.as_str(), "owner", 60_000)
            .await
            .unwrap()
            .fencing_token;
        let key = OperationKey::new(
            Principal {
                subject: SubjectId::new("alice").unwrap(),
                tenant: None,
            },
            ResourceRef::Session(session.clone()),
            InvocationId::generate(),
        );
        let fp = Fingerprint::new([3; 32]);
        journal
            .reserve_operation(&seed_reservation(&session, &key, &fp), token)
            .await
            .unwrap();
        let accepted = Response::Accepted(ExecutionAccepted {
            execution: exec.clone(),
        });
        journal
            .settle_operation(&session, &key, &fp, &accepted, 1, token)
            .await
            .unwrap();
        for seq in 1..=70_u64 {
            journal
                .append(entry(&session, &stream, seq, &exec), token)
                .await
                .unwrap();
        }
    });
    assert!(dir.path().join("checkpoint.json").is_file());
    block_on(async {
        let reopened =
            PersistentJournal::<ReferenceDomain>::open(dir.path(), nz(128), nz(32)).unwrap();
        let token = reopened
            .acquire(session.as_str(), "owner", 60_000)
            .await
            .unwrap()
            .fencing_token;
        let recovered = reopened
            .recover(session.as_str(), 128, 262_144, 32, token)
            .await
            .unwrap();
        assert_eq!(recovered.high_water, 70);
        assert_eq!(recovered.entries.len(), 70);
        assert_eq!(recovered.stream, stream);
    });
}
