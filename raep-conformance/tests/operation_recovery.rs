#![cfg(test)]
//! Long operation evidence must survive independently of the replay window.
//! The same assertions exercise the volatile journal and a process-reopened
//! private file fixture, not a new production backend.
#[path = "operation_recovery/case.rs"]
mod case;
#[path = "operation_recovery/claims.rs"]
mod claims;
#[path = "operation_recovery/disclosure.rs"]
mod disclosure;
use case::Case;
mod support;
use futures_lite::future::block_on;
use raep_core::{Fingerprint, OperationKey};
use raep_memory::MemoryJournal;
use raep_ports::{
    DurableAdmission, DurableSessionJournal, DurableStorageError, JournalEntry, OperationIntent,
    OperationReservation,
};
use raep_reference::*;
use std::num::NonZeroUsize;

async fn prepare(journal: &dyn DurableSessionJournal<ReferenceDomain>) {
    for name in ["missing", "produced"] {
        let lease = journal.acquire(name, "before", 60_000).await.unwrap();
        let token = lease.fencing_token;
        let case = Case::open(journal, name, token).await;
        let r = &case.reservation;
        let blocked = OperationReservation::<ReferenceDomain> {
            allow_effect: false,
            ..r.clone()
        };
        assert_eq!(
            journal.reserve_operation(&blocked, token).await.unwrap(),
            DurableAdmission::EffectLimit
        );
        assert_eq!(
            journal.reserve_operation(r, token).await.unwrap(),
            DurableAdmission::Fresh
        );
        assert_eq!(
            journal.reserve_operation(&blocked, token).await.unwrap(),
            DurableAdmission::InFlight
        );
        let mismatch = OperationReservation::<ReferenceDomain> {
            fingerprint: Fingerprint::new([88; 32]),
            ..blocked
        };
        assert_eq!(
            journal.reserve_operation(&mismatch, token).await.unwrap(),
            DurableAdmission::Conflict
        );
        // A combined write must not bypass matching the required final result.
        let bad = journal
            .append_and_settle_operation(
                case.completed(1),
                &r.key,
                &r.fingerprint,
                &case.outcome(),
                101,
                token,
            )
            .await;
        assert!(matches!(bad, Err(DurableStorageError::Integrity(_))));
        assert_eq!(
            journal.reserve_operation(r, token).await.unwrap(),
            DurableAdmission::InFlight
        );
        journal
            .append_and_settle_operation(
                case.phase(1, ExecutionLifecycle::Active),
                &r.key,
                &r.fingerprint,
                &case.outcome(),
                101,
                token,
            )
            .await
            .unwrap();
        if name == "produced" {
            let wrong = OperationContractId {
                version: ContractVersion::new("2").unwrap(),
                ..case.contract.clone()
            };
            assert!(journal.append(case.result(2, wrong), token).await.is_err());
            journal
                .append(case.result(2, case.contract.clone()), token)
                .await
                .unwrap();
            // Evict the result and the lifecycle from a single-item replay window.
            let observation = Event::Execution(ExecutionObservationPayload {
                execution_id: case.execution.clone(),
                observation: ExecutionObservation::UnknownState {
                    state: "working".into(),
                },
            });
            journal
                .append(case.entry(3, observation), token)
                .await
                .unwrap();
        }
        journal.release(&lease).await.unwrap();
    }
}

async fn verify(journal: &dyn DurableSessionJournal<ReferenceDomain>) {
    for name in ["missing", "produced"] {
        let lease = journal.acquire(name, "after", 60_000).await.unwrap();
        let token = lease.fencing_token;
        let mut case = Case::open(journal, name, token).await;
        case.reservation.now_millis = 10_000;
        case.reservation.allow_effect = false;
        // A terminal admission receipt still identifies outstanding work.
        assert_eq!(
            journal
                .reserve_operation(&case.reservation, token)
                .await
                .unwrap(),
            DurableAdmission::Replayed {
                outcome: Box::new(case.outcome())
            }
        );
        let before = journal.recover(name, 1, 4096, 4, token).await.unwrap();
        assert_eq!(before.entries.len(), 1);
        let [pending] = before.pending_executions.as_slice() else {
            panic!("expected one pending execution")
        };
        assert_eq!(pending.last_lifecycle, Some(ExecutionLifecycle::Active));
        let n = before.high_water.checked_add(1).unwrap();
        assert!(journal
            .append(case.phase(n, ExecutionLifecycle::Admitted), token)
            .await
            .is_err());
        let mut missing_cursor = case.phase(
            n,
            ExecutionLifecycle::Settled {
                outcome: ExecutionOutcome::Cancelled,
            },
        );
        missing_cursor.cursor = None;
        assert!(journal.append(missing_cursor, token).await.is_err());
        let valid = if name == "produced" {
            assert_eq!(
                pending.output_cursor.as_ref().unwrap().as_str(),
                "checkpoint-2"
            );
            assert_ne!(pending.output_cursor, pending.cursor);
            assert!(journal
                .append(case.result(n, case.contract.clone()), token)
                .await
                .is_err());
            case.completed(n)
        } else {
            assert!(pending.output_cursor.is_none());
            assert!(journal.append(case.completed(n), token).await.is_err());
            case.phase(
                n,
                ExecutionLifecycle::Settled {
                    outcome: ExecutionOutcome::Cancelled,
                },
            )
        };
        assert_eq!(
            journal.recover(name, 1, 4096, 4, token).await.unwrap(),
            before
        );
        journal.append(valid, token).await.unwrap();
        assert!(journal
            .pending_work(name, 4, token)
            .await
            .unwrap()
            .executions
            .is_empty());
        journal.release(&lease).await.unwrap();
    }
}

#[test]
fn output_evidence_outlives_volatile_replay_retention() {
    let journal = MemoryJournal::<ReferenceDomain>::with_capacity(NonZeroUsize::MIN);
    block_on(prepare(&journal));
    block_on(verify(&journal));
}

#[test]
fn output_evidence_survives_process_restart() {
    const SNAPSHOT: &str = "RAEP_OPERATION_EVIDENCE_TEST_PATH";
    if let Some(path) = std::env::var_os(SNAPSHOT) {
        let journal = support::DurableFixture::open(path).unwrap();
        block_on(claims::prepare(&journal));
        block_on(prepare(&journal));
        return;
    }
    let directory = std::env::temp_dir().join(format!("raep-evidence-{}", FrameId::generate()));
    std::fs::create_dir(&directory).unwrap();
    let path = directory.join("snapshot.json");
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "output_evidence_survives_process_restart"])
        .env(SNAPSHOT, &path)
        .status()
        .unwrap();
    assert!(status.success());
    let journal = support::DurableFixture::open(&path).unwrap();
    block_on(claims::verify(&journal));
    assert!(journal.lease_deadline_ms("produced").unwrap().is_none());
    assert_eq!(journal.inspect("produced").unwrap().0, 3);
    block_on(verify(&journal));
    std::fs::remove_file(path).unwrap();
    std::fs::remove_dir(directory).unwrap();
}

#[test]
fn persisted_snapshot_from_another_domain_is_rejected_without_deleting_data() {
    let directory = std::env::temp_dir().join(format!("raep-domain-{}", FrameId::generate()));
    std::fs::create_dir(&directory).unwrap();
    let path = directory.join("snapshot.json");
    let matching = serde_json::json!({
        "domain": {"name": "raep.reference.agent", "version": "1"},
        "sessions": {},
        "leases": {},
        "next_fence": 0
    });
    std::fs::write(&path, serde_json::to_vec(&matching).unwrap()).unwrap();
    support::DurableFixture::open(&path).unwrap();
    let foreign = serde_json::json!({
        "domain": {"name": "raep.test.service", "version": "1"},
        "sessions": {},
        "leases": {},
        "next_fence": 0
    });
    std::fs::write(&path, serde_json::to_vec(&foreign).unwrap()).unwrap();
    assert!(support::DurableFixture::open(&path).is_err());
    assert!(path.exists());
    std::fs::remove_file(path).unwrap();
    std::fs::remove_dir(directory).unwrap();
}
