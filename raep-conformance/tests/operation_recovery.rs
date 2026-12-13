#![cfg(test)]
//! Long operation evidence must survive independently of the replay window.
//! The same assertions exercise the volatile journal and a process-reopened
//! private file fixture, not a new production backend.
#[path = "operation_recovery/claims.rs"]
mod claims;
#[path = "operation_recovery/disclosure.rs"]
mod disclosure;
mod support;
use futures_lite::future::block_on;
use raep_core::{Fingerprint, OperationKey};
use raep_memory::MemoryJournal;
use raep_ports::{
    DurableAdmission, DurableSessionJournal, DurableStorageError, JournalEntry, ObservationCursor,
    OperationIntent, OperationReservation,
};
use raep_types::*;
use std::num::NonZeroUsize;

struct Case {
    reservation: OperationReservation,
    execution: ExecutionId,
    contract: OperationContractId,
    stream: StreamId,
}
impl Case {
    async fn open(journal: &dyn DurableSessionJournal, session: &str, token: u64) -> Self {
        let address = SessionId::new(session).unwrap();
        let contract = OperationContractId {
            name: ExtensionName::new("demo.measure").unwrap(),
            version: ContractVersion::new("1").unwrap(),
        };
        let recovered = journal.recover(session, 1, 4096, 4, token).await.unwrap();
        let principal = Principal {
            subject: SubjectId::new("alice").unwrap(),
            tenant: None,
        };
        Self {
            reservation: OperationReservation {
                allow_effect: true,
                session: address.clone(),
                key: OperationKey::new(
                    principal,
                    ResourceRef::Session(address),
                    InvocationId::new("run").unwrap(),
                ),
                fingerprint: Fingerprint::new([42; 32]),
                now_millis: 100,
                retention_millis: 10,
                intent: OperationIntent::Invocation {
                    contract: contract.clone(),
                },
                retry_with_stable_key: false,
            },
            execution: ExecutionId::new("started").unwrap(),
            contract,
            stream: recovered.stream,
        }
    }
    fn entry(&self, n: u64, event: Event) -> JournalEntry {
        let position = StreamPosition {
            stream: self.stream.clone(),
            sequence: Sequence::new(n).unwrap(),
        };
        let metadata = EventPosition {
            session: self.reservation.session.clone(),
            position,
            request: None,
        };
        JournalEntry {
            envelope: Envelope::new(FrameId::generate(), 1, metadata, event),
            operation: Some(self.reservation.key.clone()),
            cursor: Some(ObservationCursor::new(format!("checkpoint-{n}")).unwrap()),
        }
    }
    fn phase(&self, n: u64, phase: ExecutionLifecycle) -> JournalEntry {
        self.entry(
            n,
            Event::Execution(ExecutionObservationPayload {
                execution_id: self.execution.clone(),
                observation: ExecutionObservation::Lifecycle(phase),
            }),
        )
    }
    fn result(&self, n: u64, contract: OperationContractId) -> JournalEntry {
        self.entry(
            n,
            Event::OperationResult(Observed {
                execution: self.execution.clone(),
                value: OperationOutput {
                    contract,
                    output: serde_json::json!(42),
                },
            }),
        )
    }
    fn outcome(&self) -> Response {
        Response::Invoked(InvocationOutcome::Started(self.execution.clone()))
    }
    fn completed(&self, n: u64) -> JournalEntry {
        self.phase(
            n,
            ExecutionLifecycle::Settled {
                outcome: ExecutionOutcome::Completed { stop_reason: None },
            },
        )
    }
}

async fn prepare(journal: &dyn DurableSessionJournal) {
    for name in ["missing", "produced"] {
        let lease = journal.acquire(name, "before", 60_000).await.unwrap();
        let token = lease.fencing_token;
        let case = Case::open(journal, name, token).await;
        let r = &case.reservation;
        let blocked = OperationReservation {
            allow_effect: false,
            ..r.clone()
        };
        assert_eq!(
            journal.reserve_operation(&blocked, token).await.unwrap(),
            DurableAdmission::EffectLimit
        );
        assert_eq!(
            journal.reserve_operation(r, token).await.unwrap(),
            DurableAdmission::Reserved
        );
        assert_eq!(
            journal.reserve_operation(&blocked, token).await.unwrap(),
            DurableAdmission::InFlight
        );
        let mismatch = OperationReservation {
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

async fn verify(journal: &dyn DurableSessionJournal) {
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
    let journal = MemoryJournal::with_capacity(NonZeroUsize::MIN);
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
