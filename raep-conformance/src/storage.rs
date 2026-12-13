//! Reusable black-box conformance checks for host implementations of the
//! durable session journal port.

use raep_core::{Fingerprint, OperationKey};
use raep_ports::{
    BoxFuture, DurableAdmission, DurableSessionJournal, DurableStorageError, JournalEntry,
    OperationIntent, OperationReservation,
};
use raep_types::UserInput;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, Ordering};

/// A failed observable guarantee in the reusable storage suite.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StorageConformanceError {
    /// Guarantee that failed.
    pub requirement: &'static str,
    /// Backend result or mismatch detail.
    pub detail: String,
}

impl std::fmt::Display for StorageConformanceError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: {}", self.requirement, self.detail)
    }
}

impl std::error::Error for StorageConformanceError {}

fn failure(requirement: &'static str, detail: impl std::fmt::Display) -> StorageConformanceError {
    StorageConformanceError {
        requirement,
        detail: detail.to_string(),
    }
}

fn expect(
    passed: bool,
    requirement: &'static str,
    detail: impl Into<String>,
) -> Result<(), StorageConformanceError> {
    if passed {
        Ok(())
    } else {
        Err(failure(requirement, detail.into()))
    }
}

fn event(session: &str, sequence: u64, kind: &str, payload: Value) -> JournalEntry {
    JournalEntry {
        session: session.to_owned(),
        sequence,
        envelope: json!({
            "version": "1.0",
            "id": format!("storage-conformance-{sequence}"),
            "session_id": session,
            "seq": sequence,
            "type": kind,
            "timestamp": sequence,
            "payload": payload
        }),
        operation_principal: None,
    }
}

fn operation_event(
    session: &str,
    sequence: u64,
    kind: &str,
    operation: &str,
    payload: Value,
) -> JournalEntry {
    let mut entry = event(session, sequence, kind, payload);
    entry.envelope["ref"] = json!(operation);
    entry.operation_principal = Some("conformance-principal".to_owned());
    entry
}

/// Runs black-box persistence checks against any host implementation.
///
/// The namespace must be unique for each invocation. The suite creates and
/// removes a private resource beneath it. Configure the implementation with
/// retention for at least four journal events and four outstanding operation
/// records before running the suite.
pub fn run_storage_conformance<'a>(
    journal: &'a dyn DurableSessionJournal,
    namespace: &'a str,
) -> BoxFuture<'a, Result<(), StorageConformanceError>> {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let resource = format!(
        "raep-conformance:{}:{}:{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed),
        namespace
    );
    Box::pin(async move {
        const ADMISSION_NOW: i64 = 1_000_000;
        const RETENTION_MILLIS: i64 = 1_000;
        let owner = format!("conformance-owner:{}", std::process::id());
        let lease = journal
            .acquire(&resource, &owner, 120_000)
            .await
            .map_err(|error| failure("ownership acquisition", error))?;
        let token = lease.fencing_token;
        let blocked = journal.acquire(&resource, "competing-owner", 120_000).await;
        expect(
            matches!(blocked, Err(DurableStorageError::LeaseHeld)),
            "exclusive ownership",
            format!("a competing owner was accepted: {blocked:?}"),
        )?;

        let key = OperationKey::new("conformance-principal", &resource, "submission-1")
            .map_err(|error| failure("operation identity", error))?;
        let fingerprint = Fingerprint::new("conformance-input-v1")
            .map_err(|error| failure("operation fingerprint", error))?;
        let input = UserInput::prompt("conformance input")
            .map_err(|error| failure("recoverable submission", error))?;
        let submission = OperationReservation {
            key: key.clone(),
            fingerprint: fingerprint.clone(),
            now_millis: ADMISSION_NOW,
            retention_millis: RETENTION_MILLIS,
            intent: OperationIntent::Submission {
                turn_id: "turn-1".to_owned(),
                input: Box::new(input.clone()),
            },
            retry_with_stable_key: false,
        };
        let reserved = journal
            .reserve_operation(&submission, token)
            .await
            .map_err(|error| failure("atomic operation and input reservation", error))?;
        expect(
            reserved == DurableAdmission::Reserved,
            "atomic operation and input reservation",
            format!("expected Reserved, received {reserved:?}"),
        )?;
        let duplicate = journal
            .reserve_operation(&submission, token)
            .await
            .map_err(|error| failure("idempotent in-flight admission", error))?;
        expect(
            duplicate == DurableAdmission::InFlight,
            "idempotent in-flight admission",
            format!("expected InFlight, received {duplicate:?}"),
        )?;
        let conflict_fingerprint = Fingerprint::new("different-input-v1")
            .map_err(|error| failure("conflict fingerprint", error))?;
        let conflict_reservation = OperationReservation {
            key: key.clone(),
            fingerprint: conflict_fingerprint,
            now_millis: ADMISSION_NOW,
            retention_millis: RETENTION_MILLIS,
            intent: OperationIntent::Command,
            retry_with_stable_key: false,
        };
        let conflict = journal
            .reserve_operation(&conflict_reservation, token)
            .await
            .map_err(|error| failure("operation-key conflict", error))?;
        expect(
            conflict == DurableAdmission::Conflict,
            "operation-key conflict",
            format!("expected Conflict, received {conflict:?}"),
        )?;

        let recovered = journal
            .recover(&resource, 4, 64 * 1024, 4, token)
            .await
            .map_err(|error| failure("prepared operation recovery", error))?;
        expect(
            recovered.pending_submissions.len() == 1
                && recovered.pending_submissions[0].key == key
                && recovered.pending_submissions[0].input == input,
            "prepared operation recovery",
            "the exact bounded input and operation identity were not recoverable",
        )?;
        let indeterminate = journal
            .reserve_operation(&submission, token)
            .await
            .map_err(|error| failure("interrupted operation fencing", error))?;
        expect(
            indeterminate == DurableAdmission::Indeterminate,
            "interrupted operation fencing",
            format!("expected Indeterminate after recovery, received {indeterminate:?}"),
        )?;

        let outcome = json!({"status": "accepted", "execution_id": "execution-1"});
        journal
            .append_and_settle_operation(
                operation_event(
                    &resource,
                    1,
                    "USER_INPUT_ACCEPTED",
                    key.operation(),
                    json!({"turn_id": "turn-1", "execution_id": "execution-1"}),
                ),
                &key,
                &fingerprint,
                &outcome,
                ADMISSION_NOW,
                token,
            )
            .await
            .map_err(|error| failure("atomic accepted-event and outcome commit", error))?;
        let replayed = journal
            .reserve_operation(&submission, token)
            .await
            .map_err(|error| failure("settled outcome replay", error))?;
        expect(
            replayed
                == DurableAdmission::Replayed {
                    outcome: outcome.clone(),
                },
            "settled outcome replay",
            format!("accepted event and operation result did not replay together: {replayed:?}"),
        )?;
        let after_acceptance = journal
            .recover(&resource, 4, 64 * 1024, 4, token)
            .await
            .map_err(|error| failure("accepted submission retirement", error))?;
        expect(
            after_acceptance.pending_submissions.is_empty(),
            "accepted submission retirement",
            "the prepared input remained outstanding after its acceptance was committed",
        )?;

        let stable_key = OperationKey::new("conformance-principal", &resource, "stable-command-1")
            .map_err(|error| failure("stable-key recovery identity", error))?;
        let stable_fingerprint = Fingerprint::new("stable-command-v1")
            .map_err(|error| failure("stable-key recovery fingerprint", error))?;
        let mut stable_request = OperationReservation {
            key: stable_key.clone(),
            fingerprint: stable_fingerprint.clone(),
            now_millis: ADMISSION_NOW,
            retention_millis: RETENTION_MILLIS,
            intent: OperationIntent::Command,
            retry_with_stable_key: false,
        };
        let stable_reserved = journal
            .reserve_operation(&stable_request, token)
            .await
            .map_err(|error| failure("stable-key operation reservation", error))?;
        expect(
            stable_reserved == DurableAdmission::Reserved,
            "stable-key operation reservation",
            format!("expected Reserved, received {stable_reserved:?}"),
        )?;
        journal
            .recover(&resource, 4, 64 * 1024, 8, token)
            .await
            .map_err(|error| failure("stable-key operation recovery", error))?;
        let no_retry = journal
            .reserve_operation(&stable_request, token)
            .await
            .map_err(|error| failure("non-idempotent recovery guard", error))?;
        expect(
            no_retry == DurableAdmission::Indeterminate,
            "non-idempotent recovery guard",
            format!("ordinary retry reopened an indeterminate operation: {no_retry:?}"),
        )?;
        stable_request.retry_with_stable_key = true;
        let divergent = OperationReservation {
            fingerprint: Fingerprint::new("stable-command-other")
                .map_err(|error| failure("stable-key conflict fingerprint", error))?,
            ..stable_request.clone()
        };
        let conflict = journal
            .reserve_operation(&divergent, token)
            .await
            .map_err(|error| failure("stable-key recovery conflict", error))?;
        expect(
            conflict == DurableAdmission::Conflict,
            "stable-key recovery conflict",
            format!("an altered request reclaimed an indeterminate key: {conflict:?}"),
        )?;
        let stable_retry = journal
            .reserve_operation(&stable_request, token)
            .await
            .map_err(|error| failure("stable-key recovery reservation", error))?;
        expect(
            stable_retry == DurableAdmission::Reserved,
            "stable-key recovery reservation",
            format!("the exact stable-key retry was not reserved: {stable_retry:?}"),
        )?;
        let racing_retry = journal
            .reserve_operation(&stable_request, token)
            .await
            .map_err(|error| failure("exclusive stable-key recovery", error))?;
        expect(
            racing_retry == DurableAdmission::InFlight,
            "exclusive stable-key recovery",
            format!("a second caller reclaimed live work: {racing_retry:?}"),
        )?;
        let stable_outcome = json!({"closed": true});
        journal
            .settle_operation(
                &stable_key,
                &stable_fingerprint,
                &stable_outcome,
                ADMISSION_NOW + 1,
                token,
            )
            .await
            .map_err(|error| failure("stable-key result settlement", error))?;
        let stable_replay = journal
            .reserve_operation(&stable_request, token)
            .await
            .map_err(|error| failure("stable-key result replay", error))?;
        expect(
            stable_replay
                == DurableAdmission::Replayed {
                    outcome: stable_outcome,
                },
            "stable-key result replay",
            format!("reconciled stable result did not replay: {stable_replay:?}"),
        )?;

        let pending = journal
            .pending_work(&resource, 4, token)
            .await
            .map_err(|error| failure("terminal observation reconciliation", error))?;
        expect(
            pending.executions.len() == 1 && pending.executions[0].execution_id == "execution-1",
            "accepted execution reconciliation",
            format!("accepted execution missing from pending work index: {pending:?}"),
        )?;

        for sequence in 2..=4 {
            let (kind, payload) = if sequence == 2 {
                (
                    "EXECUTION_OBSERVATION",
                    json!({"turn_id": "turn-1", "execution_id": "execution-1", "observation": {"kind": "settled"}}),
                )
            } else {
                ("SESSION_STATE", json!({"revision": sequence}))
            };
            journal
                .append(event(&resource, sequence, kind, payload), token)
                .await
                .map_err(|error| failure("ordered journal append", error))?;
        }
        let pending = journal
            .pending_work(&resource, 4, token)
            .await
            .map_err(|error| failure("terminal observation reconciliation", error))?;
        expect(
            pending.executions.is_empty() && pending.submissions.is_empty(),
            "terminal observation reconciliation",
            format!("terminal execution remains pending: {pending:?}"),
        )?;
        let tail = journal
            .recover(&resource, 2, 64 * 1024, 4, token)
            .await
            .map_err(|error| failure("bounded ordered replay", error))?;
        expect(
            tail.high_water == 4
                && tail.entries.len() == 2
                && tail.entries[0].sequence == 3
                && tail.entries[1].sequence == 4,
            "bounded ordered replay",
            format!("expected high-water 4 and ordered tail [3, 4], received {tail:?}"),
        )?;

        let steering_key = OperationKey::new("conformance-principal", &resource, "steering-1")
            .map_err(|error| failure("operation event identity", error))?;
        let steering_fingerprint = Fingerprint::new("steering-input-v1")
            .map_err(|error| failure("operation event fingerprint", error))?;
        let steering_request = OperationReservation {
            key: steering_key.clone(),
            fingerprint: steering_fingerprint.clone(),
            now_millis: ADMISSION_NOW,
            retention_millis: RETENTION_MILLIS,
            intent: OperationIntent::Command,
            retry_with_stable_key: false,
        };
        let steering_reservation = journal
            .reserve_operation(&steering_request, token)
            .await
            .map_err(|error| failure("operation event reservation", error))?;
        expect(
            steering_reservation == DurableAdmission::Reserved,
            "operation event reservation",
            format!("expected Reserved, received {steering_reservation:?}"),
        )?;
        let mut mismatched_event = operation_event(
            &resource,
            5,
            "STEERING_UPDATE",
            steering_key.operation(),
            json!({"operation_id": "steering-1", "execution_id": "execution-1", "state": "ACCEPTED"}),
        );
        mismatched_event.envelope["ref"] = json!("different-operation");
        let rejected = journal
            .append_and_settle_operation(
                mismatched_event,
                &steering_key,
                &steering_fingerprint,
                &json!({"accepted": true}),
                ADMISSION_NOW,
                token,
            )
            .await;
        expect(
            matches!(&rejected, Err(DurableStorageError::Integrity(_))),
            "correlated operation commit",
            format!("a mismatched event reference was not rejected: {rejected:?}"),
        )?;
        let still_reserved = journal
            .reserve_operation(&steering_request, token)
            .await
            .map_err(|error| failure("operation after rejected event", error))?;
        expect(
            still_reserved == DurableAdmission::InFlight,
            "atomic operation event commit",
            format!("a rejected event partially settled its operation: {still_reserved:?}"),
        )?;
        let steering_result = json!({"accepted": true, "execution_id": "execution-1"});
        journal
            .append_and_settle_operation(
                operation_event(
                    &resource,
                    5,
                    "STEERING_UPDATE",
                    steering_key.operation(),
                    json!({"operation_id": "steering-1", "execution_id": "execution-1", "state": "ACCEPTED"}),
                ),
                &steering_key,
                &steering_fingerprint,
                &steering_result,
                ADMISSION_NOW,
                token,
            )
            .await
            .map_err(|error| failure("atomic operation event and result", error))?;
        let steering_replay = journal
            .reserve_operation(&steering_request, token)
            .await
            .map_err(|error| failure("atomic operation event replay", error))?;
        expect(
            steering_replay
                == DurableAdmission::Replayed {
                    outcome: steering_result,
                },
            "atomic operation event replay",
            format!("event and result did not replay together: {steering_replay:?}"),
        )?;

        let expired_reservation = OperationReservation {
            key: key.clone(),
            fingerprint: fingerprint.clone(),
            now_millis: ADMISSION_NOW + RETENTION_MILLIS + 1,
            retention_millis: RETENTION_MILLIS,
            intent: OperationIntent::Command,
            retry_with_stable_key: false,
        };
        let expired = journal
            .reserve_operation(&expired_reservation, token)
            .await
            .map_err(|error| failure("terminal outcome retention", error))?;
        expect(
            expired == DurableAdmission::Reserved,
            "terminal outcome retention",
            format!("expired terminal outcome was not released: {expired:?}"),
        )?;

        journal
            .release(&lease)
            .await
            .map_err(|error| failure("ownership release", error))?;
        let next_lease = journal
            .acquire(&resource, "successor-owner", 120_000)
            .await
            .map_err(|error| failure("ownership succession", error))?;
        expect(
            next_lease.fencing_token > token,
            "monotonic ownership fencing",
            "successor received a non-increasing fence",
        )?;
        let stale = journal
            .append(event(&resource, 6, "SESSION_STATE", json!({})), token)
            .await;
        expect(
            matches!(stale, Err(DurableStorageError::StaleOwner { .. })),
            "stale-owner rejection",
            format!("old fence was accepted: {stale:?}"),
        )?;
        journal
            .remove(&resource, next_lease.fencing_token)
            .await
            .map_err(|error| failure("resource retirement", error))?;
        let cleared = journal
            .recover(&resource, 4, 64 * 1024, 4, next_lease.fencing_token)
            .await
            .map_err(|error| failure("resource retirement", error))?;
        expect(
            cleared.high_water == 0 && cleared.entries.is_empty(),
            "resource retirement",
            "retired resource retained replayable state",
        )?;
        journal
            .release(&next_lease)
            .await
            .map_err(|error| failure("successor ownership release", error))?;
        Ok(())
    })
}
