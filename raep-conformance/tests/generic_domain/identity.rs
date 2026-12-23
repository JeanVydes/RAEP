//! Generic resource identity, canonical fingerprints and journal recovery.
use super::*;
use raep_core::{Fingerprint, OperationKey};
use raep_memory::MemoryJournal;
use raep_ports::{
    DurableAdmission, DurableSessionJournal, DurableStorageError, JournalEntry, OperationIntent,
    OperationReservation, PendingExecution, PendingSubmission,
};
use raep_server::idempotency::request_fingerprint;
use std::collections::{BTreeSet, HashMap};
use std::num::NonZeroUsize;

fn principal() -> Principal {
    Principal {
        subject: SubjectId::new("alice").unwrap(),
        tenant: None,
    }
}

fn service(name: &str) -> ResourceRef<ServiceResource> {
    ResourceRef::Domain(ServiceResource::Service(name.into()))
}

fn invoke(
    resource: ResourceRef<ServiceResource>,
    invocation: InvocationId,
    input: serde_json::Value,
) -> Request<ServiceDomain> {
    Request::Invoke(InvokeRequest {
        attachment: AttachmentId::generate(),
        invocation,
        contract: inspect_contract(),
        resource,
        input,
    })
}

#[test]
fn generic_resource_identity_hashing_order_and_fingerprints_are_coherent() {
    let a = service("diagnostics");
    let b = service("diagnostics");
    let ticket = ResourceRef::Domain(ServiceResource::Ticket("diagnostics".into()));
    assert_eq!(a, b);
    assert_ne!(a, ticket);

    let mut ordered = BTreeSet::new();
    ordered.insert(a.clone());
    assert!(ordered.contains(&b));
    assert!(!ordered.contains(&ticket));
    let mut hashed = HashMap::new();
    hashed.insert(a.clone(), 7_u32);
    assert_eq!(hashed.get(&b), Some(&7));
    assert_eq!(hashed.get(&ticket), None);

    let invocation = InvocationId::generate();
    let key_a = OperationKey::<ServiceResource>::new(principal(), a.clone(), invocation.clone());
    let key_b = OperationKey::<ServiceResource>::new(principal(), b.clone(), invocation.clone());
    let key_ticket =
        OperationKey::<ServiceResource>::new(principal(), ticket.clone(), invocation.clone());
    assert_eq!(key_a, key_b);
    assert_ne!(key_a, key_ticket);
    let key_wire = serde_json::to_vec(&key_a).unwrap();
    assert_eq!(key_wire, serde_json::to_vec(&key_b).unwrap());
    assert_eq!(
        serde_json::from_slice::<OperationKey<ServiceResource>>(&key_wire).unwrap(),
        key_a
    );

    let ordered_input = serde_json::json!({"b":[1,2],"a":{"y":true,"x":1}});
    let reordered_input = serde_json::json!({"a":{"x":1,"y":true},"b":[1,2]});
    let fingerprint_a = request_fingerprint::<ServiceDomain>(
        &invoke(a.clone(), invocation.clone(), ordered_input.clone()),
        &key_a,
    )
    .unwrap();
    let fingerprint_b = request_fingerprint::<ServiceDomain>(
        &invoke(b, invocation.clone(), reordered_input),
        &key_b,
    )
    .unwrap();
    assert_eq!(fingerprint_a, fingerprint_b);
    let fingerprint_ticket = request_fingerprint::<ServiceDomain>(
        &invoke(ticket, invocation, ordered_input),
        &key_ticket,
    )
    .unwrap();
    assert_ne!(fingerprint_a, fingerprint_ticket);
}

#[tokio::test]
async fn generic_resource_survives_journal_recovery_and_requires_evidence() {
    let journal = MemoryJournal::<ServiceDomain>::with_capacity(NonZeroUsize::MIN);
    let session = SessionId::generate();
    let lease = journal
        .acquire(session.as_str(), "owner", 30_000)
        .await
        .unwrap();
    let token = lease.fencing_token;
    let resource = service("diagnostics");
    let key = OperationKey::<ServiceResource>::new(
        principal(),
        resource.clone(),
        InvocationId::generate(),
    );
    let message = ServiceMessage {
        id: "svc-journal".into(),
        fragments: vec![ServiceFragment {
            text: "run".into(),
            reference: Some(resource.clone()),
        }],
    };
    let reservation = OperationReservation::<ServiceDomain> {
        allow_effect: true,
        session: session.clone(),
        key: key.clone(),
        fingerprint: Fingerprint::new([7; 32]),
        now_millis: 1_000,
        retention_millis: 100,
        intent: OperationIntent::Submission {
            input: Box::new(message.clone()),
            negotiated: CapabilitySet::new(),
        },
        retry_with_stable_key: false,
    };
    assert_eq!(
        journal
            .reserve_operation(&reservation, token)
            .await
            .unwrap(),
        DurableAdmission::Fresh
    );
    let recovered = journal
        .recover(session.as_str(), 4, 64 * 1024, 4, token)
        .await
        .unwrap();
    assert_eq!(recovered.pending_submissions.len(), 1);
    assert_eq!(recovered.pending_submissions[0].key, key);
    assert_eq!(recovered.pending_submissions[0].key.resource(), &resource);
    assert_eq!(recovered.pending_submissions[0].input, message);
    assert_eq!(
        journal
            .reserve_operation(&reservation, token)
            .await
            .unwrap(),
        DurableAdmission::Indeterminate
    );

    // An observation without a reservation, operation or host checkpoint is
    // rejected instead of fabricating recovery evidence.
    let missing = JournalEntry::<ServiceDomain> {
        domain: ServiceDomain::identity().unwrap(),
        envelope: Envelope::new(
            FrameId::generate(),
            1,
            EventPosition {
                session: session.clone(),
                position: StreamPosition {
                    stream: StreamId::generate(),
                    sequence: Sequence::new(1).unwrap(),
                },
                request: None,
            },
            Event::<ServiceDomain>::Execution(ExecutionObservationPayload {
                execution_id: ExecutionId::generate(),
                observation: ExecutionObservation::Lifecycle(ExecutionLifecycle::Active),
            }),
        ),
        operation: None,
        cursor: None,
    };
    assert!(matches!(
        journal.append(missing, token).await,
        Err(DurableStorageError::Integrity(_))
    ));

    let mut retry = reservation.clone();
    retry.retry_with_stable_key = true;
    retry.now_millis = 1_100;
    assert_eq!(
        journal.reserve_operation(&retry, token).await.unwrap(),
        DurableAdmission::Reclaimed
    );
    journal.release(&lease).await.unwrap();
}

#[tokio::test]
async fn persisted_state_from_another_domain_is_rejected_without_mutation() {
    let journal = MemoryJournal::<ServiceDomain>::with_capacity(NonZeroUsize::MIN);
    let session = SessionId::generate();
    let lease = journal
        .acquire(session.as_str(), "owner", 30_000)
        .await
        .unwrap();
    let token = lease.fencing_token;
    let wrong_domain = raep_reference::ReferenceDomain::identity().unwrap();
    let entry = JournalEntry::<ServiceDomain> {
        domain: wrong_domain.clone(),
        envelope: Envelope::new(
            FrameId::generate(),
            1,
            EventPosition {
                session: session.clone(),
                position: StreamPosition {
                    stream: StreamId::generate(),
                    sequence: Sequence::new(1).unwrap(),
                },
                request: None,
            },
            Event::<ServiceDomain>::Execution(ExecutionObservationPayload {
                execution_id: ExecutionId::generate(),
                observation: ExecutionObservation::Lifecycle(ExecutionLifecycle::Active),
            }),
        ),
        operation: None,
        cursor: None,
    };
    assert!(matches!(
        entry.validate(),
        Err(DurableStorageError::Integrity(_))
    ));
    assert!(matches!(
        journal.append(entry, token).await,
        Err(DurableStorageError::Integrity(_))
    ));
    let recovered = journal
        .recover(session.as_str(), 4, 64 * 1024, 4, token)
        .await
        .unwrap();
    assert_eq!(recovered.high_water, 0);
    assert!(recovered.entries.is_empty());
    assert!(recovered.pending_executions.is_empty());
    assert!(recovered.pending_submissions.is_empty());

    let mut pending = PendingSubmission::<ServiceDomain> {
        domain: wrong_domain.clone(),
        key: OperationKey::<ServiceResource>::new(
            principal(),
            service("diagnostics"),
            InvocationId::generate(),
        ),
        fingerprint: Fingerprint::new([1; 32]),
        negotiated: CapabilitySet::new(),
        input: ServiceMessage {
            id: "bad".into(),
            fragments: vec![],
        },
    };
    assert!(matches!(
        pending.validate_domain(),
        Err(DurableStorageError::Integrity(_))
    ));
    pending.domain = ServiceDomain::identity().unwrap();
    assert!(pending.validate_domain().is_ok());
    let pending_execution = PendingExecution::<ServiceDomain> {
        domain: wrong_domain,
        contract: None,
        execution_id: ExecutionId::generate(),
        key: OperationKey::<ServiceResource>::new(
            principal(),
            service("diagnostics"),
            InvocationId::generate(),
        ),
        cursor: None,
        last_lifecycle: None,
        output_cursor: None,
    };
    assert!(matches!(
        pending_execution.validate_domain(),
        Err(DurableStorageError::Integrity(_))
    ));
    journal.release(&lease).await.unwrap();
}
