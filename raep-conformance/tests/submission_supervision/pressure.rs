//! A journal can simultaneously retain an uncertain submission and an
//! accepted execution. The latter must be controllable before retrying the
//! former: it occupies the only execution slot and cannot settle on its own.
use super::{peer, Peer};
use raep_conformance::reference_runtime::ReferenceRuntime;
use raep_core::OperationKey;
use raep_memory::MemoryJournal;
use raep_ports::{
    DurableAdmission, DurableSessionJournal, ExecutionControl, InvocationContext, OperationIntent,
    OperationReservation,
};
use raep_reference::*;
use raep_server::{admission::OperationReceipt, ProtocolServer, ServerConfig};
use std::{num::NonZeroUsize, sync::Arc, time::Duration};
use tokio::time::timeout;

struct Prepared {
    request: SubmitRequest,
    receipt: OperationReceipt<ReferenceDomain>,
    execution: ExecutionId,
}

async fn submit(
    host: &ReferenceRuntime,
    journal: &MemoryJournal<ReferenceDomain>,
    token: u64,
    principal: &Principal,
    binding: &Attachment,
    text: &str,
) -> Prepared {
    let request = SubmitRequest {
        attachment: binding.attachment.clone(),
        invocation: InvocationId::generate(),
        message: Message {
            id: MessageId::generate(),
            content: Content::new(vec![ContentPart::Text(text.into())]).unwrap(),
        },
    };
    let key = OperationKey::<ReferenceResource>::new(
        principal.clone(),
        ResourceRef::Session(binding.session.clone()),
        request.invocation.clone(),
    );
    let receipt = OperationReceipt::new(&Request::Submit(request.clone()), key).unwrap();
    let reservation = OperationReservation::<ReferenceDomain> {
        allow_effect: true,
        session: binding.session.clone(),
        key: receipt.key.clone(),
        fingerprint: receipt.fingerprint.clone(),
        now_millis: peer::now(),
        retention_millis: 60_000,
        intent: OperationIntent::Submission {
            input: Box::new(request.message.clone()),
            negotiated: CapabilitySet::new(),
        },
        retry_with_stable_key: true,
    };
    assert!(matches!(
        journal
            .reserve_operation(&reservation, token)
            .await
            .unwrap(),
        DurableAdmission::Fresh
    ));
    let ctx = InvocationContext::<ReferenceResource>::new(
        reservation.key,
        reservation.fingerprint,
        CapabilitySet::new(),
    );
    let execution = host
        .submit(&ctx, &binding.session, request.message.clone())
        .await
        .unwrap();
    Prepared {
        request,
        receipt,
        execution,
    }
}

async fn prepare(
    host: &ReferenceRuntime,
    journal: &MemoryJournal<ReferenceDomain>,
) -> (SessionId, Prepared, ExecutionId) {
    // Use public ports to cut the pre-restart journal at an exact boundary
    // without sleeping for a lease timeout or racing a background observer.
    let (original, binding) = Peer::attach(host.binding(), CapabilitySet::new()).await;
    let principal = original.connection.principal();
    let session = &binding.session;
    let lease = journal
        .acquire(session.as_str(), "before", 60_000)
        .await
        .unwrap();
    let token = lease.fencing_token;
    journal
        .recover(session.as_str(), 32, 65_536, 16, token)
        .await
        .unwrap();
    let lost = submit(host, journal, token, principal, &binding, "lost receipt").await;
    journal
        .mark_operation_indeterminate(session, &lost.receipt.key, &lost.receipt.fingerprint, token)
        .await
        .unwrap();
    let active = submit(host, journal, token, principal, &binding, "still active").await;
    let accepted = Response::Accepted(ExecutionAccepted {
        execution: active.execution.clone(),
    });
    journal
        .settle_operation(
            session,
            &active.receipt.key,
            &active.receipt.fingerprint,
            &accepted,
            peer::now(),
            token,
        )
        .await
        .unwrap();
    let work = journal
        .pending_work(session.as_str(), 16, token)
        .await
        .unwrap();
    assert!(matches!(work.executions.as_slice(),[one] if one.execution_id == active.execution));
    assert!(matches!(work.submissions.as_slice(),[one] if one.key == lost.receipt.key));
    journal.release(&lease).await.unwrap();
    (binding.session, lost, active.execution)
}

async fn cancel_and_drain(peer: &Peer, attachment: &AttachmentId, execution: &ExecutionId) {
    let reply = peer
        .send(Request::Cancel(CancelRequest {
            attachment: attachment.clone(),
            invocation: InvocationId::generate(),
            execution: execution.clone(),
        }))
        .await;
    assert_eq!(reply, Response::CancellationRequested(execution.clone()));
    for _ in 0..16 {
        let page = peer
            .server
            .next_events(&peer.connection, attachment, &peer.grants, 1)
            .await
            .unwrap();
        let event = page.first().unwrap();
        assert_eq!(event.message.execution(), Some(execution));
        peer.server
            .record_emitted(
                &peer.connection,
                attachment,
                &event.header.metadata.position,
            )
            .unwrap();
        if event.message.is_terminal() {
            assert!(matches!(
                &event.message,
                Event::Execution(ExecutionObservationPayload {
                    observation: ExecutionObservation::Lifecycle(ExecutionLifecycle::Settled {
                        outcome: ExecutionOutcome::Cancelled
                    }),
                    ..
                })
            ));
            return;
        }
    }
    panic!("restored execution never settled")
}

#[tokio::test]
async fn reattach_under_pressure_allows_control_before_reconciling_lost_receipt() {
    let host = ReferenceRuntime::interactive();
    host.advance_to(peer::now());
    let journal = Arc::new(MemoryJournal::<ReferenceDomain>::with_capacity(
        NonZeroUsize::new(64).unwrap(),
    ));
    let (session, mut lost, active) = prepare(&host, &journal).await;
    let mut config = ServerConfig::default();
    config.admission.executions_per_session = NonZeroUsize::MIN;
    let server = ProtocolServer::<ReferenceDomain>::with_runtime(config, host.binding())
        .unwrap()
        .with_durable_journal(journal);
    let mut next = Peer::connected(server, CapabilitySet::new());
    for scope in [
        StandardScope::Observe,
        StandardScope::Control,
        StandardScope::Interact,
    ] {
        next.grant(scope, ResourceRef::Session(session.clone()));
    }
    next.grant(
        StandardScope::Control,
        ResourceRef::Execution(active.clone()),
    );
    timeout(Duration::from_secs(5), async {
        let response = next
            .send(Request::Attach(AttachRequest {
                target: SessionTarget::Existing(session),
                access: AttachAccess::AcquireController,
                invocation: InvocationId::generate(),
                after: None,
            }))
            .await;
        let Response::Attached(binding) = response else {
            panic!("waiting submission must not block controller recovery: {response:?}")
        };
        cancel_and_drain(&next, &binding.attachment, &active).await;
        lost.request.attachment = binding.attachment;
        let retry = Request::Submit(lost.request);
        let expected = Response::Accepted(ExecutionAccepted {
            execution: lost.execution,
        });
        assert_eq!(next.send(retry.clone()).await, expected);
        assert_eq!(next.send(retry).await, expected);
        assert_eq!(host.execution_count(), 2);
    })
    .await
    .unwrap();
}
