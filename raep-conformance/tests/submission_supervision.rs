#![cfg(test)]
//! A carrier can stop waiting but cannot abandon a reclaimed submission or
//! widen the host's negotiated planning context on a direct retry.
#[path = "runtime_receipts/peer.rs"]
mod peer;
#[path = "submission_supervision/pressure.rs"]
mod pressure;
use peer::Peer;
use raep_conformance::reference_runtime::ReferenceRuntime;
use raep_memory::MemoryJournal;
use raep_ports::{ExecutionControl, InvocationContext, RuntimeError, RuntimeFuture};
use raep_reference::*;
use raep_server::{operations::OperationRegistry, ProtocolServer, RuntimeBinding, ServerConfig};
use std::{
    num::NonZeroUsize,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::Notify;
use tokio::time::timeout;

struct Delayed {
    host: Arc<ReferenceRuntime>,
    calls: AtomicUsize,
    lookups: AtomicUsize,
    entered: Notify,
    finish: Notify,
    returned: Notify,
}
impl Delayed {
    fn binding(self: &Arc<Self>) -> RuntimeBinding<ReferenceDomain> {
        let h = &self.host;
        RuntimeBinding::new(
            h.clone(),
            h.clone(),
            self.clone(),
            h.clone(),
            h.clone(),
            h.clone(),
            OperationRegistry::<ReferenceDomain>::new(1, 4096, 1024),
        )
        .with_client_tools(h.clone())
    }
}
impl ExecutionControl<ReferenceDomain> for Delayed {
    fn submit<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        session: &'a SessionId,
        input: Message,
    ) -> RuntimeFuture<'a, ExecutionId> {
        Box::pin(async move {
            assert_eq!(
                ctx.negotiated(),
                &CapabilitySet::new(),
                "retry widened the original submission"
            );
            let id = self.host.submit(ctx, session, input).await?;
            match self.calls.fetch_add(1, Ordering::SeqCst) {
                0 => Err(RuntimeError::OutcomeUnknown {
                    message: "lost runtime receipt".into(),
                }),
                1 => {
                    self.entered.notify_one();
                    self.finish.notified().await;
                    self.returned.notify_one();
                    Ok(id)
                }
                _ => panic!("duplicate dispatch"),
            }
        })
    }
    fn reconcile_submission<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        session: &'a SessionId,
    ) -> RuntimeFuture<'a, ExecutionId> {
        Box::pin(async move {
            assert_eq!(ctx.negotiated(), &CapabilitySet::new());
            self.lookups.fetch_add(1, Ordering::SeqCst);
            let id = self.host.reconcile_submission(ctx, session).await?;
            self.entered.notify_one();
            self.finish.notified().await;
            self.returned.notify_one();
            Ok(id)
        })
    }
    fn cancel<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        id: &'a ExecutionId,
    ) -> RuntimeFuture<'a, ()> {
        self.host.cancel(ctx, id)
    }
}
async fn seed(durable: bool) -> (Arc<Delayed>, Peer, Attachment, SubmitRequest) {
    let delayed = Arc::new(Delayed {
        host: Arc::new(ReferenceRuntime::new()),
        calls: AtomicUsize::new(0),
        lookups: AtomicUsize::new(0),
        entered: Notify::new(),
        finish: Notify::new(),
        returned: Notify::new(),
    });
    let (mut peer, binding) = if durable {
        let journal =
            MemoryJournal::<ReferenceDomain>::with_capacity(NonZeroUsize::new(64).unwrap());
        let server = ProtocolServer::<ReferenceDomain>::with_runtime(
            ServerConfig::default(),
            delayed.binding(),
        )
        .unwrap()
        .with_durable_journal(Arc::new(journal));
        Peer::connected(server, CapabilitySet::new()).create().await
    } else {
        Peer::attach(delayed.binding(), CapabilitySet::new()).await
    };
    for scope in [StandardScope::Observe, StandardScope::Interact] {
        peer.grant(scope, ResourceRef::Session(binding.session.clone()));
    }
    let input = SubmitRequest {
        attachment: binding.attachment.clone(),
        invocation: InvocationId::generate(),
        message: Message {
            id: MessageId::generate(),
            content: Content::new(vec![ContentPart::Text("one".into())]).unwrap(),
        },
    };
    let result = peer.send(Request::Submit(input.clone())).await;
    assert!(
        matches!(result,Response::Rejected(e) if e.code==ErrorCode::Standard(StandardErrorCode::Indeterminate))
    );
    (delayed, peer, binding, input)
}

#[tokio::test]
async fn expanded_controller_retry_preserves_the_original_negotiation() {
    let (delayed, peer, binding, mut input) = seed(false).await;
    let mut next = Peer::connected(
        peer.server,
        [StandardCapability::ClientTools].into_iter().collect(),
    );
    assert!(next
        .connection
        .capabilities()
        .contains(StandardCapability::ClientTools));
    for scope in [StandardScope::Control, StandardScope::Interact] {
        next.grant(scope, ResourceRef::Session(binding.session.clone()));
    }
    let replace = Request::Attach(AttachRequest {
        target: SessionTarget::Existing(binding.session),
        access: AttachAccess::ReplaceController {
            expected: binding.attachment,
        },
        invocation: InvocationId::generate(),
        after: None,
    });
    let Response::Attached(current) = next.send(replace).await else {
        panic!("replacement failed")
    };
    input.attachment = current.attachment;
    delayed.finish.notify_one();
    let result = timeout(Duration::from_secs(3), next.send(Request::Submit(input)))
        .await
        .unwrap();
    assert!(matches!(result, Response::Accepted(_)), "{result:?}");
    assert_eq!(delayed.calls.load(Ordering::SeqCst), 2);
    assert_eq!(delayed.host.execution_count(), 1);
}

#[tokio::test]
async fn dropped_attach_does_not_abandon_reconciliation_under_the_same_fence() {
    let (delayed, peer, binding, input) = seed(true).await;
    let attach = Request::Attach(AttachRequest {
        target: SessionTarget::Existing(binding.session),
        access: AttachAccess::Observe,
        invocation: InvocationId::generate(),
        after: None,
    });
    tokio::select! {
        response=peer.send(attach)=>panic!("attach returned before reconciliation: {response:?}"),
        entered=timeout(Duration::from_secs(3),delayed.entered.notified())=>entered.unwrap(),
    }
    // At this point the losing Attach future is dropped, without deregistering
    // the first controller or triggering a server restart.
    let duplicate = timeout(
        Duration::from_secs(3),
        peer.send(Request::Submit(input.clone())),
    )
    .await
    .unwrap();
    assert!(matches!(duplicate, Response::Rejected(error)
        if error.code == ErrorCode::Standard(StandardErrorCode::Conflict)));
    assert_eq!(delayed.calls.load(Ordering::SeqCst), 1);
    assert_eq!(delayed.lookups.load(Ordering::SeqCst), 1);
    delayed.finish.notify_one();
    timeout(Duration::from_secs(3), delayed.returned.notified())
        .await
        .unwrap();
    let outcome = timeout(Duration::from_secs(3), async {
        loop {
            let result = peer.send(Request::Submit(input.clone())).await;
            if matches!(result, Response::Accepted(_)) {
                break result;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(peer.send(Request::Submit(input)).await, outcome);
    assert_eq!(delayed.calls.load(Ordering::SeqCst), 1);
    assert_eq!(delayed.lookups.load(Ordering::SeqCst), 1);
    assert_eq!(delayed.host.execution_count(), 1);
}
