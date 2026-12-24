//! Admission, session close and the delivery handoff are different boundaries.
use super::*;
use raep_memory::MemoryJournal;
use raep_ports::{DurableSessionJournal, ExecutionControl, SessionAccess};
use raep_server::{ProtocolServer, RuntimeBinding, ServerConfig};
use tokio::{sync::Notify, time::timeout};

#[derive(Default)]
struct PausedHost {
    runtime: Arc<ReferenceRuntime>,
    entered: Notify,
    release: Notify,
    creates: AtomicUsize,
    closes: AtomicUsize,
}

impl PausedHost {
    fn binding(self: &Arc<Self>) -> RuntimeBinding<ReferenceDomain> {
        let runtime = self.runtime.clone();
        RuntimeBinding::new(
            runtime.clone(),
            self.clone(),
            self.clone(),
            runtime.clone(),
            runtime.clone(),
            runtime,
            OperationRegistry::<ReferenceDomain>::new(1, 4096, 4096),
        )
    }
    async fn pause(&self) {
        self.entered.notify_one();
        self.release.notified().await;
    }
}
impl SessionAccess<ReferenceDomain> for PausedHost {
    fn create<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        agent: &'a AgentId,
    ) -> RuntimeFuture<'a, SessionId> {
        Box::pin(async move {
            assert_eq!(
                self.creates.fetch_add(1, Ordering::SeqCst),
                0,
                "a second create reached the host"
            );
            let id = self.runtime.create(ctx, agent).await?;
            self.pause().await;
            Ok(id)
        })
    }
    fn exists<'a>(&'a self, p: &'a Principal, id: &'a SessionId) -> RuntimeFuture<'a, bool> {
        self.runtime.exists(p, id)
    }
    fn close<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        id: &'a SessionId,
    ) -> RuntimeFuture<'a, ()> {
        self.closes.fetch_add(1, Ordering::SeqCst);
        self.runtime.close(ctx, id)
    }
}
impl ExecutionControl<ReferenceDomain> for PausedHost {
    fn submit<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        session: &'a SessionId,
        input: Message,
    ) -> RuntimeFuture<'a, ExecutionId> {
        Box::pin(async move {
            let id = self.runtime.submit(ctx, session, input).await?;
            self.pause().await;
            Ok(id)
        })
    }
    fn cancel<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        id: &'a ExecutionId,
    ) -> RuntimeFuture<'a, ()> {
        self.runtime.cancel(ctx, id)
    }
}

fn create() -> Request {
    Request::Attach(AttachRequest {
        invocation: InvocationId::generate(),
        target: SessionTarget::Create(AgentId::new("demo").unwrap()),
        access: AttachAccess::AcquireController,
        after: None,
    })
}
fn submit(binding: &Attachment) -> Request {
    Request::Submit(SubmitRequest {
        attachment: binding.attachment.clone(),
        invocation: InvocationId::generate(),
        message: Message {
            id: MessageId::generate(),
            content: Content::new(vec![ContentPart::Text("hello".into())]).unwrap(),
        },
    })
}
fn grant(peer: &mut Peer, binding: &Attachment) {
    for scope in [
        StandardScope::Control,
        StandardScope::Observe,
        StandardScope::Interact,
    ] {
        peer.grant(scope, ResourceRef::Session(binding.session.clone()));
    }
}

#[tokio::test]
async fn concurrent_creates_reserve_the_last_session_before_entering_the_host() {
    let host = Arc::new(PausedHost::default());
    let mut config = ServerConfig::default();
    config.admission.sessions = std::num::NonZeroUsize::MIN;
    let server = ProtocolServer::<ReferenceDomain>::with_runtime(config, host.binding()).unwrap();
    let mut peer = Peer::connected(server, CapabilitySet::new());
    let initial = create();
    let binding = {
        let first = peer.send(initial.clone());
        tokio::pin!(first);
        tokio::select! { _=host.entered.notified()=>{}, result=&mut first=>panic!("before host barrier: {result:?}") }
        let second = timeout(Duration::from_secs(3), peer.send(create()))
            .await
            .unwrap();
        rejected(second, StandardErrorCode::ResourceExhausted);
        host.release.notify_one();
        let Response::Attached(binding) = first.await else {
            panic!("first create failed")
        };
        binding
    };
    grant(&mut peer, &binding);
    rejected(
        peer.send(create()).await,
        StandardErrorCode::ResourceExhausted,
    );
    assert_eq!(
        peer.send(Request::Detach(DetachRequest {
            attachment: binding.attachment.clone()
        }))
        .await,
        Response::Detached(binding.attachment)
    );
    let Response::Attached(retry) = peer.send(initial).await else {
        panic!("stable create rejected at capacity")
    };
    assert_eq!(binding.session, retry.session);
    assert_eq!(host.creates.load(Ordering::SeqCst), 1);
    assert_eq!(host.runtime.session_count(), 1);
}

async fn close_before_receipt(durable: bool) {
    let host = Arc::new(PausedHost::default());
    let mut config = ServerConfig::default();
    if durable {
        config.admission.receipt_retention = Duration::from_secs(1);
    }
    let mut server =
        ProtocolServer::<ReferenceDomain>::with_runtime(config, host.binding()).unwrap();
    if durable {
        server = server.with_durable_journal(Arc::new(
            MemoryJournal::<ReferenceDomain>::with_capacity(32.try_into().unwrap()),
        ));
    }
    host.release.notify_one();
    let (mut peer, binding) = Peer::connected(server, CapabilitySet::new()).create().await;
    host.entered.notified().await;
    grant(&mut peer, &binding);
    let input = submit(&binding);
    let first = peer.send(input.clone());
    tokio::pin!(first);
    tokio::select! { _=host.entered.notified()=>{}, result=&mut first=>panic!("before host barrier: {result:?}") }
    let close = Request::Close(CloseRequest {
        attachment: binding.attachment.clone(),
        invocation: InvocationId::generate(),
    });
    let receipt = peer.send(close.clone()).await;
    assert_eq!(receipt, Response::Closed(binding.session.clone()));
    assert_eq!(peer.send(close.clone()).await, receipt);
    assert_eq!(host.closes.load(Ordering::SeqCst), 1);
    rejected(
        peer.send(submit(&binding)).await,
        StandardErrorCode::InvalidPrecondition,
    );
    let next = || {
        peer.server
            .next_events(&peer.connection, &binding.attachment, &peer.grants, 8)
    };
    let pending = next();
    tokio::pin!(pending);
    assert!(
        timeout(Duration::from_millis(50), &mut pending)
            .await
            .is_err(),
        "reader ended before a prior admission settled"
    );
    host.release.notify_one();
    let accepted = first.await;
    assert!(matches!(accepted, Response::Accepted(_)));
    assert_eq!(peer.send(input).await, accepted);
    let mut events = pending.await.unwrap();
    let mut sequence = 0_u64;
    while !events.is_empty() {
        for event in events {
            sequence = sequence.checked_add(1).unwrap();
            let position = event.header.metadata.position;
            assert_eq!(position.sequence.get(), sequence);
            assert_eq!(event.message.is_terminal(), sequence == 7);
            peer.server
                .record_emitted(&peer.connection, &binding.attachment, &position)
                .unwrap();
        }
        events = next().await.unwrap();
    }
    assert_eq!(sequence, 7);
    assert_eq!(host.runtime.execution_count(), 1);
    if durable {
        tokio::time::sleep(Duration::from_millis(1010)).await;
        for _ in 0..2 {
            rejected(
                peer.send(close.clone()).await,
                StandardErrorCode::InvalidPrecondition,
            );
        }
        assert_eq!(host.closes.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn close_preserves_old_receipts_and_drains_prior_admissions_before_eof() {
    for durable in [false, true] {
        timeout(Duration::from_secs(5), close_before_receipt(durable))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn transfer_of_ownership_invalidates_an_already_pulled_delivery_before_handoff() {
    let host = ReferenceRuntime::new();
    let journal = Arc::new(MemoryJournal::<ReferenceDomain>::with_capacity(
        32.try_into().unwrap(),
    ));
    let mut config = ServerConfig::default();
    let ttl = Duration::from_millis(250);
    config.admission.ownership_lease = ttl;
    let server = ProtocolServer::<ReferenceDomain>::with_runtime(config, host.binding())
        .unwrap()
        .with_durable_journal(journal.clone());
    let (mut peer, binding) = Peer::connected(server, CapabilitySet::new()).create().await;
    grant(&mut peer, &binding);
    assert!(matches!(
        peer.send(submit(&binding)).await,
        Response::Accepted(_)
    ));
    let id = &binding.attachment;
    let batch = timeout(
        Duration::from_secs(3),
        peer.server
            .next_events(&peer.connection, id, &peer.grants, 1),
    )
    .await
    .unwrap()
    .unwrap();
    let position = &batch.first().unwrap().header.metadata.position;
    assert!(peer.server.attachment(&peer.connection, id).is_ok());
    // Wait until no observation remains to renew the lease.
    timeout(Duration::from_secs(3), async {
        while !journal
            .entries(binding.session.as_str())
            .last()
            .is_some_and(|e| e.envelope.message.is_terminal())
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    tokio::time::sleep(ttl).await;
    let _next = journal
        .acquire(binding.session.as_str(), "next-owner", 1000)
        .await
        .unwrap();
    assert!(peer.server.attachment(&peer.connection, id).is_err());
    assert!(peer
        .server
        .record_emitted(&peer.connection, id, position)
        .is_err());
}

#[path = "continuity/retirement.rs"]
mod retirement;
