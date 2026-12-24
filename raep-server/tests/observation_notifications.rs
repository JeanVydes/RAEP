#![cfg(test)]
//! A host can park a replayable read instead of repeatedly consulting storage.
//! Each synthetic execution has a single immutable terminal record.
use raep_ports::*;
use raep_reference::*;
use raep_server::{
    ConnectionContext, OperationRegistry, ProtocolServer, RuntimeBinding, ServerConfig,
};
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::sync::Notify;

#[path = "acceptance/host.rs"]
mod host;
use host::Host;

struct Run {
    session: SessionId,
    principal: Principal,
    record: Mutex<Option<Event>>,
    changed: Notify,
    waiting: Notify,
    reads: AtomicUsize,
    requested: AtomicUsize,
}

impl Run {
    fn commit(&self, execution_id: ExecutionId, outcome: ExecutionOutcome) -> Event {
        let event = Event::Execution(ExecutionObservationPayload {
            execution_id,
            observation: ExecutionObservation::Lifecycle(ExecutionLifecycle::Settled { outcome }),
        });
        assert!(self.record.lock().unwrap().replace(event.clone()).is_none());
        // Publish after commit; notifications carry no data.
        self.changed.notify_waiters();
        event
    }

    async fn read(&self) -> Event {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            self.reads.fetch_add(1, Ordering::SeqCst);
            if let Some(event) = self.record.lock().unwrap().clone() {
                return event;
            }
            self.waiting.notify_one();
            changed.await;
        }
    }
}

#[derive(Default)]
struct Source(Mutex<BTreeMap<ExecutionId, Arc<Run>>>);
impl Source {
    fn run(&self, id: &ExecutionId) -> Result<Arc<Run>, RuntimeError> {
        self.0
            .lock()
            .unwrap()
            .get(id)
            .cloned()
            .ok_or(RuntimeError::NotFound)
    }
}

impl ExecutionObservationPort<ReferenceDomain> for Source {
    fn next<'a>(
        &'a self,
        id: &'a ExecutionId,
        after: Option<&'a ObservationCursor>,
    ) -> RuntimeFuture<'a, Option<(ObservationCursor, Event)>> {
        Box::pin(async move {
            let run = self.run(id)?;
            assert!(after.is_none(), "unexpected read after terminal");
            let event = run.read().await;
            Ok(Some((ObservationCursor::new("terminal".into())?, event)))
        })
    }
}

impl ExecutionControl<ReferenceDomain> for Source {
    fn submit<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        session: &'a SessionId,
        _: Message,
    ) -> RuntimeFuture<'a, ExecutionId> {
        Box::pin(async move {
            let id = ExecutionId::generate();
            self.0.lock().unwrap().insert(
                id.clone(),
                Arc::new(Run {
                    session: session.clone(),
                    principal: ctx.principal().clone(),
                    record: Mutex::default(),
                    changed: Notify::new(),
                    waiting: Notify::new(),
                    reads: AtomicUsize::default(),
                    requested: AtomicUsize::default(),
                }),
            );
            Ok(id)
        })
    }

    fn cancel<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        execution: &'a ExecutionId,
    ) -> RuntimeFuture<'a, ()> {
        Box::pin(async move {
            self.run(execution)?
                .requested
                .fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
    }
}

impl ResourceAccess<ReferenceDomain> for Source {
    fn belongs_to<'a>(
        &'a self,
        principal: &'a Principal,
        session: &'a SessionId,
        resource: &'a ResourceRef,
    ) -> RuntimeFuture<'a, bool> {
        Box::pin(async move {
            let ResourceRef::Execution(id) = resource else {
                return Ok(false);
            };
            let run = self.run(id)?;
            Ok(&run.session == session && &run.principal == principal)
        })
    }

    fn resolve<'a>(
        &'a self,
        _: &'a Principal,
        _: &'a ResourceRef,
    ) -> RuntimeFuture<'a, ResourceResult> {
        Box::pin(async { Err(RuntimeError::NotFound) })
    }
}

struct Fixture {
    server: ProtocolServer<ReferenceDomain>,
    connection: ConnectionContext,
    source: Arc<Source>,
    host: Arc<Host>,
}

impl Fixture {
    fn new() -> Self {
        let source = Arc::new(Source::default());
        let host = Arc::new(Host::default());
        let binding = RuntimeBinding::new(
            host.clone(),
            host.clone(),
            source.clone(),
            source.clone(),
            host.clone(),
            source.clone(),
            OperationRegistry::<ReferenceDomain>::new(1, 4096, 4096),
        );
        let server = ProtocolServer::with_runtime(ServerConfig::default(), binding).unwrap();
        let auth = Authentication {
            principal: Principal {
                subject: SubjectId::generate(),
                tenant: None,
            },
            expires_at_millis: None,
        };
        let offer = Negotiate {
            client: ClientId::generate(),
            domain: ReferenceDomain::identity().unwrap(),
            capabilities: vec![],
        };
        let (connection, _) = server.negotiate(auth, offer, 0).unwrap();
        Self {
            server,
            connection,
            source,
            host,
        }
    }

    async fn send(&self, request: Request) -> Response {
        let envelope = Envelope::new(FrameId::generate(), 0, (), request);
        self.server
            .dispatch(&self.connection, envelope, self.host.as_ref(), 1)
            .await
            .message
    }

    async fn start(&self) -> (AttachmentId, ExecutionId, Arc<Run>) {
        let attached = self
            .send(Request::Attach(AttachRequest {
                target: SessionTarget::Existing(SessionId::generate()),
                invocation: InvocationId::generate(),
                access: AttachAccess::AcquireController,
                after: None,
            }))
            .await;
        let Response::Attached(binding) = attached else {
            panic!("{attached:?}")
        };
        let submitted = self
            .send(Request::Submit(SubmitRequest {
                attachment: binding.attachment.clone(),
                invocation: InvocationId::generate(),
                message: Message {
                    id: MessageId::generate(),
                    content: Content::new(vec![ContentPart::Text("wait".into())]).unwrap(),
                },
            }))
            .await;
        let Response::Accepted(ExecutionAccepted { execution }) = submitted else {
            panic!("{submitted:?}")
        };
        let run = self.source.run(&execution).unwrap();
        run.waiting.notified().await;
        (binding.attachment, execution, run)
    }

    async fn verify(&self, attachment: &AttachmentId, expected: &Event) {
        let events = self
            .server
            .next_events(&self.connection, attachment, self.host.as_ref(), 1)
            .await
            .unwrap();
        let [only] = events.as_slice() else {
            panic!("missing observation")
        };
        assert_eq!(&only.message, expected);
    }
}

async fn concurrent_reads() {
    let fixture = Fixture::new();
    let (a, first, idle) = fixture.start().await;
    let (b, second, ready) = fixture.start().await;
    // Both host reads are registered. Neither should poll on a 40 ms timer.
    tokio::time::sleep(Duration::from_millis(165)).await;
    assert_eq!(idle.reads.load(Ordering::SeqCst), 1);
    assert_eq!(ready.reads.load(Ordering::SeqCst), 1);
    let event = ready.commit(second, ExecutionOutcome::Completed { stop_reason: None });
    fixture.verify(&b, &event).await;
    assert_eq!(ready.reads.load(Ordering::SeqCst), 2);
    assert_eq!(idle.reads.load(Ordering::SeqCst), 1);

    let receipt = fixture
        .send(Request::Cancel(CancelRequest {
            attachment: a.clone(),
            invocation: InvocationId::generate(),
            execution: first.clone(),
        }))
        .await;
    assert_eq!(receipt, Response::CancellationRequested(first.clone()));
    assert_eq!(idle.requested.load(Ordering::SeqCst), 1);
    assert_eq!(idle.reads.load(Ordering::SeqCst), 1);
    // Dropping a second read of the same cursor must not consume the
    // eventual event or interrupt the live observer.
    {
        let mut other = fixture.source.next(&first, None);
        std::future::poll_fn(|cx| {
            assert!(other.as_mut().poll(cx).is_pending());
            std::task::Poll::Ready(())
        })
        .await;
    }
    let cancelled = idle.commit(first.clone(), ExecutionOutcome::Cancelled);
    fixture.verify(&a, &cancelled).await;
    assert_eq!(idle.reads.load(Ordering::SeqCst), 3);
    // The notification is gone, but the record is still replayable.
    let replay = fixture.source.next(&first, None).await.unwrap().unwrap();
    assert_eq!(replay.0.as_str(), "terminal");
    assert_eq!(replay.1, cancelled);
}

#[test]
fn independent_notifications_do_not_poll_or_infer_settlement_from_cancellation() {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(async {
            tokio::time::timeout(Duration::from_secs(5), concurrent_reads())
                .await
                .unwrap();
        });
}
