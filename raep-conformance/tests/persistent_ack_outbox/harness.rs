//! Shared test harness for `persistent_ack_outbox`.

use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};
use std::time::Duration;

use raep_client::Client;
use raep_conformance::reference_runtime::ReferenceRuntime;
use raep_memory::PersistentJournal;
use raep_ports::{
    ExecutionObservationPort, InvocationContext, ObservationCursor, RuntimeError, RuntimeFuture,
    SessionAccess,
};
use raep_reference::*;
use raep_server::{
    operations::OperationRegistry, runtime::RuntimeBinding, ProtocolServer, ServerConfig,
};

use super::{auth, carrier};

pub(super) struct TempDir(pub(super) PathBuf);

impl TempDir {
    pub(super) fn new(label: &str) -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("ack-outbox-{label}-{}-{nanos}", std::process::id()));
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

pub(super) fn nz(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

pub(super) async fn reopen(dir: &std::path::Path) -> Arc<PersistentJournal<ReferenceDomain>> {
    for _ in 0..100 {
        match PersistentJournal::<ReferenceDomain>::open(dir, nz(16), nz(16)) {
            Ok(journal) => return Arc::new(journal),
            Err(raep_ports::DurableStorageError::LeaseHeld) => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(error) => panic!("unexpected journal reopen error: {error:?}"),
        }
    }
    panic!("journal lock was not released after shutdown");
}

pub(super) struct AckSpy {
    inner: ReferenceRuntime,
    fail_remaining: AtomicUsize,
    acks: Mutex<Vec<(ExecutionId, ObservationCursor, bool)>>,
}

impl AckSpy {
    pub(super) fn new(inner: ReferenceRuntime, fail_count: usize) -> Arc<Self> {
        Arc::new(Self {
            inner,
            fail_remaining: AtomicUsize::new(fail_count),
            acks: Mutex::new(Vec::new()),
        })
    }

    fn binding(self: &Arc<Self>) -> RuntimeBinding<ReferenceDomain> {
        let host = Arc::new(self.inner.clone());
        RuntimeBinding::new(
            host.clone(),
            host.clone(),
            host.clone(),
            self.clone(),
            host.clone(),
            host,
            OperationRegistry::<ReferenceDomain>::new(8, 16 * 1024, 64 * 1024),
        )
    }

    pub(super) fn terminal_acks(&self) -> Vec<(ExecutionId, ObservationCursor)> {
        self.acks
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, _, terminal)| *terminal)
            .map(|(id, cur, _)| (id.clone(), cur.clone()))
            .collect()
    }
}

impl ExecutionObservationPort<ReferenceDomain> for AckSpy {
    fn next<'a>(
        &'a self,
        id: &'a ExecutionId,
        after: Option<&'a ObservationCursor>,
    ) -> RuntimeFuture<'a, Option<(ObservationCursor, Event)>> {
        self.inner.next(id, after)
    }

    fn acknowledge<'a>(
        &'a self,
        id: &'a ExecutionId,
        cursor: &'a ObservationCursor,
        terminal: bool,
    ) -> RuntimeFuture<'a, ()> {
        Box::pin(async move {
            if terminal {
                let prev = self.fail_remaining.load(Ordering::SeqCst);
                if prev > 0 {
                    self.fail_remaining.fetch_sub(1, Ordering::SeqCst);
                    return Err(RuntimeError::Failed {
                        retryable: true,
                        message: "injected ack I/O failure".into(),
                    });
                }
            }
            self.acks
                .lock()
                .unwrap()
                .push((id.clone(), cursor.clone(), terminal));
            Ok(())
        })
    }
}

pub(super) async fn spawn_server(
    spy: &Arc<AckSpy>,
    journal: Arc<PersistentJournal<ReferenceDomain>>,
    lease_ms: u64,
) -> (
    SocketAddr,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let mut cfg = ServerConfig::default();
    cfg.admission.ownership_lease = Duration::from_millis(lease_ms);
    let server = ProtocolServer::with_runtime(cfg, spy.binding())
        .unwrap()
        .with_durable_journal(journal);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let state = raep_http::shared_state(server, auth::AllowAlice, auth::Authenticator, 4).unwrap();
    let router = raep_http::router(state);
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                let _ = stop_rx.await;
            })
            .await
            .unwrap();
    });
    (addr, stop_tx, task)
}

pub(super) async fn connect_ws(
    addr: SocketAddr,
) -> Client<ReferenceDomain, carrier::WebSocketCarrier> {
    let mut req = tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(
        format!("ws://{addr}/raep/v3/ws"),
    )
    .unwrap();
    req.headers_mut()
        .insert("Sec-WebSocket-Protocol", "raep.v3".parse().unwrap());
    req.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", auth::TOKEN).parse().unwrap(),
    );
    let (stream, _) = tokio_tungstenite::connect_async(req).await.unwrap();
    let offer = Negotiate {
        client: ClientId::generate(),
        domain: ReferenceDomain::identity().unwrap(),
        capabilities: vec![AdvertisedCapability::Known(
            StandardCapability::DurableRecovery,
        )],
    };
    Client::connect(carrier::WebSocketCarrier(stream), offer, 8)
        .await
        .unwrap()
}

pub(super) async fn exchange(
    client: &mut Client<ReferenceDomain, carrier::WebSocketCarrier>,
    request: Request,
) -> Response {
    let id = client
        .send(Envelope::new(FrameId::generate(), 0, (), request))
        .await
        .unwrap();
    loop {
        match client.receive().await.unwrap().unwrap().frame {
            Frame::Response(reply) => {
                assert_eq!(reply.header.metadata.request, id);
                return reply.message;
            }
            Frame::Event(_) => {}
            other => panic!("unexpected frame: {other:?}"),
        }
    }
}

pub(super) async fn submit_and_wait_terminal(
    client: &mut Client<ReferenceDomain, carrier::WebSocketCarrier>,
    binding: &AttachmentId,
) -> ExecutionId {
    let submit = Request::Submit(SubmitRequest {
        attachment: binding.clone(),
        invocation: InvocationId::generate(),
        message: Message {
            id: MessageId::generate(),
            content: Content::new(vec![ContentPart::Text("ack-test".into())]).unwrap(),
        },
    });
    let Response::Accepted(accepted) = exchange(client, submit).await else {
        panic!("expected accepted");
    };
    loop {
        let item = tokio::time::timeout(Duration::from_secs(5), client.receive())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let Frame::Event(env) = item.frame {
            if matches!(
                env.message,
                Event::Execution(ref payload)
                    if payload.execution_id == accepted.execution
                        && payload.observation.is_terminal()
            ) {
                return accepted.execution;
            }
        }
    }
}

pub(super) async fn create_session(runtime: &ReferenceRuntime) -> SessionId {
    let ctx = InvocationContext::new(
        raep_core::OperationKey::new(
            Principal {
                subject: SubjectId::new("alice").unwrap(),
                tenant: None,
            },
            ResourceRef::Server,
            InvocationId::generate(),
        ),
        raep_core::Fingerprint::new([1; 32]),
        CapabilitySet::new(),
    );
    runtime
        .create(&ctx, &AgentId::new("demo").unwrap())
        .await
        .unwrap()
}
