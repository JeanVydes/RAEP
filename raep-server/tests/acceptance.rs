//! Production path: real handshake, attachment authorization, host effect and replay.
use raep_ports::*;
use raep_server::{
    ConnectionContext, OperationRegistry, ProtocolServer, RuntimeBinding, ServerConfig,
};
use raep_types::*;
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::Notify;

#[derive(Default)]
struct Host {
    entered: Notify,
    resume: Notify,
    calls: AtomicUsize,
}
impl Authorizer for Host {
    type Error = std::convert::Infallible;
    fn authorize<'a>(
        &'a self,
        _: &'a Principal,
        _: &'a ScopeCheck,
    ) -> BoxFuture<'a, Result<Authorization, Self::Error>> {
        Box::pin(async { Ok(Authorization::Allowed) })
    }
}
impl AgentDiscovery for Host {
    fn discover<'a>(&'a self, _: &'a Principal) -> RuntimeFuture<'a, Vec<AgentDescriptor>> {
        Box::pin(async { Ok(vec![]) })
    }
}
impl SessionAccess for Host {
    fn create<'a>(
        &'a self,
        _: &'a InvocationContext,
        _: &'a AgentId,
    ) -> RuntimeFuture<'a, SessionId> {
        Box::pin(async { Err(RuntimeError::Unsupported) })
    }
    fn exists<'a>(&'a self, _: &'a Principal, session: &'a SessionId) -> RuntimeFuture<'a, bool> {
        Box::pin(async move { Ok(session.as_str() != "missing") })
    }
    fn close<'a>(&'a self, _: &'a InvocationContext, _: &'a SessionId) -> RuntimeFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }
}
impl ExecutionControl for Host {
    fn submit<'a>(
        &'a self,
        _: &'a InvocationContext,
        session: &'a SessionId,
        _: Message,
    ) -> RuntimeFuture<'a, ExecutionId> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if session.as_str() == "blocked" {
                self.entered.notify_one();
                self.resume.notified().await;
            }
            Ok(ExecutionId::generate())
        })
    }
    fn cancel<'a>(&'a self, _: &'a InvocationContext, _: &'a ExecutionId) -> RuntimeFuture<'a, ()> {
        Box::pin(async { panic!("a foreign execution must not reach cancellation") })
    }
}
impl ExecutionObservationPort for Host {
    fn next<'a>(
        &'a self,
        _: &'a ExecutionId,
        _: Option<&'a ObservationCursor>,
    ) -> RuntimeFuture<'a, Option<(ObservationCursor, Event)>> {
        Box::pin(async { Ok(None) })
    }
}
impl InteractionAccess for Host {
    fn respond<'a>(
        &'a self,
        _: &'a InvocationContext,
        _: &'a SessionId,
        _: &'a InteractionId,
        _: InteractionAnswer,
    ) -> RuntimeFuture<'a, ()> {
        Box::pin(async { Err(RuntimeError::NotFound) })
    }
}
impl ResourceAccess for Host {
    fn belongs_to<'a>(
        &'a self,
        _: &'a Principal,
        _: &'a SessionId,
        _: &'a ResourceRef,
    ) -> RuntimeFuture<'a, bool> {
        Box::pin(async { Ok(false) })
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
    server: ProtocolServer,
    host: Arc<Host>,
    connection: ConnectionContext,
}
impl Fixture {
    fn new(limit: usize) -> Self {
        let host = Arc::new(Host::default());
        let runtime = RuntimeBinding::new(
            host.clone(),
            host.clone(),
            host.clone(),
            host.clone(),
            host.clone(),
            host.clone(),
            OperationRegistry::new(4, 4096, 4096),
        );
        let mut config = ServerConfig::default();
        config.admission.sessions = limit.try_into().unwrap();
        let server = ProtocolServer::with_runtime(config, runtime).unwrap();
        let auth = Authentication {
            principal: Principal {
                subject: SubjectId::generate(),
                tenant: None,
            },
            expires_at_millis: None,
        };
        let (connection, _) = server
            .negotiate(
                auth,
                Negotiate {
                    client: ClientId::generate(),
                    capabilities: vec![],
                },
                0,
            )
            .unwrap();
        Self {
            server,
            host,
            connection,
        }
    }
    async fn dispatch(&self, request: Request) -> Response {
        let id = FrameId::generate();
        let response = self
            .server
            .dispatch(
                &self.connection,
                Envelope::new(id.clone(), 0, (), request),
                self.host.as_ref(),
                1_900_000_000_000,
            )
            .await;
        assert_eq!(response.header.metadata.request, id);
        response.message
    }
    async fn attach(&self, session: &str, access: AttachAccess) -> Result<AttachmentId, ErrorCode> {
        match self
            .dispatch(Request::Attach(AttachRequest {
                target: SessionTarget::Existing(SessionId::new(session).unwrap()),
                access,
                invocation: InvocationId::generate(),
                after: None,
            }))
            .await
        {
            Response::Attached(binding) => Ok(binding.attachment),
            Response::Rejected(error) => Err(error.code),
            other => panic!("unexpected {other:?}"),
        }
    }
}

fn submit(id: &AttachmentId) -> Request {
    Request::Submit(SubmitRequest {
        attachment: id.clone(),
        invocation: InvocationId::new("submit").unwrap(),
        message: Message {
            id: MessageId::new("message").unwrap(),
            content: Content::new(vec![ContentPart::Text("one input".into())]).unwrap(),
        },
    })
}

fn run(future: impl std::future::Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(async {
            tokio::time::timeout(Duration::from_secs(5), future)
                .await
                .unwrap()
        })
}

#[test]
fn attachment_role_and_generation_fence_real_effects_and_idempotent_retransmission() {
    run(async {
        let f = Fixture::new(1);
        let first = f
            .attach("demo", AttachAccess::AcquireController)
            .await
            .unwrap();
        let reader = f.attach("demo", AttachAccess::Observe).await.unwrap();
        for id in [reader, AttachmentId::generate()] {
            assert!(matches!(
                f.dispatch(submit(&id)).await,
                Response::Rejected(ProtocolError {
                    code: ErrorCode::Standard(StandardErrorCode::Forbidden),
                    ..
                })
            ));
        }
        let receipt = f.dispatch(submit(&first)).await;
        assert!(matches!(receipt, Response::Accepted(_)));
        let replacement = f
            .attach(
                "demo",
                AttachAccess::ReplaceController {
                    expected: first.clone(),
                },
            )
            .await
            .unwrap();
        assert!(matches!(
            f.dispatch(submit(&first)).await,
            Response::Rejected(_)
        ));
        assert_eq!(f.dispatch(submit(&replacement)).await, receipt);
        assert_eq!(f.host.calls.load(Ordering::SeqCst), 1);
    })
}

#[test]
fn missing_resource_and_unsupported_mechanism_are_rejected_before_execution() {
    run(async {
        let f = Fixture::new(1);
        let attachment = f
            .attach("demo", AttachAccess::AcquireController)
            .await
            .unwrap();
        let unknown = ExecutionId::generate();
        let cancellation = f
            .dispatch(Request::Cancel(CancelRequest {
                attachment: attachment.clone(),
                invocation: InvocationId::generate(),
                execution: unknown.clone(),
            }))
            .await;
        assert!(matches!(
            cancellation,
            Response::Rejected(ProtocolError {
                code: ErrorCode::Standard(StandardErrorCode::NotFound),
                ..
            })
        ));
        let steering = f
            .dispatch(Request::Steer(SteerRequest {
                attachment,
                invocation: InvocationId::generate(),
                execution: unknown,
                content: Content::new(vec![ContentPart::Text("stop".into())]).unwrap(),
            }))
            .await;
        assert!(matches!(
            steering,
            Response::Rejected(ProtocolError {
                code: ErrorCode::Standard(StandardErrorCode::CapabilityRequired),
                ..
            })
        ));
        assert_eq!(f.host.calls.load(Ordering::SeqCst), 0);
    })
}

#[test]
fn unverified_targets_cannot_consume_bounded_session_capacity() {
    run(async {
        let f = Fixture::new(1);
        assert!(f.attach("missing", AttachAccess::Observe).await.is_err());
        f.attach("known", AttachAccess::Observe).await.unwrap();
        assert_eq!(
            f.attach("other", AttachAccess::Observe).await,
            Err(ErrorCode::Standard(StandardErrorCode::ResourceExhausted))
        );
    })
}

#[test]
fn a_slow_host_effect_does_not_block_an_independent_session() {
    run(async {
        let f = Fixture::new(2);
        let blocked = f
            .attach("blocked", AttachAccess::AcquireController)
            .await
            .unwrap();
        let fast = f
            .attach("fast", AttachAccess::AcquireController)
            .await
            .unwrap();
        let (first, ()) = futures_util::future::join(f.dispatch(submit(&blocked)), async {
            f.host.entered.notified().await;
            assert!(matches!(
                f.dispatch(submit(&fast)).await,
                Response::Accepted(_)
            ));
            f.host.resume.notify_one();
        })
        .await;
        assert!(matches!(first, Response::Accepted(_)));
        assert_eq!(f.host.calls.load(Ordering::SeqCst), 2);
    })
}
