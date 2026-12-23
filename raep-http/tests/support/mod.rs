//! Local host whose one real submit produces a replayable settlement.
use axum::{
    body::{to_bytes, Body},
    http::{Request as HttpRequest, StatusCode},
    Router,
};
use raep_http::{
    auth::{AllowAll, AuthError},
    router, shared_state,
};
use raep_ports::*;
use raep_reference::*;
use raep_server::{
    operations::OperationRegistry, runtime::RuntimeBinding, ProtocolServer, ServerConfig,
};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tower::ServiceExt;

pub(super) struct Token;
impl Authenticator for Token {
    type Error = AuthError;
    fn authenticate<'a>(
        &'a self,
        credential: &'a str,
    ) -> BoxFuture<'a, Result<Authentication, AuthError>> {
        Box::pin(async move {
            let subject = match credential {
                "alice" | "renewed" | "expired" | "short" => "alice",
                "bob" => "bob",
                _ => return Err(AuthError::Invalid),
            };
            Ok(Authentication {
                principal: Principal {
                    subject: SubjectId::new(subject).unwrap(),
                    tenant: None,
                },
                expires_at_millis: match credential {
                    "expired" => Some(1),
                    "short" => Some(
                        i64::try_from(
                            std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .unwrap()
                                .as_millis(),
                        )
                        .unwrap()
                        .saturating_add(200),
                    ),
                    _ => None,
                },
            })
        })
    }
    fn refresh<'a>(
        &'a self,
        credential: &'a str,
    ) -> BoxFuture<'a, Result<Authentication, AuthError>> {
        self.authenticate(credential)
    }
}

#[derive(Default)]
pub struct Host {
    pub count: AtomicUsize,
    pub read_started: tokio::sync::Notify,
    pub release_read: tokio::sync::Notify,
}
impl AgentDiscovery<ReferenceDomain> for Host {
    fn discover<'a>(&'a self, _: &'a Principal) -> RuntimeFuture<'a, Vec<AgentDescriptor>> {
        Box::pin(async { Ok(Vec::new()) })
    }
}
impl SessionAccess<ReferenceDomain> for Host {
    fn create<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        _: &'a AgentId,
    ) -> RuntimeFuture<'a, SessionId> {
        Box::pin(async { Ok(SessionId::new("s1").unwrap()) })
    }
    fn exists<'a>(&'a self, _: &'a Principal, id: &'a SessionId) -> RuntimeFuture<'a, bool> {
        Box::pin(async move { Ok(id.as_str() == "s1") })
    }
    fn close<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        _: &'a SessionId,
    ) -> RuntimeFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }
}
impl ExecutionControl<ReferenceDomain> for Host {
    fn submit<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        _: &'a SessionId,
        _: Message,
    ) -> RuntimeFuture<'a, ExecutionId> {
        self.count.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Ok(ExecutionId::new("accepted").unwrap()) })
    }
    fn cancel<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        _: &'a ExecutionId,
    ) -> RuntimeFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }
}
impl ExecutionObservationPort<ReferenceDomain> for Host {
    fn next<'a>(
        &'a self,
        execution: &'a ExecutionId,
        after: Option<&'a ObservationCursor>,
    ) -> RuntimeFuture<'a, Option<(ObservationCursor, Event)>> {
        Box::pin(async move {
            if after.is_some() {
                return Ok(None);
            }
            let observation = ExecutionObservation::Lifecycle(ExecutionLifecycle::Settled {
                outcome: ExecutionOutcome::Completed { stop_reason: None },
            });
            Ok(Some((
                ObservationCursor::new("end".into())?,
                Event::Execution(ExecutionObservationPayload {
                    execution_id: execution.clone(),
                    observation,
                }),
            )))
        })
    }
}
impl InteractionAccess<ReferenceDomain> for Host {
    fn respond<'a>(
        &'a self,
        _: &'a InvocationContext<ReferenceResource>,
        _: &'a SessionId,
        _: &'a InteractionId,
        _: InteractionAnswer,
    ) -> RuntimeFuture<'a, ()> {
        Box::pin(async { Err(RuntimeError::NotFound) })
    }
}
impl ResourceAccess<ReferenceDomain> for Host {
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
        resource: &'a ResourceRef,
    ) -> RuntimeFuture<'a, ResourceResult> {
        Box::pin(async move {
            self.read_started.notify_one();
            self.release_read.notified().await;
            Ok(ResourceResult {
                resource: resource.clone(),
                content: Content::new(vec![ContentPart::Text("private result".into())]).unwrap(),
            })
        })
    }
}
pub fn deployment() -> (Router, Arc<Host>) {
    deployment_with(AllowAll)
}

pub fn deployment_with<A: Authorizer<ReferenceResource> + Send + Sync + 'static>(
    policy: A,
) -> (Router, Arc<Host>) {
    let (state, host) = configured(policy, ServerConfig::default());
    (router(state), host)
}

pub(super) fn configured<A: Authorizer<ReferenceResource>>(
    policy: A,
    config: ServerConfig,
) -> (raep_http::Shared<ReferenceDomain, A, Token>, Arc<Host>) {
    let host = Arc::new(Host::default());
    let runtime = RuntimeBinding::new(
        host.clone(),
        host.clone(),
        host.clone(),
        host.clone(),
        host.clone(),
        host.clone(),
        OperationRegistry::<ReferenceDomain>::new(4, 4096, 4096),
    );
    let server = ProtocolServer::with_runtime(config, runtime).unwrap();
    (shared_state(server, policy, Token, 4).unwrap(), host)
}
pub async fn post(
    app: &Router,
    token: &str,
    id: Option<&ConnectionId>,
    frame: Frame,
) -> (StatusCode, Option<Frame>) {
    let mut req = HttpRequest::post("/raep/v2/commands")
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json");
    if let Some(id) = id {
        req = req.header("x-raep-connection-id", id.as_str());
    }
    let response = app
        .clone()
        .oneshot(
            req.body(Body::from(serde_json::to_vec(&frame).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (status, serde_json::from_slice(&body).ok())
}
pub async fn negotiate(app: &Router) -> ConnectionId {
    let offer = Negotiate {
        client: ClientId::generate(),
        domain: ReferenceDomain::identity().unwrap(),
        capabilities: Vec::new(),
    };
    let frame = Frame::Control(Envelope::new(
        FrameId::generate(),
        0,
        (),
        Control::Negotiate(offer),
    ));
    let (status, result) = post(app, "alice", None, frame).await;
    assert_eq!(status, StatusCode::OK);
    let Some(Frame::Control(Envelope {
        message: Control::Welcome(welcome),
        ..
    })) = result
    else {
        panic!("missing welcome")
    };
    welcome.connection
}
pub fn request(message: Request) -> Frame {
    Frame::Request(Envelope::new(FrameId::generate(), 0, (), message))
}
pub async fn attach(app: &Router, connection: &ConnectionId, access: AttachAccess) -> Attachment {
    let frame = request(Request::Attach(AttachRequest {
        target: SessionTarget::Existing(SessionId::new("s1").unwrap()),
        access,
        after: None,
        invocation: InvocationId::generate(),
    }));
    let (status, message) = post(app, "alice", Some(connection), frame).await;
    assert_eq!(status, StatusCode::OK, "{message:?}");
    let Some(Frame::Response(Envelope {
        message: Response::Attached(binding),
        ..
    })) = message
    else {
        panic!("missing attachment")
    };
    binding
}
pub fn submit(attachment: &AttachmentId) -> Frame {
    request(Request::Submit(SubmitRequest {
        attachment: attachment.clone(),
        invocation: InvocationId::new("submit").unwrap(),
        message: Message {
            id: MessageId::new("message").unwrap(),
            content: Content::new(vec![ContentPart::Text("hi".into())]).unwrap(),
        },
    }))
}
