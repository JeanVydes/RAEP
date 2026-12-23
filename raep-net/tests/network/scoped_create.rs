//! Real TCP conformance for a recognized but uninstalled scoped creation target.
use super::*;
use raep_ports::{InvocationContext, RuntimeFuture, SessionAccess};
use raep_server::{OperationRegistry, RuntimeBinding};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

struct CountedSessions {
    inner: Arc<ReferenceRuntime>,
    calls: AtomicUsize,
}

impl SessionAccess<ReferenceDomain> for CountedSessions {
    fn create<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        agent: &'a AgentId,
    ) -> RuntimeFuture<'a, SessionId> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if agent.as_str() == "uncertain" {
            return Box::pin(async {
                Err(raep_ports::RuntimeError::OutcomeUnknown {
                    message: "host did not confirm".into(),
                })
            });
        }
        self.inner.create(ctx, agent)
    }

    fn exists<'a>(&'a self, who: &'a Principal, id: &'a SessionId) -> RuntimeFuture<'a, bool> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner.exists(who, id)
    }

    fn close<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        id: &'a SessionId,
    ) -> RuntimeFuture<'a, ()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner.close(ctx, id)
    }
}

async fn dormant_host() -> (Endpoint, Arc<CountedSessions>, JoinSet<()>) {
    let inner = Arc::new(ReferenceRuntime::new());
    let sessions = Arc::new(CountedSessions {
        inner: inner.clone(),
        calls: AtomicUsize::new(0),
    });
    let runtime = RuntimeBinding::new(
        inner.clone(),
        sessions.clone(),
        inner.clone(),
        inner.clone(),
        inner.clone(),
        inner,
        OperationRegistry::<ReferenceDomain>::new(0, 1024, 1024),
    );
    let config = ServerConfig {
        allowed_capabilities: Some([StandardCapability::ScopedCreate].into_iter().collect()),
        ..ServerConfig::default()
    };
    let server = ProtocolServer::with_runtime(config, runtime).unwrap();
    let app = raep_http::router(raep_http::shared_state(server, AllowAll, Token, 4).unwrap());
    let (origin, tasks) = serve(app).await;
    (Endpoint::new(&origin, "alice").unwrap(), sessions, tasks)
}

async fn negotiate_without_installation(carrier: &mut NetworkCarrier<ReferenceDomain>) {
    let Some(Frame::Control(Envelope {
        message: Control::Hello(hello),
        ..
    })) = carrier.recv().await.unwrap()
    else {
        panic!("expected hello");
    };
    let requested = AdvertisedCapability::Known(StandardCapability::ScopedCreate);
    assert!(!hello.capabilities.contains(&requested));
    let mut proposal = offer();
    proposal.capabilities.push(requested);
    carrier
        .send(Envelope::new(FrameId::generate(), 0, (), Control::Negotiate(proposal)).into())
        .await
        .unwrap();
    let Some(Frame::Control(Envelope {
        message: Control::Welcome(welcome),
        ..
    })) = carrier.recv().await.unwrap()
    else {
        panic!("expected welcome");
    };
    assert!(!welcome
        .capabilities
        .contains(StandardCapability::ScopedCreate));
}

async fn command(carrier: &mut NetworkCarrier<ReferenceDomain>, request: Request) -> Response {
    let detached = match &request {
        Request::Detach(detach) => Some(detach.attachment.clone()),
        _ => None,
    };
    let request = frame(request);
    let id = request.header.id.clone();
    let kind = request.message.frame_kind();
    carrier.send(request.into()).await.unwrap();
    let first = carrier.recv().await.unwrap();
    // The removed binding's WS reader can finish before the Detach reply.
    // Its independent notice neither answers the request nor changes its result.
    let correlated = match first {
        Some(Frame::Control(Envelope {
            message: Control::DeliveryInterrupted(notice),
            ..
        })) if Some(&notice.attachment) == detached.as_ref() => carrier.recv().await.unwrap(),
        other => other,
    };
    let Some(Frame::Response(answer)) = correlated else {
        panic!("expected a correlated {kind:?} reply, received {correlated:?}");
    };
    assert_eq!(answer.header.metadata.request, id);
    answer.message
}

async fn check_uninstalled(
    mut carrier: NetworkCarrier<ReferenceDomain>,
    sessions: &CountedSessions,
) {
    negotiate_without_installation(&mut carrier).await;
    let expected_calls = sessions
        .calls
        .load(Ordering::SeqCst)
        .checked_add(1)
        .unwrap();
    let agent = AgentId::new("demo").unwrap();
    let ordinary = attach(SessionTarget::Create(agent.clone()));
    let Response::Attached(binding) =
        command(&mut carrier, Request::Attach(ordinary.clone())).await
    else {
        panic!("expected ordinary Create");
    };
    assert_eq!(sessions.calls.load(Ordering::SeqCst), expected_calls);
    let detach = Request::Detach(DetachRequest {
        attachment: binding.attachment.clone(),
    });
    assert_eq!(
        command(&mut carrier, detach).await,
        Response::Detached(binding.attachment)
    );

    // Keep the same ordinary bootstrap identity. The new target must not
    // replay it, conflict with it, or call the session access port.
    let scoped = AttachRequest {
        target: SessionTarget::ScopedCreate {
            target: agent,
            evidence: AdmissionEvidence::new(vec![11, 37]).unwrap(),
        },
        ..ordinary.clone()
    };
    let reply = command(&mut carrier, Request::Attach(scoped)).await;
    assert!(matches!(
        reply,
        Response::Rejected(ProtocolError {
            code: ErrorCode::Standard(StandardErrorCode::CapabilityRequired),
            ..
        })
    ));
    assert_eq!(sessions.calls.load(Ordering::SeqCst), expected_calls);
    let Response::Attached(replay) = command(&mut carrier, Request::Attach(ordinary)).await else {
        panic!("expected exact ordinary Create replay");
    };
    assert_eq!(replay.session, binding.session);
    assert_eq!(sessions.calls.load(Ordering::SeqCst), expected_calls);
    carrier.shutdown().await.unwrap();
}

#[tokio::test]
async fn scoped_create_is_unavailable_over_both_official_carriers() {
    let (endpoint, sessions, _tasks) = dormant_host().await;
    check_uninstalled(
        endpoint.websocket::<ReferenceDomain>().await.unwrap(),
        &sessions,
    )
    .await;
    check_uninstalled(
        endpoint.http_sse::<ReferenceDomain>().await.unwrap(),
        &sessions,
    )
    .await;
}

#[path = "scoped_create/live.rs"]
mod live;
