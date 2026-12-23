//! Volatile generation retirement against the real protocol path and bounded
//! reference host. This does not assert reclamation of host session rows.
use super::*;
use raep_server::{CreateScopeAdmin, CreateScopeError, Retirement};
use std::num::NonZeroUsize;

fn alice() -> Principal {
    Principal {
        subject: SubjectId::new("alice").unwrap(),
        tenant: None,
    }
}

fn installed(
    agents: &[AgentId],
) -> (
    ProtocolServer<ReferenceDomain>,
    Box<[CreateScopeAdmin<ReferenceDomain>]>,
    Arc<CountedSessions>,
) {
    let host = Arc::new(ReferenceRuntime::new());
    let sessions = Arc::new(CountedSessions {
        inner: host.clone(),
        calls: AtomicUsize::new(0),
    });
    let runtime = RuntimeBinding::new(
        host.clone(),
        sessions.clone(),
        host.clone(),
        host.clone(),
        host.clone(),
        host,
        OperationRegistry::<ReferenceDomain>::new(0, 1024, 1024),
    );
    let mut config = ServerConfig::default();
    config.admission.receipts_per_session = NonZeroUsize::new(2).unwrap();
    config.admission.receipt_retention = Duration::from_millis(1);
    let (server, admin) = ProtocolServer::with_scoped_creates(
        config,
        runtime,
        agents
            .iter()
            .cloned()
            .map(|agent| (alice(), agent))
            .collect(),
    )
    .unwrap();
    (server, admin, sessions)
}

async fn peer(mut carrier: NetworkCarrier<ReferenceDomain>) -> NetworkCarrier<ReferenceDomain> {
    let cap = AdvertisedCapability::Known(StandardCapability::ScopedCreate);
    let Some(Frame::Control(Envelope {
        message: Control::Hello(hello),
        ..
    })) = carrier.recv().await.unwrap()
    else {
        panic!("hello")
    };
    assert!(hello.capabilities.contains(&cap));
    let mut proposal = offer();
    proposal.capabilities.push(cap);
    carrier
        .send(Envelope::new(FrameId::generate(), 0, (), Control::Negotiate(proposal)).into())
        .await
        .unwrap();
    let Some(Frame::Control(Envelope {
        message: Control::Welcome(welcome),
        ..
    })) = carrier.recv().await.unwrap()
    else {
        panic!("welcome")
    };
    assert!(welcome
        .capabilities
        .contains(StandardCapability::ScopedCreate));
    carrier
}

fn request(agent: &AgentId, evidence: AdmissionEvidence, id: &InvocationId) -> Request {
    let mut create = attach(SessionTarget::ScopedCreate {
        target: agent.clone(),
        evidence,
    });
    create.invocation = id.clone();
    Request::Attach(create)
}

fn denied(response: Response, expected: StandardErrorCode) {
    let Response::Rejected(error) = response else {
        panic!("expected rejection")
    };
    assert_eq!(error.code, ErrorCode::Standard(expected));
}

async fn attached(carrier: &mut NetworkCarrier<ReferenceDomain>, create: Request) -> Attachment {
    let Response::Attached(binding) = command(carrier, create).await else {
        panic!("attach")
    };
    binding
}

async fn detach(carrier: &mut NetworkCarrier<ReferenceDomain>, binding: &Attachment) {
    assert_eq!(
        command(
            carrier,
            Request::Detach(DetachRequest {
                attachment: binding.attachment.clone(),
            })
        )
        .await,
        Response::Detached(binding.attachment.clone())
    );
}

#[tokio::test]
async fn scoped_replay_reconnects_before_retirement_but_cannot_rebind_after_it() {
    let agent = AgentId::new("demo").unwrap();
    let (server, admins, sessions) = installed(std::slice::from_ref(&agent));
    let app = raep_http::router(raep_http::shared_state(server, AllowAll, Token, 4).unwrap());
    let (origin, _tasks) = serve(app).await;
    let endpoint = Endpoint::new(&origin, "alice").unwrap();
    let mut ws = peer(endpoint.websocket::<ReferenceDomain>().await.unwrap()).await;
    let lane = &admins[0];

    // Losing an issuance reply does not strand a slot or expose bearer bytes.
    drop(lane.issue().unwrap());
    let lost = lane.current_lifetime().unwrap().unwrap();
    assert_eq!(lane.retire(lost), Ok(Retirement::Retired));
    let (first, proof) = lane.issue().unwrap();
    assert_eq!(lane.retire(lost), Ok(Retirement::AlreadyRetired));
    assert_eq!(lane.current_lifetime().unwrap(), Some(first));
    let id = InvocationId::generate();
    let create = request(&agent, proof, &id);
    let original = attached(&mut ws, create.clone()).await;
    detach(&mut ws, &original).await;
    ws.shutdown().await.unwrap();

    let mut http = peer(endpoint.http_sse::<ReferenceDomain>().await.unwrap()).await;
    tokio::time::sleep(Duration::from_millis(10)).await;
    let replay = attached(&mut http, create.clone()).await;
    assert_eq!(original.session, replay.session);
    assert_ne!(original.attachment, replay.attachment);
    assert_eq!(sessions.calls.load(Ordering::SeqCst), 1);
    detach(&mut http, &replay).await;
    let plain = Request::Attach(attach(SessionTarget::Create(agent.clone())));
    denied(
        command(&mut http, plain).await,
        StandardErrorCode::Forbidden,
    );
    assert_eq!(lane.retire(first), Ok(Retirement::Retired));
    let (second, fresh) = lane.issue().unwrap();
    denied(
        command(&mut http, create).await,
        StandardErrorCode::Forbidden,
    );
    let forged = AdmissionEvidence::new(vec![0; 44]).unwrap();
    denied(
        command(&mut http, request(&agent, forged, &id)).await,
        StandardErrorCode::Forbidden,
    );
    assert_eq!(sessions.calls.load(Ordering::SeqCst), 1);
    let newer = attached(&mut http, request(&agent, fresh, &id)).await;
    assert_ne!(newer.session, original.session);
    assert_eq!(sessions.inner.session_count(), 2);
    assert_eq!(lane.retire(first), Ok(Retirement::AlreadyRetired));
    assert_eq!(lane.retire(second), Ok(Retirement::Retired));
    http.shutdown().await.unwrap();
}

#[tokio::test]
async fn uncertain_attempt_does_not_block_129_retires_on_independent_lane() {
    let unknown = AgentId::new("uncertain").unwrap();
    let absent = AgentId::new("absent").unwrap();
    let (server, admin, sessions) = installed(&[unknown.clone(), absent.clone()]);
    let app = raep_http::router(raep_http::shared_state(server, AllowAll, Token, 4).unwrap());
    let (origin, _tasks) = serve(app).await;
    let endpoint = Endpoint::new(&origin, "alice").unwrap();
    let mut ws = peer(endpoint.websocket::<ReferenceDomain>().await.unwrap()).await;
    let stable = InvocationId::generate();
    let (uncertain, proof) = admin[0].issue().unwrap();
    assert_eq!(uncertain.slot(), 0);
    let original = request(&unknown, proof, &stable);
    denied(
        command(&mut ws, original.clone()).await,
        StandardErrorCode::Indeterminate,
    );
    assert_eq!(admin[0].retire(uncertain), Err(CreateScopeError::Busy));
    assert_eq!(
        admin[1].retire(uncertain),
        Err(CreateScopeError::WrongLifetime)
    );
    for i in 0..129 {
        let (current, proof) = admin[1].issue().unwrap();
        assert_eq!(current.slot(), 1);
        let create = request(&absent, proof.clone(), &stable);
        // Correct authenticated user, wrong original agent, legitimate slot bytes.
        denied(
            command(&mut ws, request(&unknown, proof, &stable)).await,
            StandardErrorCode::Forbidden,
        );
        denied(
            command(&mut ws, create.clone()).await,
            StandardErrorCode::NotFound,
        );
        denied(
            command(&mut ws, create.clone()).await,
            StandardErrorCode::NotFound,
        );
        assert_eq!(sessions.calls.load(Ordering::SeqCst), i + 2);
        assert_eq!(admin[1].retire(current), Ok(Retirement::Retired));
        denied(command(&mut ws, create).await, StandardErrorCode::Forbidden);
        assert_eq!(admin[1].current_lifetime().unwrap(), None);
    }
    denied(
        command(&mut ws, original).await,
        StandardErrorCode::Indeterminate,
    );
    assert_eq!(sessions.calls.load(Ordering::SeqCst), 130);
    assert_eq!(sessions.inner.session_count(), 0);
    assert_eq!(admin[0].retire(uncertain), Err(CreateScopeError::Busy));
    ws.shutdown().await.unwrap();
}
