use axum::{
    body::{to_bytes, Body},
    http::{Request, StatusCode},
};
use futures_lite::future::block_on;
use raep_domain::EntityId;
use raep_http::{
    auth::{AuthError, StaticAuthorizer},
    router,
};
use raep_ports::{BoxFuture, ExecutionControl, ExecutionId, Principal};
use raep_server::{
    runtime::{Absent, RuntimeCapabilities},
    ProtocolServer, ServerConfig,
};
use raep_types::{Envelope, FrameId, FrameType, StandardFrameType, UserInput};
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use tower::ServiceExt;

#[derive(Clone)]
struct Auth;
impl raep_ports::Authenticator for Auth {
    type Error = AuthError;
    fn authenticate<'a>(
        &'a self,
        credential: &'a str,
    ) -> BoxFuture<'a, Result<raep_ports::Authentication, Self::Error>> {
        Box::pin(async move {
            Ok(raep_ports::Authentication {
                principal: Principal::new(credential, None, json!({})),
                expires_at_millis: None,
            })
        })
    }
    fn refresh<'a>(
        &'a self,
        credential: &'a str,
    ) -> BoxFuture<'a, Result<raep_ports::Authentication, Self::Error>> {
        self.authenticate(credential)
    }
}

struct Runtime {
    calls: Arc<AtomicUsize>,
    fail: bool,
}
impl ExecutionControl for Runtime {
    type Error = raep_ports::RuntimeError;
    fn submit<'a>(
        &'a self,
        _session: &'a EntityId,
        _input: UserInput,
    ) -> BoxFuture<'a, Result<ExecutionId, Self::Error>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.fail {
                Err(raep_ports::RuntimeError::Failed {
                    message: "scripted rejection".into(),
                    retryable: false,
                })
            } else {
                ExecutionId::new("exec-1")
            }
        })
    }
    fn submit_idempotent<'a>(
        &'a self,
        session: &'a EntityId,
        input: UserInput,
        _key: &'a raep_core::OperationKey,
        _fingerprint: &'a raep_core::Fingerprint,
    ) -> BoxFuture<'a, Result<ExecutionId, Self::Error>> {
        self.submit(session, input)
    }
    fn steer<'a>(
        &'a self,
        _execution: &'a ExecutionId,
        _input: UserInput,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async { Ok(()) })
    }
    fn cancel<'a>(
        &'a self,
        _execution: &'a ExecutionId,
        _request: raep_types::CancelTurn,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async { Ok(()) })
    }
}

fn app(
    fail: bool,
) -> (
    axum::Router,
    Arc<raep_http::state::SharedState<StaticAuthorizer, Auth>>,
    Arc<AtomicUsize>,
) {
    let calls = Arc::new(AtomicUsize::new(0));
    let subject = Principal::new("alice", None, json!({})).subject_key();
    let mut policy = StaticAuthorizer::new();
    policy.grant(subject.clone(), "session.attach", "session-1");
    policy.grant(subject.clone(), "execution.submit", "session-1");
    policy.grant(subject, "execution.submit", "unknown-session");
    let runtime = RuntimeCapabilities::<Absent, Runtime, Absent, Absent, Absent, Absent>::shared(
        None,
        Some(Runtime {
            calls: calls.clone(),
            fail,
        }),
        None,
        None,
        None,
        None,
        None,
    );
    let server = ProtocolServer::with_runtime(ServerConfig::default(), runtime).unwrap();
    server.session("session-1").unwrap();
    let state = router::shared_state(server, policy, Auth, 8).unwrap();
    (router::router(state.clone()), state, calls)
}

fn envelope(kind: StandardFrameType, id: &str) -> String {
    let payload = if kind == StandardFrameType::SessionAttach {
        json!({"agent_id":"demo","mode":"controller"})
    } else {
        json!({"prompt":"hello"})
    };
    let mut frame = Envelope::new(FrameType::Standard(kind), payload, 1);
    frame.id = FrameId::new(id).unwrap();
    frame.session_id = "session-1".into();
    frame.turn_id = Some(raep_types::TurnId::new("turn-1").unwrap());
    serde_json::to_string(&frame).unwrap()
}

fn post(app: axum::Router, id: &str, kind: StandardFrameType) -> (StatusCode, Value) {
    post_session(app, id, kind, "session-1")
}

fn post_session(
    app: axum::Router,
    id: &str,
    kind: StandardFrameType,
    session_id: &str,
) -> (StatusCode, Value) {
    let is_attach = kind == StandardFrameType::SessionAttach;
    let mut frame: Envelope<Value> = serde_json::from_str(&envelope(kind, id)).unwrap();
    frame.session_id = session_id.to_owned();
    let body = serde_json::to_vec(&frame).unwrap();
    let mut request = Request::post(format!("/raep/v1/sessions/{session_id}/commands"))
        .header("authorization", "Bearer alice")
        .header("content-type", "application/json");
    if !is_attach {
        request = request
            .header("x-raep-attachment-id", "attach-1")
            .header("x-raep-attachment-generation", "1");
    }
    let response = block_on(app.oneshot(request.body(Body::from(body)).unwrap())).unwrap();
    let status = response.status();
    let body = block_on(to_bytes(response.into_body(), 1_000_000)).unwrap();
    (status, serde_json::from_slice(&body).unwrap())
}

#[test]
fn unknown_client_session_does_not_allocate_protocol_directory_state() {
    let (app, state, _) = app(false);
    let session_count_before = state.server().session_count();
    let (status, _) = post_session(
        app,
        "unknown-1",
        StandardFrameType::UserInput,
        "unknown-session",
    );
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(state.server().session_count(), session_count_before);
}

#[test]
fn http_carrier_executes_the_installed_runtime_through_canonical_dispatch() {
    let (app, state, calls) = app(false);
    let (status, _) = post(app.clone(), "attach-1", StandardFrameType::SessionAttach);
    assert_eq!(status, StatusCode::ACCEPTED);
    let (status, receipt) = post(app, "submit-1", StandardFrameType::UserInput);
    assert_eq!(status, StatusCode::OK);
    assert_eq!(receipt["outcome"]["result"]["kind"], "user_input_accepted");
    assert_eq!(receipt["outcome"]["result"]["execution_id"], "exec-1");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let session = state.server().session("session-1").unwrap();
    let events = session.lock().delivery().replay_after(0).unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(
        events[0].kind,
        FrameType::Standard(StandardFrameType::UserInputAccepted)
    );
    assert_eq!(events[1].payload["code"], "OBSERVATION_UNAVAILABLE");
    assert_eq!(events[1].payload["details"]["reconciliation"], "pending");
}

#[test]
fn runtime_rejection_emits_no_success_acceptance_event() {
    let (app, state, calls) = app(true);
    assert_eq!(
        post(app.clone(), "attach-1", StandardFrameType::SessionAttach).0,
        StatusCode::ACCEPTED
    );
    let (status, body) = post(app, "submit-1", StandardFrameType::UserInput);
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(body["accepted"], false);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let session = state.server().session("session-1").unwrap();
    assert_eq!(session.lock().delivery().high_water(), 0);
}
