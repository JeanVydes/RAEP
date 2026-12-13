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
use std::time::{Duration, SystemTime, UNIX_EPOCH};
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

#[derive(Clone)]
struct RefreshAuth;

impl raep_ports::Authenticator for RefreshAuth {
    type Error = AuthError;

    fn authenticate<'a>(
        &'a self,
        _credential: &'a str,
    ) -> BoxFuture<'a, Result<raep_ports::Authentication, Self::Error>> {
        Box::pin(async { Err(AuthError::Invalid) })
    }

    fn refresh<'a>(
        &'a self,
        credential: &'a str,
    ) -> BoxFuture<'a, Result<raep_ports::Authentication, Self::Error>> {
        Box::pin(async move {
            if credential != "replacement-token" {
                return Err(AuthError::Invalid);
            }
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("system time follows the epoch")
                .as_millis() as i64;
            Ok(raep_ports::Authentication {
                principal: Principal::new("alice", None, json!({})),
                expires_at_millis: Some(now + 120_000),
            })
        })
    }
}

#[tokio::test]
async fn sse_command_endpoint_refreshes_credentials_without_echoing_the_token() {
    let server = ProtocolServer::without_runtime(ServerConfig::default()).unwrap();
    let app = router::router(
        router::shared_state(server, StaticAuthorizer::default(), RefreshAuth, 8).unwrap(),
    );
    let mut request_frame = Envelope::new(
        FrameType::Standard(StandardFrameType::AuthRefresh),
        json!({"token":"replacement-token"}),
        1,
    );
    request_frame.id = FrameId::new("refresh-1").unwrap();
    let response = app
        .oneshot(
            Request::post("/raep/v1/sessions/session-1/commands")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&request_frame).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), 100_000).await.unwrap();
    let answer: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(answer["type"], "AUTH_REFRESHED");
    assert_eq!(answer["ref"], "refresh-1");
    assert!(answer["payload"]["expires_at"].as_i64().is_some());
    assert!(!String::from_utf8_lossy(&body).contains("replacement-token"));
}

#[derive(Clone)]
struct WebSocketRefreshAuth;

impl raep_ports::Authenticator for WebSocketRefreshAuth {
    type Error = AuthError;

    fn authenticate<'a>(
        &'a self,
        credential: &'a str,
    ) -> BoxFuture<'a, Result<raep_ports::Authentication, Self::Error>> {
        Box::pin(async move {
            if credential != "old-token" {
                return Err(AuthError::Invalid);
            }
            Ok(raep_ports::Authentication {
                principal: Principal::new("alice", None, json!({})),
                expires_at_millis: Some(auth_test_now() + 30_000),
            })
        })
    }

    fn refresh<'a>(
        &'a self,
        credential: &'a str,
    ) -> BoxFuture<'a, Result<raep_ports::Authentication, Self::Error>> {
        Box::pin(async move {
            if credential != "replacement-token" {
                return Err(AuthError::Invalid);
            }
            Ok(raep_ports::Authentication {
                principal: Principal::new("alice", None, json!({})),
                expires_at_millis: Some(auth_test_now() + 120_000),
            })
        })
    }
}

fn auth_test_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system time follows the epoch")
        .as_millis() as i64
}

#[tokio::test]
async fn websocket_announces_expiry_and_refreshes_with_a_correlated_response() {
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpListener;
    use tokio_tungstenite::{
        connect_async,
        tungstenite::{client::IntoClientRequest, http::HeaderValue, Message},
    };

    let server = ProtocolServer::without_runtime(ServerConfig::default()).unwrap();
    let app = router::router(
        router::shared_state(server, StaticAuthorizer::default(), WebSocketRefreshAuth, 8).unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server_task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let mut request = format!("ws://{address}/raep/v1/ws")
        .into_client_request()
        .unwrap();
    request.headers_mut().insert(
        "authorization",
        HeaderValue::from_static("Bearer old-token"),
    );
    request.headers_mut().insert(
        "sec-websocket-protocol",
        HeaderValue::from_static("raep.v1"),
    );
    let (mut socket, _) = connect_async(request).await.unwrap();
    let hello: Value = match socket.next().await.unwrap().unwrap() {
        Message::Text(text) => serde_json::from_str(&text).unwrap(),
        other => panic!("expected HELLO text frame, got {other:?}"),
    };
    assert_eq!(hello["type"], "HELLO");
    let expiring: Value = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match socket.next().await.unwrap().unwrap() {
                Message::Text(text) => {
                    let frame: Value = serde_json::from_str(&text).unwrap();
                    if frame["type"] == "AUTH_EXPIRING" {
                        break frame;
                    }
                }
                other => panic!("expected AUTH_EXPIRING text frame, got {other:?}"),
            }
        }
    })
    .await
    .unwrap();
    assert!(expiring["payload"]["refresh_before"].as_i64().is_some());

    let mut refresh = Envelope::new(
        FrameType::Standard(StandardFrameType::AuthRefresh),
        json!({"token":"replacement-token"}),
        auth_test_now(),
    );
    refresh.id = FrameId::new("ws-refresh-1").unwrap();
    socket
        .send(Message::Text(
            serde_json::to_string(&refresh).unwrap().into(),
        ))
        .await
        .unwrap();
    let answer: Value = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match socket.next().await.unwrap().unwrap() {
                Message::Text(text) => {
                    let frame: Value = serde_json::from_str(&text).unwrap();
                    if frame["type"] == "AUTH_REFRESHED" {
                        break frame;
                    }
                }
                other => panic!("expected AUTH_REFRESHED text frame, got {other:?}"),
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(answer["ref"], "ws-refresh-1");
    assert!(
        answer["payload"]["expires_at"].as_i64().unwrap()
            > expiring["payload"]["expires_at"].as_i64().unwrap()
    );
    assert!(!answer.to_string().contains("replacement-token"));
    let _ = socket.close(None).await;
    server_task.abort();
}

struct Runtime {
    calls: Arc<AtomicUsize>,
    steer_calls: Arc<AtomicUsize>,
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
        _key: &'a raep_core::OperationKey,
        _fingerprint: &'a raep_core::Fingerprint,
    ) -> BoxFuture<'a, Result<raep_types::SteeringState, Self::Error>> {
        Box::pin(async move {
            self.steer_calls.fetch_add(1, Ordering::SeqCst);
            Ok(raep_types::SteeringState::Accepted)
        })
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
    let steer_calls = Arc::new(AtomicUsize::new(0));
    let subject = Principal::new("alice", None, json!({})).subject_key();
    let mut policy = StaticAuthorizer::new();
    policy.grant(subject.clone(), "session:attach", "session-1");
    policy.grant(subject.clone(), "session:control", "session-1");
    policy.grant(subject, "session:control", "unknown-session");
    let runtime = RuntimeCapabilities::<Absent, Runtime, Absent, Absent, Absent, Absent>::shared(
        None,
        Some(Runtime {
            calls: calls.clone(),
            steer_calls,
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

#[test]
fn steering_uses_the_active_execution_and_is_idempotent() {
    let calls = Arc::new(AtomicUsize::new(0));
    let steer_calls = Arc::new(AtomicUsize::new(0));
    let subject = Principal::new("alice", None, json!({})).subject_key();
    let mut policy = StaticAuthorizer::new();
    policy.grant(subject.clone(), "session:attach", "session-1");
    policy.grant(subject, "session:control", "session-1");
    let runtime = RuntimeCapabilities::<Absent, Runtime, Absent, Absent, Absent, Absent>::shared(
        None,
        Some(Runtime {
            calls,
            steer_calls: steer_calls.clone(),
            fail: false,
        }),
        None,
        None,
        None,
        None,
        None,
    )
    .with_steering_support()
    .unwrap();
    let server = ProtocolServer::with_runtime(ServerConfig::default(), runtime).unwrap();
    assert!(server.capabilities().iter().any(|name| name == "steering"));
    server.session("session-1").unwrap();
    let app = router::router(router::shared_state(server, policy, Auth, 8).unwrap());
    assert_eq!(
        post(app.clone(), "attach-1", StandardFrameType::SessionAttach).0,
        StatusCode::ACCEPTED
    );
    assert_eq!(
        post(app.clone(), "submit-1", StandardFrameType::UserInput).0,
        StatusCode::OK
    );

    let mut steering = Envelope::new(
        FrameType::Standard(StandardFrameType::UserInput),
        json!({"prompt":"continue with this correction","queue_policy":"steer"}),
        1,
    );
    steering.id = FrameId::new("steer-1").unwrap();
    steering.session_id = "session-1".to_owned();
    steering.turn_id = Some(raep_types::TurnId::new("turn-2").unwrap());
    let body = serde_json::to_vec(&steering).unwrap();
    let request = || {
        Request::post("/raep/v1/sessions/session-1/commands")
            .header("authorization", "Bearer alice")
            .header("content-type", "application/json")
            .header("x-raep-attachment-id", "attach-1")
            .header("x-raep-attachment-generation", "1")
            .body(Body::from(body.clone()))
            .unwrap()
    };
    let first = block_on(app.clone().oneshot(request())).unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    let first_body = block_on(to_bytes(first.into_body(), 100_000)).unwrap();
    let first_json: Value = serde_json::from_slice(&first_body).unwrap();
    assert_eq!(first_json["outcome"]["result"]["kind"], "steering_result");
    assert_eq!(first_json["outcome"]["result"]["turn_id"], "turn-1");

    let replay = block_on(app.oneshot(request())).unwrap();
    assert_eq!(replay.status(), StatusCode::OK);
    let replay_body = block_on(to_bytes(replay.into_body(), 100_000)).unwrap();
    let replay_json: Value = serde_json::from_slice(&replay_body).unwrap();
    assert_eq!(replay_json["outcome"]["replayed"], true);
    assert_eq!(steer_calls.load(Ordering::SeqCst), 1);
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

struct EchoOperation {
    calls: Arc<AtomicUsize>,
}

impl raep_ports::RuntimeOperationAccess for EchoOperation {
    fn invoke<'a>(
        &'a self,
        _descriptor: &'a raep_types::OperationDescriptor,
        _resource: &'a EntityId,
        input: Value,
        key: &'a raep_core::OperationKey,
        fingerprint: &'a raep_core::Fingerprint,
    ) -> BoxFuture<'a, Result<Value, raep_ports::RuntimeError>> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(json!({
                "value": input.get("value").cloned().unwrap_or(Value::Null),
                "operation_id": key.operation(),
                "fingerprint": fingerprint.as_str(),
            }))
        })
    }
}

struct FixedPresentation;

impl raep_ports::PresentationAccess for FixedPresentation {
    type Error = raep_ports::RuntimeError;

    fn view<'a>(
        &'a self,
        resource: &'a str,
        known_revision: Option<u64>,
    ) -> BoxFuture<'a, Result<raep_types::ViewOutcome, Self::Error>> {
        Box::pin(async move {
            if let Some(revision) = known_revision {
                return Ok(raep_types::ViewOutcome::NotModified { revision });
            }
            let view = raep_types::View {
                id: "overview".to_owned(),
                resource: resource.to_owned(),
                revision: 2,
                title: Some("Overview".to_owned()),
                accessible_label: Some("Session overview".to_owned()),
                root: raep_types::Component::Text {
                    text: "ready".to_owned(),
                },
                metadata: Default::default(),
                fallback: None,
            };
            let view =
                raep_types::ValidatedView::new(view, &raep_types::PresentationLimits::default())
                    .map_err(|error| raep_ports::RuntimeError::Failed {
                        message: error.to_string(),
                        retryable: false,
                    })?;
            Ok(raep_types::ViewOutcome::Current {
                view: Box::new(view),
            })
        })
    }
}

struct FixedHistory;

impl raep_ports::HistoryAccess for FixedHistory {
    type Error = raep_ports::RuntimeError;

    fn page<'a>(
        &'a self,
        _session: &'a EntityId,
        _request: &'a raep_types::HistoryPageRequest,
    ) -> BoxFuture<'a, Result<raep_types::HistoryPageOutcome, Self::Error>> {
        Box::pin(async {
            Ok(raep_types::HistoryPageOutcome::Page {
                items: vec![raep_types::PageItem {
                    id: "item-1".to_owned(),
                    kind: "message".to_owned(),
                    content: json!({"text": "persisted answer"}),
                    created_at: 12,
                    truncated: false,
                }],
                next: None,
                revision: Some(7),
            })
        })
    }
}

#[test]
fn paginated_history_uses_the_installed_runtime_port() {
    let subject = Principal::new("alice", None, json!({})).subject_key();
    let mut policy = StaticAuthorizer::new();
    policy.grant(subject, "session:attach", "session-1");
    let runtime =
        RuntimeCapabilities::<Absent, Absent, Absent, FixedHistory, Absent, Absent>::shared(
            None,
            None,
            None,
            Some(FixedHistory),
            None,
            None,
            None,
        );
    let server = ProtocolServer::with_runtime(ServerConfig::default(), runtime).unwrap();
    assert!(server
        .capabilities()
        .iter()
        .any(|name| name == "history.item_pagination"));
    server.session("session-1").unwrap();
    let app = router::router(router::shared_state(server, policy, Auth, 8).unwrap());
    let response = block_on(
        app.oneshot(
            Request::get("/raep/v1/sessions/session-1/history?limit=10")
                .header("authorization", "Bearer alice")
                .body(Body::empty())
                .unwrap(),
        ),
    )
    .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = block_on(to_bytes(response.into_body(), 100_000)).unwrap();
    let page: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(page["state"], "page");
    assert_eq!(page["revision"], 7);
    assert_eq!(page["items"][0]["content"]["text"], "persisted answer");
}

#[test]
fn semantic_presentation_is_read_through_the_installed_runtime_port() {
    let subject = Principal::new("alice", None, json!({})).subject_key();
    let mut policy = StaticAuthorizer::new();
    policy.grant(subject, "session:attach", "session-1");
    let runtime = RuntimeCapabilities::<
        Absent,
        Absent,
        Absent,
        Absent,
        Absent,
        Absent,
        FixedPresentation,
    >::shared(None, None, None, None, None, None, Some(FixedPresentation));
    let server = ProtocolServer::with_runtime(ServerConfig::default(), runtime).unwrap();
    assert!(server
        .capabilities()
        .iter()
        .any(|name| name == "presentation"));
    server.session("session-1").unwrap();
    let app = router::router(router::shared_state(server, policy, Auth, 8).unwrap());

    let current = block_on(
        app.clone().oneshot(
            Request::get("/raep/v1/sessions/session-1/presentation")
                .header("authorization", "Bearer alice")
                .body(Body::empty())
                .unwrap(),
        ),
    )
    .unwrap();
    assert_eq!(current.status(), StatusCode::OK);
    let current_body = block_on(to_bytes(current.into_body(), 100_000)).unwrap();
    let current_json: Value = serde_json::from_slice(&current_body).unwrap();
    assert_eq!(current_json["revision"], 2);
    assert_eq!(current_json["root"]["text"], "ready");

    let not_modified = block_on(
        app.oneshot(
            Request::get("/raep/v1/sessions/session-1/presentation?revision=2")
                .header("authorization", "Bearer alice")
                .body(Body::empty())
                .unwrap(),
        ),
    )
    .unwrap();
    assert_eq!(not_modified.status(), StatusCode::NOT_MODIFIED);
    assert_eq!(not_modified.headers()["etag"], "\"2\"");
}

#[test]
fn discoverable_operation_has_a_real_handler_and_replays_its_result() {
    let calls = Arc::new(AtomicUsize::new(0));
    let subject = Principal::new("alice", None, json!({})).subject_key();
    let mut policy = StaticAuthorizer::new();
    policy.grant(subject, "session:attach", "session-1");
    policy.grant(
        Principal::new("alice", None, json!({})).subject_key(),
        "session:control",
        "session-1",
    );
    let runtime = RuntimeCapabilities::<Absent, Absent, Absent, Absent, Absent, Absent>::default();
    let mut server = ProtocolServer::with_runtime(ServerConfig::default(), runtime)
        .unwrap()
        .with_operation_access(Arc::new(EchoOperation {
            calls: calls.clone(),
        }));
    let descriptor = raep_types::OperationDescriptor {
        id: "acme.echo".to_owned(),
        namespace: Some("acme".to_owned()),
        version: "1".to_owned(),
        title: "Echo".to_owned(),
        description: None,
        input_schema: json!({"type":"object","required":["value"]}),
        output_schema: Some(json!({"type":"object","required":["value"]})),
        resources: vec!["session".to_owned()],
        requires: Vec::new(),
        side_effect: raep_types::SideEffect::ReadOnly,
        mode: raep_types::InvocationMode::Immediate,
        cancellable: false,
        progress: false,
        idempotency: raep_types::Idempotency::RequestId,
    };
    let mut unsupported_mode = descriptor.clone();
    unsupported_mode.mode = raep_types::InvocationMode::Asynchronous;
    assert!(matches!(
        server.register_operation(unsupported_mode),
        Err(raep_server::ServerError::CapabilityRequired(_))
    ));
    assert!(!server
        .capabilities()
        .iter()
        .any(|name| name == "operations"));
    server.register_operation(descriptor).unwrap();
    assert!(server
        .capabilities()
        .iter()
        .any(|name| name == "operations"));
    server.session("session-1").unwrap();
    let state = router::shared_state(server, policy, Auth, 8).unwrap();
    let app = router::router(state);

    let listing = block_on(
        app.clone().oneshot(
            Request::get("/raep/v1/operations")
                .body(Body::empty())
                .unwrap(),
        ),
    )
    .unwrap();
    assert_eq!(listing.status(), StatusCode::OK);
    let body = block_on(to_bytes(listing.into_body(), 100_000)).unwrap();
    let descriptors: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(descriptors[0]["id"], "acme.echo");

    let attach = envelope(StandardFrameType::SessionAttach, "attach-1");
    let attach: Envelope<Value> = serde_json::from_str(&attach).unwrap();
    let attach_body = serde_json::to_vec(&attach).unwrap();
    let attached = block_on(
        app.clone().oneshot(
            Request::post("/raep/v1/sessions/session-1/commands")
                .header("authorization", "Bearer alice")
                .header("content-type", "application/json")
                .body(Body::from(attach_body))
                .unwrap(),
        ),
    )
    .unwrap();
    assert_eq!(attached.status(), StatusCode::ACCEPTED);

    let mut invocation = Envelope::new(
        FrameType::Extension("acme.echo".to_owned()),
        json!({"value":"hello"}),
        1,
    );
    invocation.id = FrameId::new("op-1").unwrap();
    invocation.session_id = "session-1".to_owned();
    let body = serde_json::to_vec(&invocation).unwrap();
    let invoke = || {
        Request::post("/raep/v1/sessions/session-1/commands")
            .header("authorization", "Bearer alice")
            .header("content-type", "application/json")
            .header("x-raep-attachment-id", "attach-1")
            .header("x-raep-attachment-generation", "1")
            .body(Body::from(body.clone()))
            .unwrap()
    };
    let first = block_on(app.clone().oneshot(invoke())).unwrap();
    assert_eq!(first.status(), StatusCode::OK);
    let first_body = block_on(to_bytes(first.into_body(), 100_000)).unwrap();
    let first_json: Value = serde_json::from_slice(&first_body).unwrap();
    assert_eq!(
        first_json["outcome"]["result"]["kind"],
        "extension_operation"
    );
    assert_eq!(first_json["outcome"]["result"]["result"]["value"], "hello");

    let replay = block_on(app.oneshot(invoke())).unwrap();
    assert_eq!(replay.status(), StatusCode::OK);
    let replay_body = block_on(to_bytes(replay.into_body(), 100_000)).unwrap();
    let replay_json: Value = serde_json::from_slice(&replay_body).unwrap();
    assert_eq!(replay_json["outcome"]["replayed"], true);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn operation_discovery_is_explicitly_unsupported_without_registered_handlers() {
    let (app, _, _) = app(false);
    let response = block_on(
        app.oneshot(
            Request::get("/raep/v1/operations")
                .body(Body::empty())
                .unwrap(),
        ),
    )
    .unwrap();
    assert_eq!(response.status(), StatusCode::PRECONDITION_FAILED);
    let body = block_on(to_bytes(response.into_body(), 100_000)).unwrap();
    let payload: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(payload["error"]["code"], "CAPABILITY_REQUIRED");
}
