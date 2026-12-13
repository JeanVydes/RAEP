//! Black-box conformance over the real carriers.
//!
//! The reference server is launched on an ephemeral port and driven exactly as
//! a client would: an actual WebSocket connection and actual HTTP requests
//! with an actual SSE stream. Nothing below reaches into server or carrier
//! internals to build an expectation; every assertion is about an observable
//! wire outcome.

use futures_util::StreamExt;
use std::net::SocketAddr;
use std::{sync::Arc, time::Duration};
use tokio::net::TcpListener;
use tokio::sync::Notify;

mod support;

const CREDENTIAL: &str = "alice";

#[derive(Clone)]
struct TestAuthenticator;

impl raep_ports::Authenticator for TestAuthenticator {
    type Error = raep_http::auth::AuthError;

    fn authenticate<'a>(
        &'a self,
        credential: &'a str,
    ) -> raep_ports::BoxFuture<'a, Result<raep_ports::Authentication, Self::Error>> {
        Box::pin(async move {
            match credential {
                CREDENTIAL => Ok(raep_ports::Authentication {
                    principal: raep_ports::Principal::new("alice", None, serde_json::json!({})),
                    expires_at_millis: None,
                }),
                "expired" => Ok(raep_ports::Authentication {
                    principal: raep_ports::Principal::new("alice", None, serde_json::json!({})),
                    expires_at_millis: Some(0),
                }),
                _ => Err(raep_http::auth::AuthError::Invalid),
            }
        })
    }

    fn refresh<'a>(
        &'a self,
        credential: &'a str,
    ) -> raep_ports::BoxFuture<'a, Result<raep_ports::Authentication, Self::Error>> {
        self.authenticate(credential)
    }
}

#[derive(Clone)]
struct TestAuthorizer;

impl raep_ports::Authorizer for TestAuthorizer {
    type Error = std::convert::Infallible;

    fn authorize<'a>(
        &'a self,
        principal: &'a str,
        _scope: &'a raep_domain::Scope,
    ) -> raep_ports::BoxFuture<'a, Result<raep_ports::Authorization, Self::Error>> {
        // Only alice is granted anything; every other principal is denied.
        Box::pin(async move {
            Ok(if principal == "alice" {
                raep_ports::Authorization::Allowed
            } else {
                raep_ports::Authorization::Denied {
                    reason: "not granted".to_owned(),
                }
            })
        })
    }
}

#[derive(Clone)]
struct RevocableAuthorizer {
    revoked: Arc<std::sync::atomic::AtomicBool>,
}

impl raep_ports::Authorizer for RevocableAuthorizer {
    type Error = std::convert::Infallible;

    fn authorize<'a>(
        &'a self,
        principal: &'a str,
        _scope: &'a raep_domain::Scope,
    ) -> raep_ports::BoxFuture<'a, Result<raep_ports::Authorization, Self::Error>> {
        Box::pin(async move {
            Ok(
                if principal == "alice" && !self.revoked.load(std::sync::atomic::Ordering::SeqCst) {
                    raep_ports::Authorization::Allowed
                } else {
                    raep_ports::Authorization::Denied {
                        reason: "authority revoked".to_owned(),
                    }
                },
            )
        })
    }
}

#[derive(Clone)]
struct FirstSubmitGateAuthorizer {
    first_submit_waiting: Arc<tokio::sync::Semaphore>,
    release_first_submit: Arc<tokio::sync::Semaphore>,
    later_submit_authorized: Arc<tokio::sync::Semaphore>,
    first_control_seen: Arc<std::sync::atomic::AtomicBool>,
    first_submit_claimed: Arc<std::sync::atomic::AtomicBool>,
}

impl raep_ports::Authorizer for FirstSubmitGateAuthorizer {
    type Error = std::convert::Infallible;

    fn authorize<'a>(
        &'a self,
        principal: &'a str,
        scope: &'a raep_domain::Scope,
    ) -> raep_ports::BoxFuture<'a, Result<raep_ports::Authorization, Self::Error>> {
        Box::pin(async move {
            if scope.as_str() == "session:control" && scope.resource() == Some("session-1") {
                if !self
                    .first_control_seen
                    .swap(true, std::sync::atomic::Ordering::SeqCst)
                {
                    return Ok(raep_ports::Authorization::Allowed);
                }
                if !self
                    .first_submit_claimed
                    .swap(true, std::sync::atomic::Ordering::SeqCst)
                {
                    self.first_submit_waiting.add_permits(1);
                    if let Ok(permit) = self.release_first_submit.acquire().await {
                        permit.forget();
                    }
                } else {
                    self.later_submit_authorized.add_permits(1);
                }
            }
            Ok(if principal == "alice" {
                raep_ports::Authorization::Allowed
            } else {
                raep_ports::Authorization::Denied {
                    reason: "not granted".to_owned(),
                }
            })
        })
    }
}

#[derive(Clone)]
struct ExpiringAuthenticator;

impl raep_ports::Authenticator for ExpiringAuthenticator {
    type Error = raep_http::auth::AuthError;

    fn authenticate<'a>(
        &'a self,
        credential: &'a str,
    ) -> raep_ports::BoxFuture<'a, Result<raep_ports::Authentication, Self::Error>> {
        Box::pin(async move {
            if credential != "short" {
                return Err(raep_http::auth::AuthError::Invalid);
            }
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_millis() as i64;
            Ok(raep_ports::Authentication {
                principal: raep_ports::Principal::new("alice", None, serde_json::json!({})),
                expires_at_millis: Some(now + 500),
            })
        })
    }

    fn refresh<'a>(
        &'a self,
        credential: &'a str,
    ) -> raep_ports::BoxFuture<'a, Result<raep_ports::Authentication, Self::Error>> {
        self.authenticate(credential)
    }
}

fn sse_test_router<A, U>(authorizer: A, authenticator: U, event_count: usize) -> axum::Router
where
    A: raep_ports::Authorizer + Clone + Send + Sync + 'static,
    U: raep_ports::Authenticator + Clone + Send + Sync + 'static,
{
    let server = raep_server::ProtocolServer::without_runtime(raep_server::ServerConfig::default())
        .expect("valid protocol server");
    let session = server.session("session-1").expect("protocol session");
    let mut session = session.lock();
    let pressure_payload = "x".repeat(8 * 1024);
    for index in 0..event_count {
        session
            .delivery_mut()
            .emit(
                "session-1",
                raep_types::StandardFrameType::UserInputAccepted,
                serde_json::json!({
                    "turn_id": format!("sse-{index}"),
                    "execution_id": format!("sse-execution-{index}"),
                    "origin": {"kind": "user"},
                    "content": [{"type": "text", "text": pressure_payload.clone()}],
                    "position": 0
                }),
                index as i64,
            )
            .expect("seed event");
    }
    drop(session);
    let state = raep_http::router::shared_state(server, authorizer, authenticator, 32)
        .expect("valid state");
    raep_http::router::router(state)
}

async fn serve_router(app: axum::Router) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("address");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    address
}

/// Starts the reference server and returns its address.
async fn serve() -> SocketAddr {
    serve_seeded(0).await
}

async fn serve_seeded(event_count: usize) -> SocketAddr {
    serve_seeded_with_authorizer(event_count, TestAuthorizer).await
}

async fn serve_seeded_with_authorizer<A>(event_count: usize, authorizer: A) -> SocketAddr
where
    A: raep_ports::Authorizer + Clone + Send + Sync + 'static,
{
    let reference = raep_conformance::reference_runtime::ReferenceRuntime::new();
    let created = raep_ports::SessionAccess::create(&reference, "demo", "seed", "seed-fingerprint")
        .await
        .expect("create initial reference session");
    assert_eq!(created.as_str(), "session-1");
    let runtime = raep_server::runtime::RuntimeCapabilities::<
        raep_conformance::reference_runtime::ReferenceRuntime,
        raep_conformance::reference_runtime::ReferenceRuntime,
        raep_conformance::reference_runtime::ReferenceRuntime,
        raep_server::runtime::Absent,
        raep_server::runtime::Absent,
        raep_server::runtime::Absent,
    >::shared(
        Some(reference.clone()),
        Some(reference.clone()),
        Some(reference),
        None,
        None,
        None,
        None,
    );
    let server =
        raep_server::ProtocolServer::with_runtime(raep_server::ServerConfig::default(), runtime)
            .expect("valid config");
    if event_count > 0 {
        let pressure_payload = "x".repeat(8 * 1024);
        let session = server.session("session-1").expect("protocol session");
        let mut session = session.lock();
        for index in 0..event_count {
            session
                .delivery_mut()
                .emit(
                    "session-1",
                    raep_types::StandardFrameType::UserInputAccepted,
                    serde_json::json!({
                        "turn_id": format!("seed-{index}"),
                        "execution_id": format!("execution-{index}"),
                        "origin": {"kind": "user"},
                        "content": [{"type": "text", "text": pressure_payload.clone()}],
                        "position": 0
                    }),
                    index as i64,
                )
                .expect("seeded event is contiguous");
        }
    }
    let state =
        raep_http::shared_state(server, authorizer, TestAuthenticator, 1024).expect("valid state");
    let app = raep_http::router(state);
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("address");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    address
}

#[derive(Clone)]
struct SlowOperation {
    entered: Arc<Notify>,
    cancelled: Arc<std::sync::atomic::AtomicBool>,
}

impl raep_ports::RuntimeOperationAccess for SlowOperation {
    fn invoke<'a>(
        &'a self,
        _descriptor: &'a raep_types::OperationDescriptor,
        _resource: &'a raep_domain::EntityId,
        _input: serde_json::Value,
        _key: &'a raep_core::OperationKey,
        _fingerprint: &'a raep_core::Fingerprint,
    ) -> raep_ports::BoxFuture<'a, Result<serde_json::Value, raep_ports::RuntimeError>> {
        Box::pin(async move {
            struct CallDrop(Arc<std::sync::atomic::AtomicBool>);
            impl Drop for CallDrop {
                fn drop(&mut self) {
                    self.0.store(true, std::sync::atomic::Ordering::SeqCst);
                }
            }
            let _drop = CallDrop(self.cancelled.clone());
            self.entered.notify_one();
            std::future::pending::<()>().await;
            Ok(serde_json::json!({"done": true}))
        })
    }
}

#[derive(Clone)]
struct PendingObservations;

impl raep_ports::ExecutionObservationPort for PendingObservations {
    type Error = raep_ports::RuntimeError;

    fn next<'a>(
        &'a self,
        _execution: &'a raep_ports::ExecutionId,
        _after_cursor: u64,
    ) -> raep_ports::ExecutionObservationFuture<'a, Self::Error> {
        Box::pin(std::future::pending())
    }
}

async fn serve_with_slow_registered_operation(
) -> (SocketAddr, Arc<Notify>, Arc<std::sync::atomic::AtomicBool>) {
    let reference = raep_conformance::reference_runtime::ReferenceRuntime::new();
    raep_ports::SessionAccess::create(&reference, "demo", "seed", "seed-fingerprint")
        .await
        .expect("create initial reference session");
    let entered = Arc::new(Notify::new());
    let cancelled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let runtime = raep_server::runtime::RuntimeCapabilities::<
        raep_conformance::reference_runtime::ReferenceRuntime,
        raep_conformance::reference_runtime::ReferenceRuntime,
        PendingObservations,
        raep_server::runtime::Absent,
        raep_server::runtime::Absent,
        raep_server::runtime::Absent,
    >::shared(
        Some(reference.clone()),
        Some(reference.clone()),
        Some(PendingObservations),
        None,
        None,
        None,
        None,
    );
    let mut server =
        raep_server::ProtocolServer::with_runtime(raep_server::ServerConfig::default(), runtime)
            .expect("valid config")
            .with_operation_access(Arc::new(SlowOperation {
                entered: entered.clone(),
                cancelled: cancelled.clone(),
            }));
    server
        .register_operation(raep_types::OperationDescriptor {
            id: "acme.slow".to_owned(),
            namespace: Some("acme".to_owned()),
            version: "1".to_owned(),
            title: "Slow test operation".to_owned(),
            description: None,
            input_schema: serde_json::json!({"type":"object"}),
            output_schema: None,
            resources: vec!["session".to_owned()],
            requires: Vec::new(),
            side_effect: raep_types::SideEffect::ReadOnly,
            mode: raep_types::InvocationMode::Immediate,
            cancellable: false,
            progress: false,
            idempotency: raep_types::Idempotency::RequestId,
        })
        .expect("register a real slow runtime operation");
    let state = raep_http::shared_state(server, TestAuthorizer, TestAuthenticator, 32)
        .expect("valid state");
    let app = raep_http::router(state);
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("address");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (address, entered, cancelled)
}

#[derive(Clone)]
struct RestartObservations {
    calls: Arc<std::sync::atomic::AtomicUsize>,
}

impl raep_ports::ExecutionObservationPort for RestartObservations {
    type Error = raep_ports::RuntimeError;

    fn next<'a>(
        &'a self,
        _execution: &'a raep_ports::ExecutionId,
        _after_cursor: u64,
    ) -> raep_ports::ExecutionObservationFuture<'a, Self::Error> {
        let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async move {
            if call == 0 {
                return std::future::pending().await;
            }
            Ok(Some((
                1,
                raep_ports::ExecutionObservation::Settled(
                    raep_types::ExecutionOutcome::Completed {
                        stop_reason: Some("recovered after restart".to_owned()),
                    },
                ),
            )))
        })
    }
}

async fn durable_server(
    path: &std::path::Path,
    reference: raep_conformance::reference_runtime::ReferenceRuntime,
    observations: RestartObservations,
) -> (
    SocketAddr,
    tokio::task::JoinHandle<()>,
    Arc<support::DurableFixture>,
) {
    let store = Arc::new(support::DurableFixture::open(path).expect("open durable test fixture"));
    let runtime = raep_server::runtime::RuntimeCapabilities::<
        raep_conformance::reference_runtime::ReferenceRuntime,
        raep_conformance::reference_runtime::ReferenceRuntime,
        RestartObservations,
        raep_server::runtime::Absent,
        raep_server::runtime::Absent,
        raep_server::runtime::Absent,
    >::shared(
        Some(reference.clone()),
        Some(reference),
        Some(observations),
        None,
        None,
        None,
        None,
    );
    let server =
        raep_server::ProtocolServer::with_runtime(raep_server::ServerConfig::default(), runtime)
            .expect("valid server configuration")
            .with_durable_journal(store.clone());
    let state = raep_http::shared_state(server, TestAuthorizer, TestAuthenticator, 32)
        .expect("valid carrier state");
    let app = raep_http::router(state);
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("address");
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (address, task, store)
}

async fn close_fixture(store: Arc<support::DurableFixture>) {
    for _ in 0..100 {
        if Arc::strong_count(&store) == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    drop(Arc::try_unwrap(store).expect("server and observation tasks released fixture"));
}

async fn websocket(
    address: SocketAddr,
    credential: Option<&str>,
) -> Result<
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    tokio_tungstenite::tungstenite::Error,
> {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let mut request = format!("ws://{address}/raep/v1/ws")
        .into_client_request()
        .expect("valid request");
    request
        .headers_mut()
        .insert("Sec-WebSocket-Protocol", "raep.v1".parse().expect("header"));
    if let Some(credential) = credential {
        request.headers_mut().insert(
            "Authorization",
            format!("Bearer {credential}").parse().expect("header"),
        );
    }
    tokio_tungstenite::connect_async(request)
        .await
        .map(|(socket, _)| socket)
}

async fn next_json(
    socket: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
) -> serde_json::Value {
    use tokio_tungstenite::tungstenite::Message;
    let message = tokio::time::timeout(Duration::from_secs(5), socket.next())
        .await
        .expect("no timeout")
        .expect("a frame")
        .expect("a valid frame");
    match message {
        Message::Text(text) => serde_json::from_str(&text).expect("a JSON envelope"),
        other => panic!("expected a text frame, got {other:?}"),
    }
}

/// Sends one envelope as a text frame.
async fn send_json(
    socket: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    value: &serde_json::Value,
) {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;
    socket
        .send(Message::Text(serde_json::to_string(value).unwrap().into()))
        .await
        .expect("send");
}

async fn next_with_reference(
    socket: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    reference: &str,
) -> serde_json::Value {
    loop {
        let frame = next_json(socket).await;
        if frame["ref"] == reference {
            return frame;
        }
    }
}

async fn next_operation_result(
    socket: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    reference: &str,
) -> serde_json::Value {
    loop {
        let frame = next_json(socket).await;
        if frame["type"] == "OPERATION_RESULT" && frame["ref"] == reference {
            return frame;
        }
    }
}

fn envelope(kind: &str, session: &str, id: &str, payload: serde_json::Value) -> serde_json::Value {
    serde_json::json!({
        "version": "1.0",
        "id": id,
        "turn_id": format!("turn-{id}"),
        "session_id": session,
        "timestamp": 1,
        "type": kind,
        "payload": payload,
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_websocket_connection_executes_real_operations() {
    let address = serve().await;
    let mut socket = websocket(address, Some(CREDENTIAL)).await.expect("connect");

    let hello = next_json(&mut socket).await;
    assert_eq!(hello["type"], "HELLO");
    assert_eq!(hello["session_id"], "");

    send_json(
        &mut socket,
        &envelope(
            "SESSION_ATTACH",
            "session-1",
            "attach-1",
            serde_json::json!({"agent_id": "demo", "mode": "controller"}),
        ),
    )
    .await;
    let attached = next_json(&mut socket).await;
    assert_eq!(attached["type"], "SESSION_ATTACHED");
    assert_eq!(attached["ref"], "attach-1");

    send_json(
        &mut socket,
        &envelope(
            "USER_INPUT",
            "session-1",
            "input-1",
            serde_json::json!({"prompt": "hello"}),
        ),
    )
    .await;
    let mut result = None;
    let mut accepted_sequence = 0;
    let mut previous_sequence = 0;
    let mut observations = Vec::new();
    let mut terminal = false;
    loop {
        let frame = next_json(&mut socket).await;
        if frame["type"] == "OPERATION_RESULT" && frame["ref"] == "input-1" {
            assert_eq!(frame["payload"]["result"]["kind"], "user_input_accepted");
            result = Some(frame);
        } else if frame["type"] == "USER_INPUT_ACCEPTED" {
            let sequence = frame["seq"].as_u64().expect("sequenced acceptance");
            assert_eq!(sequence, previous_sequence + 1);
            previous_sequence = sequence;
            accepted_sequence = sequence;
        } else if frame["type"] == "EXECUTION_OBSERVATION" {
            let sequence = frame["seq"].as_u64().expect("sequenced observation");
            assert_eq!(sequence, previous_sequence + 1);
            previous_sequence = sequence;
            terminal = frame["payload"]["observation"]["kind"] == "settled";
            observations.push(frame);
        }
        if result.is_some() && terminal {
            break;
        }
    }
    let result = result.expect("correlated operation result");
    assert_eq!(accepted_sequence, 1);
    assert!(!observations.is_empty());
    for observation in observations {
        assert_eq!(
            observation["payload"]["execution_id"],
            result["payload"]["result"]["execution_id"]
        );
    }

    // An unsupported standard operation is answered explicitly.
    send_json(
        &mut socket,
        &envelope("SESSION_FORK", "session-1", "fork-1", serde_json::json!({})),
    )
    .await;
    let error = next_json(&mut socket).await;
    assert_eq!(error["type"], "ERROR");
    assert_eq!(error["payload"]["code"], "CAPABILITY_REQUIRED");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn websocket_admission_keeps_receive_order_when_authorization_finishes_out_of_order() {
    let authorizer = FirstSubmitGateAuthorizer {
        first_submit_waiting: Arc::new(tokio::sync::Semaphore::new(0)),
        release_first_submit: Arc::new(tokio::sync::Semaphore::new(0)),
        later_submit_authorized: Arc::new(tokio::sync::Semaphore::new(0)),
        first_control_seen: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        first_submit_claimed: Arc::new(std::sync::atomic::AtomicBool::new(false)),
    };
    let release = authorizer.release_first_submit.clone();
    let first_waiting = authorizer.first_submit_waiting.clone();
    let second_authorized = authorizer.later_submit_authorized.clone();
    let address = serve_seeded_with_authorizer(0, authorizer).await;
    let mut socket = websocket(address, Some(CREDENTIAL)).await.expect("connect");
    assert_eq!(next_json(&mut socket).await["type"], "HELLO");
    send_json(
        &mut socket,
        &envelope(
            "SESSION_ATTACH",
            "session-1",
            "ordered-attach",
            serde_json::json!({"agent_id": "demo", "mode": "controller"}),
        ),
    )
    .await;
    assert_eq!(
        next_with_reference(&mut socket, "ordered-attach").await["type"],
        "SESSION_ATTACHED"
    );

    send_json(
        &mut socket,
        &envelope(
            "USER_INPUT",
            "session-1",
            "ordered-first",
            serde_json::json!({"prompt": "first in receive order"}),
        ),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(2), first_waiting.acquire())
        .await
        .expect("first command reached the controlled authorization")
        .expect("first authorization gate remains open")
        .forget();

    send_json(
        &mut socket,
        &envelope(
            "USER_INPUT",
            "session-1",
            "ordered-second",
            serde_json::json!({"prompt": "second in receive order"}),
        ),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(2), second_authorized.acquire())
        .await
        .expect("second authorization finishes while the first is pending")
        .expect("second authorization gate remains open")
        .forget();
    assert!(
        tokio::time::timeout(Duration::from_millis(100), socket.next())
            .await
            .is_err(),
        "the later command must not be admitted before the earlier frame"
    );

    release.add_permits(1);
    let mut accepted = Vec::new();
    while accepted.len() < 2 {
        let frame = tokio::time::timeout(Duration::from_secs(5), next_json(&mut socket))
            .await
            .expect("both commands complete after the authorization gate opens");
        if frame["type"] == "USER_INPUT_ACCEPTED" {
            accepted.push((
                frame["ref"].as_str().expect("correlated event").to_owned(),
                frame["seq"].as_u64().expect("sequenced event"),
            ));
        }
    }
    assert_eq!(accepted[0], ("ordered-first".to_owned(), 1));
    assert_eq!(accepted[1].0, "ordered-second");
    assert!(accepted[1].1 > accepted[0].1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_websocket_consumer_recovers_thousands_of_events_without_overflow() {
    const EVENT_COUNT: u64 = 5_000;
    let address = serve_seeded(EVENT_COUNT as usize).await;
    let mut socket = websocket(address, Some(CREDENTIAL)).await.expect("connect");
    assert_eq!(next_json(&mut socket).await["type"], "HELLO");
    send_json(
        &mut socket,
        &envelope(
            "SESSION_ATTACH",
            "session-1",
            "slow-consumer-attach",
            serde_json::json!({
                "agent_id": "demo",
                "mode": "observer",
                "resume_from_seq": 0
            }),
        ),
    )
    .await;
    assert_eq!(
        next_with_reference(&mut socket, "slow-consumer-attach").await["type"],
        "SESSION_ATTACHED"
    );

    // Leave the socket unread long enough to fill the bounded WebSocket
    // writer path and the operating-system send window before draining it.
    tokio::time::sleep(Duration::from_millis(400)).await;

    for expected in 1..=EVENT_COUNT {
        let event = next_json(&mut socket).await;
        assert_eq!(event["type"], "USER_INPUT_ACCEPTED");
        assert_eq!(event["seq"], expected);
        assert_eq!(
            event["payload"]["content"][0]["text"]
                .as_str()
                .expect("pressure payload")
                .len(),
            8 * 1024
        );
        tokio::time::sleep(Duration::from_micros(500)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_expired_websocket_closes_with_4001_while_replay_is_queued() {
    use futures_util::StreamExt;
    use tokio_tungstenite::tungstenite::Message;

    let address = serve_router(sse_test_router(
        TestAuthorizer,
        ExpiringAuthenticator,
        5_000,
    ))
    .await;
    let mut socket = websocket(address, Some("short")).await.expect("connect");
    assert_eq!(next_json(&mut socket).await["type"], "HELLO");
    send_json(
        &mut socket,
        &envelope(
            "SESSION_ATTACH",
            "session-1",
            "expiry-attach",
            serde_json::json!({
                "agent_id": "demo",
                "mode": "observer",
                "resume_from_seq": 0
            }),
        ),
    )
    .await;
    assert_eq!(
        next_with_reference(&mut socket, "expiry-attach").await["type"],
        "SESSION_ATTACHED"
    );
    tokio::time::sleep(Duration::from_millis(650)).await;
    let close = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match socket
                .next()
                .await
                .expect("WebSocket remains open")
                .expect("frame")
            {
                Message::Close(Some(frame)) => break frame,
                Message::Close(None) => panic!("close frame includes the expiry code"),
                Message::Text(_)
                | Message::Ping(_)
                | Message::Pong(_)
                | Message::Binary(_)
                | Message::Frame(_) => {}
            }
        }
    })
    .await
    .expect("expired carrier closes promptly");
    assert_eq!(u16::from(close.code), 4001);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_revoked_websocket_stops_pending_replay_after_the_documented_check() {
    use futures_util::StreamExt;
    use tokio_tungstenite::tungstenite::Message;

    let revoked = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let address = serve_router(sse_test_router(
        RevocableAuthorizer {
            revoked: revoked.clone(),
        },
        TestAuthenticator,
        5_000,
    ))
    .await;
    let mut socket = websocket(address, Some(CREDENTIAL)).await.expect("connect");
    assert_eq!(next_json(&mut socket).await["type"], "HELLO");
    send_json(
        &mut socket,
        &envelope(
            "SESSION_ATTACH",
            "session-1",
            "revoked-attach",
            serde_json::json!({
                "agent_id": "demo",
                "mode": "observer",
                "resume_from_seq": 0
            }),
        ),
    )
    .await;
    assert_eq!(
        next_with_reference(&mut socket, "revoked-attach").await["type"],
        "SESSION_ATTACHED"
    );
    revoked.store(true, std::sync::atomic::Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(15)).await;
    let close = tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            match socket
                .next()
                .await
                .expect("WebSocket remains open")
                .expect("frame")
            {
                Message::Close(Some(frame)) => break frame,
                Message::Close(None) => panic!("close frame includes the revocation code"),
                Message::Text(_)
                | Message::Ping(_)
                | Message::Pong(_)
                | Message::Binary(_)
                | Message::Frame(_) => {}
            }
        }
    })
    .await
    .expect("revoked carrier closes at its next authority check");
    assert_eq!(u16::from(close.code), 4003);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancellation_and_close_remain_responsive_during_a_slow_runtime_call() {
    let (address, entered, cancelled) = serve_with_slow_registered_operation().await;
    let mut socket = websocket(address, Some(CREDENTIAL)).await.expect("connect");
    assert_eq!(next_json(&mut socket).await["type"], "HELLO");
    send_json(
        &mut socket,
        &envelope(
            "SESSION_ATTACH",
            "session-1",
            "attach-slow-runtime",
            serde_json::json!({"agent_id": "demo", "mode": "controller"}),
        ),
    )
    .await;
    assert_eq!(
        next_with_reference(&mut socket, "attach-slow-runtime").await["type"],
        "SESSION_ATTACHED"
    );

    send_json(
        &mut socket,
        &envelope(
            "USER_INPUT",
            "session-1",
            "input-1",
            serde_json::json!({"prompt": "keep this execution active"}),
        ),
    )
    .await;
    let accepted = next_operation_result(&mut socket, "input-1").await;
    let execution_id = accepted["payload"]["result"]["execution_id"]
        .as_str()
        .expect("runtime execution identity")
        .to_owned();
    assert!(!execution_id.is_empty());

    let entered_wait = entered.notified();
    tokio::pin!(entered_wait);
    send_json(
        &mut socket,
        &envelope(
            "acme.slow",
            "session-1",
            "slow-operation",
            serde_json::json!({"value": "hold the runtime task"}),
        ),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(2), &mut entered_wait)
        .await
        .expect("slow runtime call started");

    send_json(
        &mut socket,
        &envelope(
            "ACK",
            "session-1",
            "ack-during-slow-runtime",
            serde_json::json!({"last_seq": 0}),
        ),
    )
    .await;
    let acknowledged = tokio::time::timeout(
        Duration::from_secs(2),
        next_operation_result(&mut socket, "ack-during-slow-runtime"),
    )
    .await
    .expect("independent authorized ACK is not blocked by runtime execution");
    assert_eq!(acknowledged["payload"]["result"]["kind"], "acknowledged");

    let mut cancel = envelope(
        "CANCEL_TURN",
        "session-1",
        "cancel-active-turn",
        serde_json::json!({"reason": "connection stayed responsive"}),
    );
    cancel["turn_id"] = serde_json::json!("turn-input-1");
    send_json(&mut socket, &cancel).await;
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        next_operation_result(&mut socket, "cancel-active-turn"),
    )
    .await
    .expect("cancellation result is not blocked by runtime execution");
    assert_eq!(result["type"], "OPERATION_RESULT");
    assert_eq!(
        result["payload"]["result"]["kind"],
        "cancellation_requested"
    );
    assert_eq!(result["payload"]["result"]["execution_id"], execution_id);

    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;
    socket
        .send(Message::Close(None))
        .await
        .expect("client close is received while runtime call remains pending");
    tokio::time::timeout(Duration::from_secs(2), async {
        while !cancelled.load(std::sync::atomic::Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("server close detection aborts the supervised command");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_restart_replays_and_reconciles_a_pending_terminal_observation() {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;

    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let database = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("workspace root")
        .join("target")
        .join(format!(
            "raep-conformance-{}-{nonce}.json",
            std::process::id()
        ));
    let reference = raep_conformance::reference_runtime::ReferenceRuntime::new();
    raep_ports::SessionAccess::create(&reference, "demo", "durable-seed", "durable-fingerprint")
        .await
        .expect("create persistent runtime session");
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observations = RestartObservations {
        calls: calls.clone(),
    };

    let (address, first_task, first_store) =
        durable_server(&database, reference.clone(), observations.clone()).await;
    let mut client = websocket(address, Some(CREDENTIAL)).await.expect("connect");
    assert_eq!(next_json(&mut client).await["type"], "HELLO");
    send_json(
        &mut client,
        &envelope(
            "SESSION_ATTACH",
            "session-1",
            "durable-attach",
            serde_json::json!({"agent_id": "demo", "mode": "controller"}),
        ),
    )
    .await;
    let attached = next_with_reference(&mut client, "durable-attach").await;
    assert_eq!(attached["type"], "SESSION_ATTACHED", "{attached}");
    send_json(
        &mut client,
        &envelope(
            "USER_INPUT",
            "session-1",
            "durable-input",
            serde_json::json!({"prompt": "persist this accepted execution"}),
        ),
    )
    .await;
    let mut execution_id = None;
    let mut accepted_execution_id = None;
    let mut accepted_sequence = None;
    while execution_id.is_none() || accepted_execution_id.is_none() || accepted_sequence.is_none() {
        let frame = next_json(&mut client).await;
        if frame["type"] == "OPERATION_RESULT" && frame["ref"] == "durable-input" {
            execution_id = frame["payload"]["result"]["execution_id"]
                .as_str()
                .map(str::to_owned);
            accepted_sequence = frame["payload"]["result"]["sequence"].as_u64();
        } else if frame["type"] == "USER_INPUT_ACCEPTED" {
            accepted_execution_id = frame["payload"]["execution_id"].as_str().map(str::to_owned);
            accepted_sequence = frame["seq"].as_u64();
        }
    }
    let execution_id = execution_id.expect("accepted operation returned execution id");
    assert_eq!(
        accepted_execution_id.as_deref(),
        Some(execution_id.as_str())
    );
    let accepted_sequence = accepted_sequence.expect("accepted event sequence");
    assert_eq!(accepted_sequence, 1);
    tokio::time::timeout(Duration::from_secs(2), async {
        while calls.load(std::sync::atomic::Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("first process started observing the accepted execution");

    client
        .send(Message::Close(None))
        .await
        .expect("close first connection");
    drop(client);
    first_task.abort();
    let _ = first_task.await;
    close_fixture(first_store).await;
    tokio::time::sleep(Duration::from_millis(5_100)).await;

    let (address, second_task, second_store) =
        durable_server(&database, reference.clone(), observations.clone()).await;
    let mut resumed = websocket(address, Some(CREDENTIAL))
        .await
        .expect("reconnect");
    assert_eq!(next_json(&mut resumed).await["type"], "HELLO");
    send_json(
        &mut resumed,
        &envelope(
            "SESSION_ATTACH",
            "session-1",
            "durable-resume",
            serde_json::json!({
                "agent_id": "demo",
                "mode": "controller",
                "resume_from_seq": accepted_sequence
            }),
        ),
    )
    .await;
    assert_eq!(
        next_with_reference(&mut resumed, "durable-resume").await["type"],
        "SESSION_ATTACHED"
    );
    let terminal = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let frame = next_json(&mut resumed).await;
            if frame["type"] == "EXECUTION_OBSERVATION" {
                break frame;
            }
        }
    })
    .await
    .expect("restarted server reconciles the terminal result");
    assert_eq!(terminal["seq"], accepted_sequence + 1);
    assert_eq!(terminal["payload"]["execution_id"], execution_id);
    assert_eq!(terminal["payload"]["turn_id"], "turn-durable-input");
    assert_eq!(terminal["payload"]["observation"]["kind"], "settled");
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);

    send_json(
        &mut resumed,
        &envelope(
            "USER_INPUT",
            "session-1",
            "durable-input",
            serde_json::json!({"prompt": "persist this accepted execution"}),
        ),
    )
    .await;
    let replay = next_operation_result(&mut resumed, "durable-input").await;
    assert_eq!(replay["payload"]["replayed"], true);
    assert_eq!(replay["payload"]["result"]["execution_id"], execution_id);

    send_json(
        &mut resumed,
        &envelope(
            "ACK",
            "session-1",
            "durable-ack",
            serde_json::json!({"last_seq": accepted_sequence + 1}),
        ),
    )
    .await;
    assert_eq!(
        next_with_reference(&mut resumed, "durable-ack").await["type"],
        "OPERATION_RESULT"
    );
    resumed
        .send(Message::Close(None))
        .await
        .expect("close resumed connection");
    drop(resumed);
    second_task.abort();
    let _ = second_task.await;
    close_fixture(second_store).await;
    tokio::time::sleep(Duration::from_millis(5_100)).await;

    let (address, third_task, third_store) =
        durable_server(&database, reference, observations).await;
    let mut caught_up = websocket(address, Some(CREDENTIAL))
        .await
        .expect("reconnect again");
    assert_eq!(next_json(&mut caught_up).await["type"], "HELLO");
    send_json(
        &mut caught_up,
        &envelope(
            "SESSION_ATTACH",
            "session-1",
            "durable-caught-up",
            serde_json::json!({
                "agent_id": "demo",
                "mode": "observer",
                "resume_from_seq": accepted_sequence + 1
            }),
        ),
    )
    .await;
    let attached = next_with_reference(&mut caught_up, "durable-caught-up").await;
    assert_eq!(attached["type"], "SESSION_ATTACHED", "{attached}");
    assert!(
        tokio::time::timeout(Duration::from_millis(200), caught_up.next())
            .await
            .is_err()
    );
    caught_up
        .send(Message::Close(None))
        .await
        .expect("close caught-up connection");
    drop(caught_up);
    third_task.abort();
    let _ = third_task.await;
    close_fixture(third_store).await;
    let _ = std::fs::remove_file(&database);
}

#[tokio::test(start_paused = true)]
async fn sse_revocation_discards_large_pending_replay_before_emitting_another_event() {
    use tower::ServiceExt;

    let revoked = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let app = sse_test_router(
        RevocableAuthorizer {
            revoked: revoked.clone(),
        },
        TestAuthenticator,
        5_000,
    );
    let request = axum::http::Request::get("/raep/v1/sessions/session-1/events")
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .header("last-event-id", "0")
        .body(axum::body::Body::empty())
        .expect("valid request");
    let response = app.oneshot(request).await.expect("SSE response");
    assert_eq!(response.status(), axum::http::StatusCode::OK);
    let mut body = response.into_body().into_data_stream();
    let hello = body.next().await.expect("hello chunk").expect("valid body");
    assert!(String::from_utf8_lossy(&hello).contains("HELLO"));

    revoked.store(true, std::sync::atomic::Ordering::SeqCst);
    tokio::time::advance(Duration::from_secs(15)).await;
    let denied = tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let chunk = body.next().await.expect("terminal authorization error");
            let text = String::from_utf8_lossy(&chunk.expect("valid body")).into_owned();
            assert!(
                !text.contains("USER_INPUT_ACCEPTED"),
                "queued replay escaped after authority was revoked"
            );
            if text.contains("FORBIDDEN") {
                break text;
            }
        }
    })
    .await
    .expect("authorization is rechecked before draining pending replay");
    assert!(denied.contains("authority revoked"));
    assert!(body.next().await.is_none());
}

#[tokio::test]
async fn sse_credential_expiry_stops_pending_replay() {
    use tower::ServiceExt;

    let app = sse_test_router(TestAuthorizer, ExpiringAuthenticator, 5_000);
    let request = axum::http::Request::get("/raep/v1/sessions/session-1/events")
        .header("authorization", "Bearer short")
        .header("last-event-id", "0")
        .body(axum::body::Body::empty())
        .expect("valid request");
    let response = app.oneshot(request).await.expect("SSE response");
    assert_eq!(response.status(), axum::http::StatusCode::OK);
    let mut body = response.into_body().into_data_stream();
    let hello = body.next().await.expect("hello chunk").expect("valid body");
    assert!(String::from_utf8_lossy(&hello).contains("HELLO"));

    tokio::time::sleep(Duration::from_millis(550)).await;
    let expired = body
        .next()
        .await
        .expect("credential expiry event")
        .expect("valid body");
    let expired = String::from_utf8_lossy(&expired);
    assert!(expired.contains("UNAUTHENTICATED"));
    assert!(!expired.contains("USER_INPUT_ACCEPTED"));
    assert!(body.next().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_can_create_a_runtime_session_and_receive_its_canonical_id() {
    let address = serve().await;
    let mut socket = websocket(address, Some(CREDENTIAL)).await.expect("connect");
    assert_eq!(next_json(&mut socket).await["type"], "HELLO");
    send_json(
        &mut socket,
        &envelope(
            "SESSION_ATTACH",
            "",
            "create-1",
            serde_json::json!({"agent_id": "demo", "create_if_missing": true}),
        ),
    )
    .await;
    let attached = next_json(&mut socket).await;
    assert_eq!(attached["type"], "SESSION_ATTACHED");
    assert_eq!(attached["ref"], "create-1");
    assert_eq!(attached["payload"]["created"], true);
    let session_id = attached["session_id"].as_str().expect("runtime session id");
    assert_eq!(session_id, "session-2");
    assert_eq!(attached["payload"]["mode"], "controller");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unauthenticated_or_expired_websocket_is_refused() {
    let address = serve().await;
    assert!(websocket(address, None).await.is_err());
    assert!(websocket(address, Some("expired")).await.is_err());
    assert!(websocket(address, Some("nobody")).await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_commands_execute_and_their_events_reach_the_sse_stream() {
    let address = serve().await;
    let client = reqwest::Client::new();

    // Attach first so the session exists, then subscribe before commanding.
    let attach = client
        .post(format!(
            "http://{address}/raep/v1/sessions/session-1/commands"
        ))
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .json(&envelope(
            "SESSION_ATTACH",
            "session-1",
            "attach-1",
            serde_json::json!({"agent_id": "demo"}),
        ))
        .send()
        .await
        .expect("attach request");
    assert_eq!(attach.status(), reqwest::StatusCode::ACCEPTED);
    let attachment: serde_json::Value = attach.json().await.expect("attachment response");
    let attachment_id = attachment["attachment_id"].as_str().expect("attachment id");
    let attachment_generation = attachment["generation"]
        .as_u64()
        .expect("attachment generation");

    let stream = client
        .get(format!(
            "http://{address}/raep/v1/sessions/session-1/events"
        ))
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .send()
        .await
        .expect("stream request");
    assert_eq!(stream.status(), reqwest::StatusCode::OK);

    let command = client
        .post(format!(
            "http://{address}/raep/v1/sessions/session-1/commands"
        ))
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .header("x-raep-attachment-id", attachment_id)
        .header(
            "x-raep-attachment-generation",
            attachment_generation.to_string(),
        )
        .json(&envelope(
            "USER_INPUT",
            "session-1",
            "input-1",
            serde_json::json!({"prompt": "hello"}),
        ))
        .send()
        .await
        .expect("command request");
    assert_eq!(command.status(), reqwest::StatusCode::OK);
    let body: serde_json::Value = command.json().await.expect("JSON body");
    assert_eq!(body["accepted"], true);
    assert!(body["outcome"]["result"]["sequence"].as_u64().unwrap_or(0) >= 1);

    // The sequenced event is observable on the stream. The SSE response stays
    // open, so read chunks until the expected event appears, with a deadline.
    let mut stream = stream;

    let found = tokio::time::timeout(Duration::from_secs(10), async {
        let mut collected = String::new();
        loop {
            match stream.chunk().await {
                Ok(Some(chunk)) => {
                    collected.push_str(&String::from_utf8_lossy(&chunk));
                    if collected.contains("USER_INPUT_ACCEPTED") {
                        return true;
                    }
                }
                Ok(None) | Err(_) => return false,
            }
        }
    })
    .await
    .expect("the stream produced an event before the timeout");
    assert!(found, "the accepted input was published to the stream");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_errors_are_typed_not_false_successes() {
    let address = serve().await;
    let client = reqwest::Client::new();
    let post = |body: serde_json::Value, credential: &str| {
        let request = client
            .post(format!(
                "http://{address}/raep/v1/sessions/session-1/commands"
            ))
            .header("authorization", format!("Bearer {credential}"))
            .json(&body);
        let request = if body["type"] == "SESSION_ATTACH" {
            request
        } else {
            request
                .header("x-raep-attachment-id", "test-attachment")
                .header("x-raep-attachment-generation", "1")
        };
        request.send()
    };

    let unauthenticated = post(
        envelope("SESSION_ATTACH", "session-1", "a", serde_json::json!({})),
        "nobody",
    )
    .await
    .expect("request");
    assert_eq!(unauthenticated.status(), reqwest::StatusCode::UNAUTHORIZED);

    let unsupported = post(
        envelope("SESSION_FORK", "session-1", "b", serde_json::json!({})),
        CREDENTIAL,
    )
    .await
    .expect("request");
    assert_eq!(
        unsupported.status(),
        reqwest::StatusCode::PRECONDITION_FAILED
    );
    let body: serde_json::Value = unsupported.json().await.expect("JSON body");
    assert_eq!(body["error"]["code"], "CAPABILITY_REQUIRED");

    let mismatched = post(
        envelope(
            "SESSION_ATTACH",
            "other-session",
            "c",
            serde_json::json!({}),
        ),
        CREDENTIAL,
    )
    .await
    .expect("request");
    assert_eq!(mismatched.status(), reqwest::StatusCode::BAD_REQUEST);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_duplicate_operation_does_not_repeat_its_effect() {
    let address = serve().await;
    let client = reqwest::Client::new();
    let attach = client
        .post(format!(
            "http://{address}/raep/v1/sessions/session-1/commands"
        ))
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .json(&envelope(
            "SESSION_ATTACH",
            "session-1",
            "attach-1",
            serde_json::json!({"agent_id": "demo"}),
        ))
        .send()
        .await
        .expect("attach");
    let attachment: serde_json::Value = attach.json().await.expect("attachment response");
    let attachment_id = attachment["attachment_id"].as_str().expect("attachment id");
    let attachment_generation = attachment["generation"]
        .as_u64()
        .expect("attachment generation");
    let post = |body: serde_json::Value| {
        client
            .post(format!(
                "http://{address}/raep/v1/sessions/session-1/commands"
            ))
            .header("authorization", format!("Bearer {CREDENTIAL}"))
            .header("x-raep-attachment-id", attachment_id)
            .header(
                "x-raep-attachment-generation",
                attachment_generation.to_string(),
            )
            .json(&body)
            .send()
    };

    let input = envelope(
        "USER_INPUT",
        "session-1",
        "input-1",
        serde_json::json!({"prompt": "hello"}),
    );
    let first: serde_json::Value = post(input.clone())
        .await
        .expect("first")
        .json()
        .await
        .expect("JSON");
    let second: serde_json::Value = post(input)
        .await
        .expect("second")
        .json()
        .await
        .expect("JSON");
    let first_seq = first["outcome"]["result"]["sequence"]
        .as_u64()
        .expect("a sequence");
    assert_eq!(second["accepted"], true);
    assert_eq!(
        second["outcome"]["result"]["sequence"].as_u64(),
        Some(first_seq),
        "the retry replays the original outcome instead of re-executing"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_commands_reject_a_superseded_attachment_generation() {
    let address = serve().await;
    let client = reqwest::Client::new();
    let endpoint = format!("http://{address}/raep/v1/sessions/session-1/commands");
    let attach_body = envelope(
        "SESSION_ATTACH",
        "session-1",
        "attach-1",
        serde_json::json!({"agent_id": "demo", "mode": "controller"}),
    );
    let first: serde_json::Value = client
        .post(&endpoint)
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .json(&attach_body)
        .send()
        .await
        .expect("first attach")
        .json()
        .await
        .expect("first attachment response");
    let attachment_id = first["attachment_id"].as_str().expect("attachment id");
    assert_eq!(first["generation"], 1);

    let second: serde_json::Value = client
        .post(&endpoint)
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .header("x-raep-attachment-id", attachment_id)
        .header("x-raep-attachment-generation", "1")
        .json(&envelope(
            "SESSION_ATTACH",
            "session-1",
            "attach-reconnect",
            serde_json::json!({"agent_id": "demo", "mode": "controller"}),
        ))
        .send()
        .await
        .expect("reconnect")
        .json()
        .await
        .expect("reconnected attachment response");
    assert_eq!(second["generation"], 2);

    let input = envelope(
        "USER_INPUT",
        "session-1",
        "input-stale",
        serde_json::json!({"prompt": "must not run"}),
    );
    let stale = client
        .post(&endpoint)
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .header("x-raep-attachment-id", attachment_id)
        .header("x-raep-attachment-generation", "1")
        .json(&input)
        .send()
        .await
        .expect("stale command");
    assert_eq!(stale.status(), reqwest::StatusCode::FORBIDDEN);

    let current = client
        .post(&endpoint)
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .header("x-raep-attachment-id", attachment_id)
        .header("x-raep-attachment-generation", "2")
        .json(&input)
        .send()
        .await
        .expect("current command");
    assert_eq!(current.status(), reqwest::StatusCode::OK);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_resources_are_authorized_and_typed() {
    let address = serve().await;
    let client = reqwest::Client::new();
    // Unauthenticated resource reads are refused.
    let anonymous = client
        .get(format!(
            "http://{address}/raep/v1/sessions/session-1/history"
        ))
        .send()
        .await
        .expect("request");
    assert_eq!(anonymous.status(), reqwest::StatusCode::UNAUTHORIZED);

    // The reference server exposes no runtime, so history is an explicit
    // unsupported answer, never an empty page.
    let history = client
        .get(format!(
            "http://{address}/raep/v1/sessions/session-1/history"
        ))
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .send()
        .await
        .expect("request");
    assert_eq!(history.status(), reqwest::StatusCode::UNPROCESSABLE_ENTITY);
    let body: serde_json::Value = history.json().await.expect("JSON body");
    assert_eq!(body["error"]["code"], "UNKNOWN_TYPE");

    // An invalid page bound is rejected before any runtime work.
    let invalid = client
        .get(format!(
            "http://{address}/raep/v1/sessions/session-1/history?limit=0"
        ))
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .send()
        .await
        .expect("request");
    assert_eq!(invalid.status(), reqwest::StatusCode::BAD_REQUEST);

    let configuration = client
        .get(format!(
            "http://{address}/raep/v1/sessions/session-1/configuration"
        ))
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .send()
        .await
        .expect("request");
    assert_eq!(
        configuration.status(),
        reqwest::StatusCode::UNPROCESSABLE_ENTITY
    );
}

/// Core profile: the connection lifecycle the RFC requires.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn core_connection_lifecycle() {
    let address = serve().await;
    let mut socket = websocket(address, Some(CREDENTIAL)).await.expect("connect");
    let hello = next_json(&mut socket).await;
    assert_eq!(hello["type"], "HELLO");
    assert_eq!(hello["session_id"], "");
    assert!(hello["payload"]["capabilities"]
        .as_array()
        .expect("capabilities")
        .iter()
        .any(|capability| capability == "transport.ws"));

    send_json(
        &mut socket,
        &envelope(
            "SESSION_ATTACH",
            "session-1",
            "attach-1",
            serde_json::json!({"agent_id": "demo", "mode": "controller"}),
        ),
    )
    .await;
    let attached = next_json(&mut socket).await;
    assert_eq!(attached["type"], "SESSION_ATTACHED");
    assert_eq!(attached["ref"], "attach-1");
    assert!(attached["payload"]["last_seq"].is_number());

    // A second connection attaches as observer and may not control.
    let mut observer = websocket(address, Some(CREDENTIAL)).await.expect("connect");
    let _ = next_json(&mut observer).await;
    send_json(
        &mut observer,
        &envelope(
            "SESSION_ATTACH",
            "session-1",
            "attach-observer",
            serde_json::json!({"agent_id": "demo", "mode": "observer"}),
        ),
    )
    .await;
    let observer_attached = next_json(&mut observer).await;
    assert_eq!(observer_attached["type"], "SESSION_ATTACHED");
    send_json(
        &mut observer,
        &envelope(
            "USER_INPUT",
            "session-1",
            "input-observer",
            serde_json::json!({"prompt": "should not run"}),
        ),
    )
    .await;
    let refused = next_json(&mut observer).await;
    assert_eq!(refused["type"], "ERROR");
    assert_eq!(refused["payload"]["code"], "FORBIDDEN");

    // Detach releases the attachment.
    send_json(
        &mut socket,
        &envelope(
            "SESSION_DETACH",
            "session-1",
            "detach-1",
            serde_json::json!({}),
        ),
    )
    .await;
    let detached = next_json(&mut socket).await;
    assert_eq!(detached["type"], "OPERATION_RESULT");
    assert_eq!(detached["payload"]["result"]["kind"], "session_detached");
    assert_eq!(detached["payload"]["result"]["detached"], true);
}

/// Resilient profile: ordering, replay and acknowledgement over SSE.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resilient_replay_and_acknowledgement() {
    let address = serve().await;
    let client = reqwest::Client::new();
    let attach = |id: &str| {
        envelope(
            "SESSION_ATTACH",
            "session-1",
            id,
            serde_json::json!({"agent_id": "demo"}),
        )
    };
    let attach_response = client
        .post(format!(
            "http://{address}/raep/v1/sessions/session-1/commands"
        ))
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .json(&attach("attach-1"))
        .send()
        .await
        .expect("attach");
    let attachment: serde_json::Value = attach_response.json().await.expect("attachment response");
    let attachment_id = attachment["attachment_id"].as_str().expect("attachment id");
    let attachment_generation = attachment["generation"]
        .as_u64()
        .expect("attachment generation");
    let post = |body: serde_json::Value| {
        client
            .post(format!(
                "http://{address}/raep/v1/sessions/session-1/commands"
            ))
            .header("authorization", format!("Bearer {CREDENTIAL}"))
            .header("x-raep-attachment-id", attachment_id)
            .header(
                "x-raep-attachment-generation",
                attachment_generation.to_string(),
            )
            .json(&body)
            .send()
    };

    // Two executed inputs produce contiguous sequences.
    for id in ["input-1", "input-2"] {
        let response = post(envelope(
            "USER_INPUT",
            "session-1",
            id,
            serde_json::json!({"prompt": "hello"}),
        ))
        .await
        .expect("input");
        assert_eq!(response.status(), reqwest::StatusCode::OK);
    }

    // A reconnecting stream with Last-Event-ID=1 replays from 2 without gaps.
    let stream = client
        .get(format!(
            "http://{address}/raep/v1/sessions/session-1/events"
        ))
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .header("last-event-id", "1")
        .send()
        .await
        .expect("stream");
    assert_eq!(stream.status(), reqwest::StatusCode::OK);
    let stream_attachment_id = stream
        .headers()
        .get("x-raep-attachment-id")
        .and_then(|value| value.to_str().ok())
        .expect("SSE attachment id")
        .to_owned();
    let stream_attachment_generation = stream
        .headers()
        .get("x-raep-attachment-generation")
        .and_then(|value| value.to_str().ok())
        .expect("SSE attachment generation")
        .to_owned();
    let mut stream = stream;
    // The stream starts with HELLO; the first *sequenced* event is the replay.
    let first_sequenced = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            let chunk = stream.chunk().await.expect("chunk").expect("valid chunk");
            let text = String::from_utf8_lossy(&chunk).to_string();
            if let Some(id) = text
                .lines()
                .find_map(|line| line.strip_prefix("id: "))
                .and_then(|id| id.trim().parse::<u64>().ok())
            {
                return (id, text);
            }
        }
    })
    .await
    .expect("a sequenced event before the timeout");
    // The first replayed event is the second accepted input (seq 2), never a
    // duplicate of seq 1 and never a gap.
    assert_eq!(
        first_sequenced.0, 2,
        "replay must start after Last-Event-ID: {}",
        first_sequenced.1
    );

    // A malformed Last-Event-ID is an explicit error, not a silent restart.
    let invalid = client
        .get(format!(
            "http://{address}/raep/v1/sessions/session-1/events"
        ))
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .header("last-event-id", "not-a-number")
        .send()
        .await
        .expect("stream");
    assert_eq!(invalid.status(), reqwest::StatusCode::BAD_REQUEST);

    // An ACK for a sequence the stream never produced is rejected.
    let ack = client
        .post(format!(
            "http://{address}/raep/v1/sessions/session-1/commands"
        ))
        .header("authorization", format!("Bearer {CREDENTIAL}"))
        .header("x-raep-attachment-id", stream_attachment_id)
        .header("x-raep-attachment-generation", stream_attachment_generation)
        .json(&envelope(
            "ACK",
            "session-1",
            "ack-1",
            serde_json::json!({"last_seq": 999}),
        ))
        .send()
        .await
        .expect("ack");
    assert_eq!(ack.status(), reqwest::StatusCode::BAD_REQUEST);
}
