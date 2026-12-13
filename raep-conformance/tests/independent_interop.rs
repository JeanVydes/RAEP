//! Cross-language WebSocket interoperability for the declared core profile.
//!
//! The Python peer is a separate standard-library implementation. Both Rust
//! and Python clients exercise it, and both clients exercise the Rust server.

use futures_util::{SinkExt, StreamExt};
use raep_client::{Carrier, Client, Correlated, Delivery};
use raep_types::{AttachMode, Envelope, FrameType, SessionAttach, SessionId, StandardFrameType};
use serde_json::Value;
use std::{
    io::{BufRead, BufReader},
    net::SocketAddr,
    process::{Child, Command, Stdio},
    time::Duration,
};
use tokio_tungstenite::{
    tungstenite::{client::IntoClientRequest, Message},
    WebSocketStream,
};

type Socket = WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

#[derive(Debug, thiserror::Error)]
#[error("WebSocket carrier failed: {0}")]
struct CarrierError(String);

struct WebSocketCarrier(Socket);

impl Carrier for WebSocketCarrier {
    type Error = CarrierError;

    #[allow(clippy::manual_async_fn)]
    fn send<'a>(
        &'a mut self,
        envelope: Envelope<Value>,
    ) -> impl std::future::Future<Output = Result<(), Self::Error>> + Send + 'a {
        async move {
            let text = serde_json::to_string(&envelope)
                .map_err(|error| CarrierError(error.to_string()))?;
            self.0
                .send(Message::Text(text.into()))
                .await
                .map_err(|error| CarrierError(error.to_string()))
        }
    }

    #[allow(clippy::manual_async_fn)]
    fn recv(
        &mut self,
    ) -> impl std::future::Future<Output = Result<Option<Envelope<Value>>, Self::Error>> + Send
    {
        async move {
            loop {
                match self.0.next().await {
                    Some(Ok(Message::Text(text))) => {
                        let envelope = serde_json::from_str(text.as_str())
                            .map_err(|error| CarrierError(error.to_string()))?;
                        return Ok(Some(envelope));
                    }
                    Some(Ok(Message::Close(_))) | None => return Ok(None),
                    Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => continue,
                    Some(Ok(Message::Binary(_))) => {
                        return Err(CarrierError(
                            "binary frame is outside the text profile".into(),
                        ))
                    }
                    Some(Err(error)) => return Err(CarrierError(error.to_string())),
                }
            }
        }
    }

    #[allow(clippy::manual_async_fn)]
    fn shutdown(&mut self) -> impl std::future::Future<Output = Result<(), Self::Error>> + Send {
        async move {
            self.0
                .send(Message::Close(None))
                .await
                .map_err(|error| CarrierError(error.to_string()))
        }
    }
}

async fn connect_carrier(address: SocketAddr) -> WebSocketCarrier {
    let mut request = format!("ws://{address}/raep/v1/ws")
        .into_client_request()
        .expect("valid test WebSocket URL");
    request
        .headers_mut()
        .insert("Sec-WebSocket-Protocol", "raep.v1".parse().expect("header"));
    request
        .headers_mut()
        .insert("Authorization", "Bearer alice".parse().expect("header"));
    let (socket, _) = tokio_tungstenite::connect_async(request)
        .await
        .expect("WebSocket connects");
    WebSocketCarrier(socket)
}

fn attach_frame(session: &str, id: &str, resume: u64) -> Envelope<Value> {
    let mut frame = Envelope::new(
        FrameType::Standard(StandardFrameType::SessionAttach),
        serde_json::json!({
            "agent_id": "demo",
            "mode": "observer",
            "resume_from_seq": resume
        }),
        1,
    );
    frame.id = raep_types::FrameId::new(id).expect("valid test id");
    frame.session_id = session.to_owned();
    frame
}

async fn receive(client: &mut Client<WebSocketCarrier>) -> raep_client::Processed {
    tokio::time::timeout(Duration::from_secs(5), client.receive())
        .await
        .expect("client receive did not stall")
        .expect("client receive succeeds")
        .expect("peer sends a frame")
}

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
    }
}

fn python_script() -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("independent_websocket.py")
}

async fn start_python_server() -> (ChildGuard, SocketAddr) {
    let child = Command::new("python3")
        .arg(python_script())
        .arg("server")
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("Python 3 is required for independent conformance");
    let mut child = ChildGuard(child);
    let stdout = child.0.stdout.take().expect("captured peer port");
    let line = tokio::task::spawn_blocking(move || {
        let mut line = String::new();
        BufReader::new(stdout)
            .read_line(&mut line)
            .expect("Python peer writes its bound port");
        line
    })
    .await
    .expect("read peer port task completes");
    let port = line
        .strip_prefix("READY ")
        .expect("independent peer is ready")
        .trim()
        .parse::<u16>()
        .expect("peer port is numeric");
    let address = SocketAddr::from(([127, 0, 0, 1], port));
    tokio::time::sleep(Duration::from_millis(30)).await;
    (child, address)
}

async fn wait_for_child(child: ChildGuard) {
    let status = tokio::time::timeout(
        Duration::from_secs(10),
        tokio::task::spawn_blocking(move || {
            let mut child = child;
            child.0.wait().expect("Python peer exits")
        }),
    )
    .await
    .expect("independent peer did not finish")
    .expect("peer wait task completes");
    assert!(status.success(), "independent peer exited with {status}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rust_client_and_python_client_interoperate_with_independent_python_server() {
    let (child, address) = start_python_server().await;
    let session_id = SessionId::new("session-1").expect("valid session id");
    let mut client = Client::connect(connect_carrier(address).await, &["execution".into()], 8)
        .await
        .expect("Rust client accepts the independent HELLO");
    assert!(client.handshake().has("execution"));

    let first_attach = attach_frame("session-1", "rust-attach-1", 0);
    let attach_id = client.send(first_attach).await.expect("send attach");
    let attached = receive(&mut client).await;
    assert_eq!(
        attached.frame.kind,
        FrameType::Standard(StandardFrameType::SessionAttached)
    );
    assert_eq!(
        attached.correlation,
        Correlated::Answer {
            request: attach_id.clone(),
            answer: attached.frame.id.clone()
        }
    );

    let event = receive(&mut client).await;
    assert_eq!(
        event.frame.kind,
        FrameType::Standard(StandardFrameType::UserInputAccepted)
    );
    assert_eq!(event.delivery, Delivery::Deliver { sequence: 1 });
    client
        .confirm_processed(&event)
        .expect("application confirms event");
    let ack_id = client
        .acknowledge_confirmed(&session_id, attach_id.as_str(), 2)
        .await
        .expect("send confirmed ACK")
        .expect("the event advances the ACK cursor");
    let ack_result = receive(&mut client).await;
    assert_eq!(
        ack_result.frame.kind,
        FrameType::Standard(StandardFrameType::OperationResult)
    );
    assert!(matches!(
        ack_result.correlation,
        Correlated::Answer { request, .. } if request == ack_id
    ));
    assert_eq!(ack_result.frame.payload["result"]["kind"], "acknowledged");
    assert!(
        tokio::time::timeout(Duration::from_secs(5), client.receive())
            .await
            .expect("disconnect is prompt")
            .expect("clean disconnect")
            .is_none()
    );

    let second_carrier = connect_carrier(address).await;
    let resumed_attachment = client
        .reconnect(
            second_carrier,
            &session_id,
            SessionAttach {
                agent_id: "demo".to_owned(),
                agent_override: None,
                create_if_missing: None,
                mode: Some(AttachMode::Controller),
                takeover: None,
                resume_from_seq: None,
                capabilities: None,
                client_info: None,
                options: None,
            },
            3,
        )
        .await
        .expect("reconnect from the confirmed cursor");
    let attached = receive(&mut client).await;
    assert_eq!(
        attached.frame.kind,
        FrameType::Standard(StandardFrameType::SessionAttached)
    );
    assert!(matches!(
        attached.correlation,
        Correlated::Answer { request, .. } if request == resumed_attachment
    ));
    let event = receive(&mut client).await;
    assert_eq!(event.delivery, Delivery::Deliver { sequence: 2 });
    client
        .confirm_processed(&event)
        .expect("confirm resumed event");
    client.shutdown().await.expect("client closes cleanly");

    let output = tokio::task::spawn_blocking(move || {
        Command::new("python3")
            .arg(python_script())
            .arg("client")
            .arg(format!("ws://{address}/raep/v1/ws"))
            .arg("alice")
            .output()
            .expect("Python client starts")
    })
    .await
    .expect("Python client task completes");
    assert!(
        output.status.success(),
        "Python client failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    wait_for_child(child).await;
}

#[derive(Clone)]
struct Authenticator;

impl raep_ports::Authenticator for Authenticator {
    type Error = raep_http::auth::AuthError;

    fn authenticate<'a>(
        &'a self,
        credential: &'a str,
    ) -> raep_ports::BoxFuture<'a, Result<raep_ports::Authentication, Self::Error>> {
        Box::pin(async move {
            if credential != "alice" {
                return Err(raep_http::auth::AuthError::Invalid);
            }
            Ok(raep_ports::Authentication {
                principal: raep_ports::Principal::new("alice", None, serde_json::json!({})),
                expires_at_millis: None,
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

#[derive(Clone)]
struct AllowAlice;

impl raep_ports::Authorizer for AllowAlice {
    type Error = std::convert::Infallible;

    fn authorize<'a>(
        &'a self,
        principal: &'a str,
        _scope: &'a raep_domain::Scope,
    ) -> raep_ports::BoxFuture<'a, Result<raep_ports::Authorization, Self::Error>> {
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

fn seeded_event(server: &raep_server::ErasedProtocolServer) {
    let handle = server.session("session-1").expect("seed session");
    let mut session = handle.lock();
    session
        .delivery_mut()
        .emit(
            "session-1",
            StandardFrameType::UserInputAccepted,
            serde_json::json!({
                "turn_id": "turn-1",
                "execution_id": "execution-1",
                "origin": {"kind": "user"},
                "content": [{"type": "text", "text": "cross-language replay"}],
                "position": 0
            }),
            1,
        )
        .expect("event sequence is valid");
    assert_eq!(session.delivery().high_water(), 1);
    assert_eq!(
        session
            .delivery()
            .replay_after(0)
            .expect("event remains replayable")
            .len(),
        1
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rust_and_python_clients_interoperate_with_rust_server_core_replay_profile() {
    let server = raep_server::ProtocolServer::without_runtime(raep_server::ServerConfig::default())
        .expect("valid server");
    seeded_event(&server);
    let state = raep_http::router::shared_state(server, AllowAlice, Authenticator, 8)
        .expect("valid carrier composition");
    let app = raep_http::router::router(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind Rust server");
    let address = listener.local_addr().expect("server address");
    let server_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let mut client = Client::connect(connect_carrier(address).await, &[], 8)
        .await
        .expect("Rust client connects to Rust server");
    let attach = attach_frame("session-1", "rust-client-attach", 0);
    client.send(attach).await.expect("send Rust attach");
    let response = receive(&mut client).await;
    assert_eq!(
        response.frame.kind,
        FrameType::Standard(StandardFrameType::SessionAttached)
    );
    let event = receive(&mut client).await;
    assert_eq!(
        event.frame.kind,
        FrameType::Standard(StandardFrameType::UserInputAccepted)
    );
    assert_eq!(event.delivery, Delivery::Deliver { sequence: 1 });
    client
        .confirm_processed(&event)
        .expect("confirm Rust server event");
    assert_eq!(client.pending(), 0);
    client.shutdown().await.expect("Rust client shutdown");

    let output = tokio::task::spawn_blocking(move || {
        Command::new("python3")
            .arg(python_script())
            .arg("client")
            .arg(format!("ws://{address}/raep/v1/ws"))
            .arg("alice")
            .output()
            .expect("Python client starts")
    })
    .await
    .expect("Python client task completes");
    server_task.abort();
    assert!(
        output.status.success(),
        "Python client failed against Rust server: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}
