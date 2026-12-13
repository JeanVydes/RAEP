//! Cross-language WebSocket interoperability for the declared core profile.
//!
//! The Python peer is a separate standard-library implementation. Both Rust
//! and Python clients exercise it, and both clients exercise the Rust server.

use futures_util::{SinkExt, StreamExt};
use raep_client::{Carrier, Client, Processed};
use raep_conformance::reference_runtime::{operations, ReferenceRuntime};
use raep_types::{
    AttachMode, AttachRequest, ClientId, DiscoverRequest, Envelope, Event, ExecutionLifecycle,
    ExecutionObservation, Frame, FrameId, InvocationId, Negotiate, Request, Response, SessionId,
    SessionTarget,
};
#[path = "support/auth.rs"]
mod auth;
use auth::{AllowAlice, Authenticator, TOKEN};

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

    async fn send(&mut self, envelope: Frame) -> Result<(), Self::Error> {
        let text =
            serde_json::to_string(&envelope).map_err(|error| CarrierError(error.to_string()))?;
        self.0
            .send(Message::Text(text.into()))
            .await
            .map_err(|error| CarrierError(error.to_string()))
    }
    async fn recv(&mut self) -> Result<Option<Frame>, Self::Error> {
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
    async fn shutdown(&mut self) -> Result<(), Self::Error> {
        self.0
            .send(Message::Close(None))
            .await
            .map_err(|error| CarrierError(error.to_string()))
    }
}

async fn connect_carrier(address: SocketAddr) -> WebSocketCarrier {
    let mut request = format!("ws://{address}/raep/v2/ws")
        .into_client_request()
        .expect("valid test WebSocket URL");
    request
        .headers_mut()
        .insert("Sec-WebSocket-Protocol", "raep.v2".parse().expect("header"));
    request
        .headers_mut()
        .insert("Authorization", "Bearer alice".parse().expect("header"));
    let (socket, response) = tokio_tungstenite::connect_async(request)
        .await
        .expect("WebSocket connects");
    assert_eq!(response.headers()["Sec-WebSocket-Protocol"], "raep.v2");
    WebSocketCarrier(socket)
}

type Connection = Client<WebSocketCarrier>;

async fn connect(address: SocketAddr) -> Connection {
    let offer = Negotiate {
        client: ClientId::new("rust").unwrap(),
        capabilities: Vec::new(),
    };
    Client::connect(connect_carrier(address).await, offer, 8)
        .await
        .unwrap()
}

async fn receive(client: &mut Connection) -> Processed {
    tokio::time::timeout(Duration::from_secs(5), client.receive())
        .await
        .expect("receive stalled")
        .expect("valid frame")
        .expect("connection still open")
}

fn request(message: Request) -> Envelope<Request> {
    Envelope::new(FrameId::generate(), 1, (), message)
}

async fn response(client: &mut Connection, id: FrameId) -> Response {
    let Frame::Response(envelope) = receive(client).await.frame else {
        panic!("expected response")
    };
    assert_eq!(envelope.header.metadata.request, id);
    envelope.message
}

fn attach(target: SessionTarget) -> AttachRequest {
    AttachRequest {
        target,
        mode: AttachMode::Controller,
        invocation: InvocationId::generate(),
        after: None,
    }
}

async fn confirm_phase(client: &mut Connection, sequence: u64, phase: ExecutionLifecycle) {
    let received = receive(client).await;
    let Frame::Event(envelope) = &received.frame else {
        panic!("expected event")
    };
    assert_eq!(envelope.header.metadata.position.sequence.get(), sequence);
    assert_eq!(
        envelope.header.metadata.position.stream.as_str(),
        "stream-1"
    );
    assert_eq!(envelope.header.metadata.session.as_str(), "session-1");
    let Event::Execution(body) = &envelope.message else {
        panic!("expected execution")
    };
    assert_eq!(body.execution_id.as_str(), "execution-1");
    assert_eq!(body.observation, ExecutionObservation::Lifecycle(phase));
    client.confirm_processed(&received).unwrap();
    assert!(client.acknowledge_confirmed(2).await.unwrap().is_some());
}

struct ChildGuard(Child);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn peer(mode: &str) -> Command {
    let mut command = Command::new("python3");
    command
        .arg("-B")
        .arg(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/independent_websocket.py"),
        )
        .arg(mode);
    command
}

async fn start_python_server() -> (ChildGuard, SocketAddr) {
    let mut child = ChildGuard(peer("server").stdout(Stdio::piped()).spawn().unwrap());
    let stdout = child.0.stdout.take().unwrap();
    let port = tokio::time::timeout(
        Duration::from_secs(10),
        tokio::task::spawn_blocking(move || {
            let mut line = String::new();
            BufReader::new(stdout).read_line(&mut line).unwrap();
            line.strip_prefix("READY ")
                .unwrap()
                .trim()
                .parse::<u16>()
                .unwrap()
        }),
    )
    .await
    .unwrap()
    .unwrap();
    (child, SocketAddr::from(([127, 0, 0, 1], port)))
}

async fn finish(mut child: ChildGuard) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                assert!(status.success(), "Python peer exited with {status}");
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Python peer did not exit");
}

async fn python_client(address: SocketAddr, mode: &str) {
    let child = peer(mode)
        .arg(format!("ws://{address}/raep/v2/ws"))
        .arg(TOKEN)
        .spawn()
        .expect("Python client starts");
    finish(ChildGuard(child)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rust_client_and_python_client_interoperate_with_independent_python_server() {
    let (child, address) = start_python_server().await;
    let mut client = connect(address).await;
    let target = SessionTarget::Existing(SessionId::new("session-1").unwrap());
    let first = client
        .send(request(Request::Attach(attach(target.clone()))))
        .await
        .unwrap();
    let Response::Attached(binding) = response(&mut client, first).await else {
        panic!("first attach failed")
    };
    confirm_phase(&mut client, 1, ExecutionLifecycle::Admitted).await;
    assert!(client.receive().await.unwrap().is_none());
    let second = client
        .reconnect(connect_carrier(address).await, attach(target), 3)
        .await
        .unwrap();
    let Response::Attached(resumed) = response(&mut client, second).await else {
        panic!("reattach failed")
    };
    assert_ne!(binding.attachment, resumed.attachment);
    assert_eq!(binding.session, resumed.session);
    assert_eq!(binding.stream, resumed.stream);
    confirm_phase(&mut client, 2, ExecutionLifecycle::Active).await;
    client.shutdown().await.unwrap();
    python_client(address, "client").await;
    finish(child).await;
}

async fn rust_client(address: SocketAddr) {
    let mut client = connect(address).await;
    let discover = client
        .send(request(Request::Discover(DiscoverRequest {})))
        .await
        .unwrap();
    let Response::Discovery(catalog) = response(&mut client, discover).await else {
        panic!("discovery failed")
    };
    let agent = catalog
        .agents
        .iter()
        .find(|agent| agent.id.as_str() == "demo")
        .unwrap();
    let target = SessionTarget::Create(agent.id.clone());
    let id = client
        .send(request(Request::Attach(attach(target))))
        .await
        .unwrap();
    let Response::Attached(binding) = response(&mut client, id).await else {
        panic!("attach failed")
    };
    assert_eq!(binding.high_water, None);
    client.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rust_and_python_clients_interoperate_with_rust_server_core_replay_profile() {
    let host = ReferenceRuntime::interactive();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis();
    host.advance_to(i64::try_from(now).unwrap());
    let runtime = host.bind_operations(operations::registry(host.clone()).unwrap());
    let server =
        raep_server::ProtocolServer::with_runtime(raep_server::ServerConfig::default(), runtime);
    let state = raep_http::shared_state(server, AllowAlice, Authenticator, 32).unwrap();
    let app = raep_http::router(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    tasks.spawn(async move { axum::serve(listener, app).await.unwrap() });
    rust_client(address).await;
    python_client(address, "exercise").await;
    assert_eq!(host.session_count(), 2);
    assert_eq!(
        host.execution_count(),
        3,
        "retransmissions must not start fresh executions"
    );
    tasks.shutdown().await;
}
