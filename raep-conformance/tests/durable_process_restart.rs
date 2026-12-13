use futures_util::{SinkExt, StreamExt};
use raep_ports::{BoxFuture, ExecutionId, ExecutionObservation};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::TcpListener;

mod support;

const STAGE: &str = "RAEP_DURABLE_PROCESS_STAGE";
const DATABASE: &str = "RAEP_DURABLE_PROCESS_DATABASE";
const RUNTIME_FILE: &str = "RAEP_DURABLE_PROCESS_RUNTIME";
const TOKEN: &str = "durable-process-token";
static PROCESS_RESTART_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct RuntimeState {
    sessions: BTreeSet<String>,
    next_execution: u64,
    submit_count: u64,
    cancel_count: u64,
    executions: BTreeMap<String, String>,
    idempotent_submissions: BTreeMap<String, (String, String)>,
}

#[derive(Clone, Debug)]
struct FileRuntime {
    path: Arc<PathBuf>,
    state: Arc<Mutex<RuntimeState>>,
    recover_observations: bool,
}

impl FileRuntime {
    fn open(path: &Path, recover_observations: bool) -> Result<Self, String> {
        let state = if path.exists() {
            let bytes = std::fs::read(path).map_err(|error| error.to_string())?;
            serde_json::from_slice(&bytes).map_err(|error| error.to_string())?
        } else {
            RuntimeState::default()
        };
        Ok(Self {
            path: Arc::new(path.to_owned()),
            state: Arc::new(Mutex::new(state)),
            recover_observations,
        })
    }

    fn persist(&self, state: &RuntimeState) -> Result<(), String> {
        let bytes = serde_json::to_vec(state).map_err(|error| error.to_string())?;
        let temporary = self.path.with_extension("pending");
        use std::io::Write;
        let mut file = std::fs::File::create(&temporary).map_err(|error| error.to_string())?;
        file.write_all(&bytes).map_err(|error| error.to_string())?;
        file.sync_all().map_err(|error| error.to_string())?;
        std::fs::rename(temporary, self.path.as_ref()).map_err(|error| error.to_string())
    }

    fn runtime_error(message: impl Into<String>) -> raep_ports::RuntimeError {
        raep_ports::RuntimeError::Failed {
            message: message.into(),
            retryable: false,
        }
    }
}

impl raep_ports::SessionAccess for FileRuntime {
    type Error = raep_ports::RuntimeError;

    fn create<'a>(
        &'a self,
        _agent_id: &'a str,
        _idempotency_key: &'a str,
        _request_fingerprint: &'a str,
    ) -> BoxFuture<'a, Result<raep_domain::EntityId, Self::Error>> {
        Box::pin(async move {
            let mut state = self
                .state
                .lock()
                .map_err(|error| Self::runtime_error(error.to_string()))?;
            let next = state
                .sessions
                .len()
                .checked_add(1)
                .ok_or_else(|| Self::runtime_error("session id space exhausted"))?;
            let id = format!("session-{next}");
            state.sessions.insert(id.clone());
            self.persist(&state).map_err(Self::runtime_error)?;
            raep_domain::EntityId::new(id).map_err(|error| Self::runtime_error(error.to_string()))
        })
    }

    fn exists<'a>(
        &'a self,
        session: &'a raep_domain::EntityId,
    ) -> BoxFuture<'a, Result<bool, Self::Error>> {
        Box::pin(async move {
            let state = self
                .state
                .lock()
                .map_err(|error| Self::runtime_error(error.to_string()))?;
            Ok(state.sessions.contains(session.as_str()))
        })
    }

    fn close<'a>(
        &'a self,
        session: &'a raep_domain::EntityId,
        _purge: bool,
        _key: &'a raep_core::OperationKey,
        _fingerprint: &'a raep_core::Fingerprint,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async move {
            let mut state = self
                .state
                .lock()
                .map_err(|error| Self::runtime_error(error.to_string()))?;
            state.sessions.remove(session.as_str());
            self.persist(&state).map_err(Self::runtime_error)?;
            Ok(())
        })
    }
}

impl raep_ports::ExecutionControl for FileRuntime {
    type Error = raep_ports::RuntimeError;

    fn submit<'a>(
        &'a self,
        session: &'a raep_domain::EntityId,
        _input: raep_types::UserInput,
    ) -> BoxFuture<'a, Result<ExecutionId, Self::Error>> {
        Box::pin(async move {
            let mut state = self
                .state
                .lock()
                .map_err(|error| Self::runtime_error(error.to_string()))?;
            if !state.sessions.contains(session.as_str()) {
                return Err(raep_ports::RuntimeError::NotFound);
            }
            state.next_execution = state
                .next_execution
                .checked_add(1)
                .ok_or_else(|| Self::runtime_error("execution id space exhausted"))?;
            state.submit_count = state
                .submit_count
                .checked_add(1)
                .ok_or_else(|| Self::runtime_error("submit counter exhausted"))?;
            let execution = format!("execution-{}", state.next_execution);
            state
                .executions
                .insert(execution.clone(), session.as_str().to_owned());
            self.persist(&state).map_err(Self::runtime_error)?;
            ExecutionId::new(execution).map_err(|error| Self::runtime_error(error.to_string()))
        })
    }

    fn submit_idempotent<'a>(
        &'a self,
        session: &'a raep_domain::EntityId,
        _input: raep_types::UserInput,
        key: &'a raep_core::OperationKey,
        fingerprint: &'a raep_core::Fingerprint,
    ) -> BoxFuture<'a, Result<ExecutionId, Self::Error>> {
        Box::pin(async move {
            let mut state = self
                .state
                .lock()
                .map_err(|error| Self::runtime_error(error.to_string()))?;
            if !state.sessions.contains(session.as_str()) {
                return Err(raep_ports::RuntimeError::NotFound);
            }
            let identity = key.to_string();
            if let Some((stored_fingerprint, execution)) =
                state.idempotent_submissions.get(&identity)
            {
                if stored_fingerprint != fingerprint.as_str() {
                    return Err(raep_ports::RuntimeError::Conflict {
                        reason: "submission key reused with a different fingerprint".to_owned(),
                    });
                }
                return ExecutionId::new(execution.clone())
                    .map_err(|error| Self::runtime_error(error.to_string()));
            }
            state.next_execution = state
                .next_execution
                .checked_add(1)
                .ok_or_else(|| Self::runtime_error("execution id space exhausted"))?;
            state.submit_count = state
                .submit_count
                .checked_add(1)
                .ok_or_else(|| Self::runtime_error("submit counter exhausted"))?;
            let execution = format!("execution-{}", state.next_execution);
            state
                .executions
                .insert(execution.clone(), session.as_str().to_owned());
            state.idempotent_submissions.insert(
                identity,
                (fingerprint.as_str().to_owned(), execution.clone()),
            );
            self.persist(&state).map_err(Self::runtime_error)?;
            if std::env::var("RAEP_CRASH_AFTER_RUNTIME_ACCEPT").as_deref() == Ok("1") {
                std::process::exit(86);
            }
            ExecutionId::new(execution).map_err(|error| Self::runtime_error(error.to_string()))
        })
    }

    fn steer<'a>(
        &'a self,
        _execution: &'a ExecutionId,
        _input: raep_types::UserInput,
        _key: &'a raep_core::OperationKey,
        _fingerprint: &'a raep_core::Fingerprint,
    ) -> BoxFuture<'a, Result<raep_types::SteeringState, Self::Error>> {
        Box::pin(async { Err(raep_ports::RuntimeError::Unsupported) })
    }

    fn cancel<'a>(
        &'a self,
        execution: &'a ExecutionId,
        _request: raep_types::CancelTurn,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        let execution = execution.clone();
        Box::pin(async move {
            let mut state = self
                .state
                .lock()
                .map_err(|error| Self::runtime_error(error.to_string()))?;
            if !state.executions.contains_key(execution.as_str()) {
                return Err(raep_ports::RuntimeError::NotFound);
            }
            state.cancel_count = state
                .cancel_count
                .checked_add(1)
                .ok_or_else(|| Self::runtime_error("cancel counter exhausted"))?;
            self.persist(&state).map_err(Self::runtime_error)
        })
    }
}

impl raep_ports::ExecutionObservationPort for FileRuntime {
    type Error = raep_ports::RuntimeError;

    fn next<'a>(
        &'a self,
        execution: &'a ExecutionId,
        after_cursor: u64,
    ) -> raep_ports::ExecutionObservationFuture<'a, Self::Error> {
        let recover = self.recover_observations;
        let execution = execution.clone();
        Box::pin(async move {
            if !recover {
                return std::future::pending().await;
            }
            loop {
                let ready = {
                    let state = self
                        .state
                        .lock()
                        .map_err(|error| Self::runtime_error(error.to_string()))?;
                    if !state.executions.contains_key(execution.as_str()) {
                        return Err(raep_ports::RuntimeError::NotFound);
                    }
                    state.cancel_count > 0
                };
                if ready {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            if after_cursor >= 1 {
                return Ok(None);
            }
            Ok(Some((
                1,
                ExecutionObservation::Settled(raep_types::ExecutionOutcome::Completed {
                    stop_reason: Some("recovered after operating system restart".to_owned()),
                }),
            )))
        })
    }
}

#[derive(Clone)]
struct ProcessAuthenticator;

impl raep_ports::Authenticator for ProcessAuthenticator {
    type Error = raep_http::auth::AuthError;

    fn authenticate<'a>(
        &'a self,
        credential: &'a str,
    ) -> BoxFuture<'a, Result<raep_ports::Authentication, Self::Error>> {
        Box::pin(async move {
            if credential != TOKEN {
                return Err(raep_http::auth::AuthError::Invalid);
            }
            Ok(raep_ports::Authentication {
                principal: raep_ports::Principal::new("process-user", None, json!({})),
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
struct ProcessAuthorizer;

impl raep_ports::Authorizer for ProcessAuthorizer {
    type Error = std::convert::Infallible;

    fn authorize<'a>(
        &'a self,
        _principal: &'a str,
        _scope: &'a raep_domain::Scope,
    ) -> BoxFuture<'a, Result<raep_ports::Authorization, Self::Error>> {
        Box::pin(async { Ok(raep_ports::Authorization::Allowed) })
    }
}

async fn serve_process(
    database: &Path,
    runtime: FileRuntime,
) -> (
    std::net::SocketAddr,
    tokio::task::JoinHandle<()>,
    Arc<support::DurableFixture>,
) {
    let store =
        Arc::new(support::DurableFixture::open(database).expect("open file journal fixture"));
    let capabilities = raep_server::runtime::RuntimeCapabilities::<
        FileRuntime,
        FileRuntime,
        FileRuntime,
        raep_server::runtime::Absent,
        raep_server::runtime::Absent,
        raep_server::runtime::Absent,
    >::shared(
        Some(runtime.clone()),
        Some(runtime.clone()),
        Some(runtime),
        None,
        None,
        None,
        None,
    );
    let server = raep_server::ProtocolServer::with_runtime(
        raep_server::ServerConfig::default(),
        capabilities,
    )
    .expect("valid protocol server")
    .with_durable_journal(store.clone());
    let state = raep_http::shared_state(server, ProcessAuthorizer, ProcessAuthenticator, 32)
        .expect("valid carrier state");
    let app = raep_http::router(state);
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind socket");
    let address = listener.local_addr().expect("bound address");
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (address, task, store)
}

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn connect(address: std::net::SocketAddr) -> Socket {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let mut request = format!("ws://{address}/raep/v1/ws")
        .into_client_request()
        .expect("request");
    request.headers_mut().insert(
        "Sec-WebSocket-Protocol",
        "raep.v1".parse().expect("protocol"),
    );
    request.headers_mut().insert(
        "Authorization",
        format!("Bearer {TOKEN}").parse().expect("authorization"),
    );
    tokio_tungstenite::connect_async(request)
        .await
        .expect("WebSocket upgrade")
        .0
}

#[track_caller]
fn receive(socket: &mut Socket) -> impl std::future::Future<Output = Value> + '_ {
    let caller = std::panic::Location::caller();
    async move {
        let message = tokio::time::timeout(Duration::from_secs(20), socket.next())
            .await
            .unwrap_or_else(|_| panic!("frame deadline at {caller}"))
            .expect("server frame")
            .expect("valid WebSocket frame");
        match message {
            tokio_tungstenite::tungstenite::Message::Text(text) => {
                serde_json::from_str(&text).expect("JSON frame")
            }
            other => panic!("expected text envelope, got {other:?}"),
        }
    }
}

async fn send(socket: &mut Socket, value: Value) {
    socket
        .send(tokio_tungstenite::tungstenite::Message::Text(
            serde_json::to_string(&value).expect("encode frame").into(),
        ))
        .await
        .expect("send frame");
}

fn frame(kind: &str, id: &str, payload: Value) -> Value {
    json!({
        "version": "1.0",
        "id": id,
        "type": kind,
        "session_id": "session-1",
        "turn_id": "turn-durable",
        "payload": payload,
        "timestamp": 1
    })
}

async fn close_store(store: Arc<support::DurableFixture>) {
    for _ in 0..100 {
        if Arc::strong_count(&store) == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    drop(Arc::try_unwrap(store).expect("all server tasks release file fixture"));
}

async fn run_seed_process(database: &Path, runtime_path: &Path) {
    let runtime = FileRuntime::open(runtime_path, false).expect("open runtime fixture");
    {
        let mut state = runtime.state.lock().expect("runtime mutex");
        state.sessions.insert("session-1".to_owned());
        runtime
            .persist(&state)
            .expect("persist initial runtime session");
    }
    let (address, server, store) = serve_process(database, runtime).await;
    let mut client = connect(address).await;
    assert_eq!(receive(&mut client).await["type"], "HELLO");
    send(
        &mut client,
        frame(
            "SESSION_ATTACH",
            "process-attach",
            json!({"agent_id": "demo", "mode": "controller"}),
        ),
    )
    .await;
    loop {
        let response = receive(&mut client).await;
        if response["type"] == "ERROR" && response["ref"] == "process-attach" {
            panic!("seed process attach failed: {}", response["payload"]);
        }
        if response["type"] == "SESSION_ATTACHED" && response["ref"] == "process-attach" {
            break;
        }
    }
    send(
        &mut client,
        frame(
            "USER_INPUT",
            "durable-input",
            json!({"prompt": "survive process termination"}),
        ),
    )
    .await;
    let mut accepted = None;
    let mut receipt = None;
    while accepted.is_none() || receipt.is_none() {
        let response = receive(&mut client).await;
        assert_ne!(response["type"], "ERROR", "input failed: {}", response);
        if response["type"] == "USER_INPUT_ACCEPTED" {
            accepted = response["seq"].as_u64();
        } else if response["type"] == "OPERATION_RESULT" && response["ref"] == "durable-input" {
            receipt = response["payload"]["result"]["execution_id"]
                .as_str()
                .map(str::to_owned);
            assert!(
                receipt.is_some(),
                "input result has no execution id: {response}"
            );
        }
    }
    assert_eq!(accepted, Some(1));
    assert_eq!(receipt.as_deref(), Some("execution-1"));
    client
        .send(tokio_tungstenite::tungstenite::Message::Close(None))
        .await
        .expect("close first process connection");
    drop(client);
    server.abort();
    let _ = server.await;
    close_store(store).await;
}

async fn run_recovery_process(database: &Path, runtime_path: &Path) {
    let runtime = FileRuntime::open(runtime_path, true).expect("restore runtime state");
    let (address, server, store) = serve_process(database, runtime.clone()).await;
    let mut client = connect(address).await;
    assert_eq!(receive(&mut client).await["type"], "HELLO");
    send(
        &mut client,
        frame(
            "SESSION_ATTACH",
            "process-resume",
            json!({"agent_id": "demo", "mode": "controller", "resume_from_seq": 0}),
        ),
    )
    .await;
    let attached = loop {
        let response = receive(&mut client).await;
        if response["type"] == "ERROR" && response["ref"] == "process-resume" {
            panic!("recovery process attach failed: {}", response["payload"]);
        }
        if response["type"] == "SESSION_ATTACHED" && response["ref"] == "process-resume" {
            break response;
        }
    };
    assert_eq!(attached["payload"]["last_seq"], 1);
    let accepted = receive(&mut client).await;
    assert_eq!(accepted["type"], "USER_INPUT_ACCEPTED");
    assert_eq!(accepted["seq"], 1);
    send(
        &mut client,
        frame(
            "CANCEL_TURN",
            "durable-cancel",
            json!({"reason": "cancel after process restart"}),
        ),
    )
    .await;
    let mut terminal_before_result = None;
    let cancellation = loop {
        let response = receive(&mut client).await;
        if response["type"] == "OPERATION_RESULT" && response["ref"] == "durable-cancel" {
            break response;
        }
        if response["type"] == "EXECUTION_OBSERVATION" {
            terminal_before_result = Some(response);
        }
    };
    assert_eq!(
        cancellation["payload"]["result"]["kind"],
        "cancellation_requested"
    );
    assert_eq!(
        cancellation["payload"]["result"]["execution_id"],
        "execution-1"
    );
    let terminal = match terminal_before_result {
        Some(terminal) => terminal,
        None => loop {
            let response = receive(&mut client).await;
            assert_ne!(
                response["type"], "ERROR",
                "terminal recovery failed: {response}"
            );
            if response["type"] == "EXECUTION_OBSERVATION" {
                break response;
            }
        },
    };
    assert_eq!(terminal["seq"], 2);
    assert_eq!(terminal["payload"]["execution_id"], "execution-1");
    assert_eq!(terminal["payload"]["turn_id"], "turn-durable");
    assert_eq!(terminal["payload"]["observation"]["kind"], "settled");

    send(
        &mut client,
        frame(
            "USER_INPUT",
            "durable-input",
            json!({"prompt": "survive process termination"}),
        ),
    )
    .await;
    let replay = loop {
        let response = receive(&mut client).await;
        if response["type"] == "OPERATION_RESULT" && response["ref"] == "durable-input" {
            break response;
        }
    };
    assert_eq!(replay["payload"]["replayed"], true);
    assert_eq!(replay["payload"]["result"]["execution_id"], "execution-1");
    assert_eq!(runtime.state.lock().expect("runtime mutex").submit_count, 1);

    send(
        &mut client,
        frame("ACK", "durable-ack", json!({"last_seq": 2})),
    )
    .await;
    loop {
        let response = receive(&mut client).await;
        if response["type"] == "OPERATION_RESULT" && response["ref"] == "durable-ack" {
            break;
        }
    }
    client
        .send(tokio_tungstenite::tungstenite::Message::Close(None))
        .await
        .expect("close recovered connection");
    drop(client);
    server.abort();
    let _ = server.await;
    close_store(store).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_process_child() {
    let Ok(stage) = std::env::var(STAGE) else {
        return;
    };
    let database = PathBuf::from(std::env::var(DATABASE).expect("database path"));
    let runtime = PathBuf::from(std::env::var(RUNTIME_FILE).expect("runtime state path"));
    match stage.as_str() {
        "seed" => run_seed_process(&database, &runtime).await,
        "crash-window" => run_seed_process(&database, &runtime).await,
        "recover" => run_recovery_process(&database, &runtime).await,
        other => panic!("unknown process stage {other}"),
    }
}

#[test]
fn a_new_operating_system_process_replays_and_reconciles_durable_work() {
    let _process_test_guard = PROCESS_RESTART_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("workspace root")
        .join("target")
        .join(format!("raep-process-restart-{nonce}"));
    std::fs::create_dir_all(&root).expect("create test directory");
    let database = root.join("journal.json");
    let runtime = root.join("runtime.json");
    let binary = std::env::current_exe().expect("integration test executable");
    for stage in ["seed", "recover"] {
        if stage == "recover" {
            std::thread::sleep(Duration::from_millis(5_100));
        }
        let result = std::process::Command::new(&binary)
            .args(["--exact", "durable_process_child", "--nocapture"])
            .env(STAGE, stage)
            .env(DATABASE, &database)
            .env(RUNTIME_FILE, &runtime)
            .output()
            .expect("start isolated process");
        assert!(
            result.status.success(),
            "process stage {stage} failed: {}\n{}",
            String::from_utf8_lossy(&result.stdout),
            String::from_utf8_lossy(&result.stderr)
        );
    }
    std::fs::remove_dir_all(root).expect("remove test artifacts");
}

#[test]
fn restart_recovers_runtime_acceptance_before_the_accepted_event_was_journaled() {
    let _process_test_guard = PROCESS_RESTART_TEST_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("workspace root")
        .join("target")
        .join(format!("raep-process-crash-window-{nonce}"));
    std::fs::create_dir_all(&root).expect("create test directory");
    let database = root.join("journal.json");
    let runtime = root.join("runtime.json");
    let binary = std::env::current_exe().expect("integration test executable");
    let crashed = std::process::Command::new(&binary)
        .args(["--exact", "durable_process_child", "--nocapture"])
        .env(STAGE, "crash-window")
        .env(DATABASE, &database)
        .env(RUNTIME_FILE, &runtime)
        .env("RAEP_CRASH_AFTER_RUNTIME_ACCEPT", "1")
        .output()
        .expect("start crash-window process");
    assert_eq!(
        crashed.status.code(),
        Some(86),
        "child did not terminate at the requested runtime acceptance point:\n{}\n{}",
        String::from_utf8_lossy(&crashed.stdout),
        String::from_utf8_lossy(&crashed.stderr)
    );
    std::thread::sleep(Duration::from_millis(5_100));
    let recovered = std::process::Command::new(&binary)
        .args(["--exact", "durable_process_child", "--nocapture"])
        .env(STAGE, "recover")
        .env(DATABASE, &database)
        .env(RUNTIME_FILE, &runtime)
        .output()
        .expect("start recovery process");
    assert!(
        recovered.status.success(),
        "crash-window recovery failed:\n{}\n{}",
        String::from_utf8_lossy(&recovered.stdout),
        String::from_utf8_lossy(&recovered.stderr)
    );
    std::fs::remove_dir_all(root).expect("remove test artifacts");
}
