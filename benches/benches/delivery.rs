//! Protocol and backend-neutral journal port measurements.
//!
//! The durable port workloads use `raep-memory` as a reproducible reference.
//! They measure RAEP's serialization, journal-call and observer behavior, not
//! an external host's storage latency.

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion};
use futures_util::{SinkExt, StreamExt};
use raep_client::{Carrier, Client, Correlated, Delivery, StreamTracker};
use raep_core::{ReplayWindow, Sequencer};
use raep_memory::MemoryJournal;
use raep_ports::{
    Authenticator, Authorizer, BoxFuture, DurableSessionJournal, ExecutionControl, ExecutionId,
    ExecutionObservationFuture, ExecutionObservationPort, JournalEntry, Principal, RuntimeError,
};
use raep_server::admission::AdmissionPipeline;
use raep_server::delivery::SessionDelivery;
use raep_server::runtime::{Absent, RuntimeCapabilities};
use raep_server::{CarrierProtocolServer, ProtocolServer, ServerConfig};
use raep_types::{
    CancelTurn, Envelope, ExecutionObservation, ExecutionOutcome, FrameType, SessionId,
    StandardFrameType, UserInput,
};
use serde_json::json;
use std::future::Future;
use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;
use tokio::sync::oneshot;
use tokio_tungstenite::{tungstenite::Message, WebSocketStream};

fn frame(sequence: Option<u64>) -> Envelope<serde_json::Value> {
    let mut frame = Envelope::new(
        FrameType::Standard(StandardFrameType::SessionState),
        json!({"status": "ACTIVE"}),
        0,
    );
    frame.seq = sequence;
    frame
}

fn sequencing(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("sequencing");
    for size in [1_000u64, 10_000, 100_000] {
        group.bench_with_input(BenchmarkId::from_parameter(size), &size, |bencher, size| {
            bencher.iter(|| {
                let mut sequencer = Sequencer::default();
                for _ in 0..*size {
                    black_box(sequencer.allocate().expect("in range"));
                }
            });
        });
    }
    group.finish();
}

fn publication(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("publication");
    for size in [100usize, 1_000, 10_000] {
        group.bench_with_input(BenchmarkId::from_parameter(size), &size, |bencher, size| {
            bencher.iter(|| {
                let mut delivery = SessionDelivery::new(*size, 4, 0).expect("valid");
                for _ in 0..*size {
                    black_box(
                        delivery
                            .emit("s", StandardFrameType::SessionState, json!({}), 0)
                            .expect("in range"),
                    );
                }
            });
        });
    }
    group.finish();
}

fn replay(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("replay");
    for size in [100usize, 1_000, 10_000] {
        let mut window = ReplayWindow::new(size).expect("valid");
        for sequence in 1..=size as u64 {
            window
                .append(sequence, frame(Some(sequence)))
                .expect("contiguous");
        }
        group.bench_with_input(BenchmarkId::from_parameter(size), &size, |bencher, _| {
            bencher.iter(|| black_box(window.replay_after(0).expect("in window")));
        });
    }
    group.finish();
}

fn admission(criterion: &mut Criterion) {
    let mut pipeline = AdmissionPipeline::new(1024).expect("valid");
    let mut duplicate = frame(None);
    duplicate.session_id = "session-1".to_owned();
    let _ = pipeline
        .admit(&duplicate, "principal", "session-1")
        .expect("admitted");
    criterion.bench_function("admission/duplicate", |bencher| {
        bencher.iter(|| black_box(pipeline.admit(&duplicate, "principal", "session-1")));
    });

    let mut conflict = duplicate.clone();
    conflict.payload = json!({"status": "CLOSED"});
    criterion.bench_function("admission/conflict", |bencher| {
        bencher.iter(|| black_box(pipeline.admit(&conflict, "principal", "session-1")));
    });
}

fn client_delivery(criterion: &mut Criterion) {
    let mut tracker = StreamTracker::new(0, 2048).expect("valid");
    let mut sequence = 0u64;
    criterion.bench_function("client/deliver", |bencher| {
        bencher.iter(|| {
            sequence += 1;
            let generation = tracker.generation();
            black_box(
                tracker
                    .accept(&frame(Some(sequence)), generation)
                    .expect("contiguous"),
            );
        });
    });
}

fn journal_entry(session: &str, sequence: u64) -> JournalEntry {
    let mut envelope = frame(Some(sequence));
    envelope.session_id = session.to_owned();
    JournalEntry {
        session: session.to_owned(),
        sequence,
        envelope: serde_json::to_value(envelope).expect("frame encodes"),
        operation_principal: None,
    }
}

async fn publish_to_waiting_observers(
    handle: raep_server::SessionHandle,
    session_id: String,
    cursor: u64,
    revision: u64,
    observers: usize,
) -> (usize, usize) {
    let mut tasks = tokio::task::JoinSet::new();
    let mut ready = Vec::with_capacity(observers);
    for _ in 0..observers {
        let handle = handle.clone();
        let (ready_sender, ready_receiver) = oneshot::channel();
        ready.push(ready_receiver);
        tasks.spawn(async move {
            let mut waiting = Box::pin(handle.wait_for_events_after(cursor, 1, 4 * 1024 * 1024));
            std::future::poll_fn(|context| match waiting.as_mut().poll(context) {
                Poll::Pending => Poll::Ready(()),
                Poll::Ready(result) => panic!("observer unexpectedly found old events: {result:?}"),
            })
            .await;
            let _ = ready_sender.send(());
            waiting.await.expect("observer receives publication")
        });
    }
    for receiver in ready {
        receiver.await.expect("observer armed before publication");
    }
    let published = handle
        .publish_event(
            &session_id,
            StandardFrameType::SessionState,
            json!({"status": "ACTIVE", "revision": revision}),
            None,
            None,
            i64::try_from(revision).unwrap_or(i64::MAX),
        )
        .await
        .expect("integrated reference-port publication");
    assert_eq!(published.seq, Some(cursor + 1));
    let mut delivered = 0usize;
    while let Some(result) = tasks.join_next().await {
        delivered += result.expect("observer task").len();
    }
    (delivered, observers)
}

fn durable_journal_delivery(criterion: &mut Criterion) {
    let size = NonZeroUsize::new(20_000).expect("nonzero");
    let journal = Arc::new(MemoryJournal::with_limits(size, size));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("benchmark runtime");

    let replay_session = "replay-5000";
    let replay_token = runtime.block_on(async {
        let lease = journal
            .acquire(replay_session, "benchmark-seed", 3_600_000)
            .await
            .expect("replay lease");
        for sequence in 1..=5_000u64 {
            journal
                .append(journal_entry(replay_session, sequence), lease.fencing_token)
                .await
                .expect("seed reference-port journal");
        }
        lease.fencing_token
    });

    let (live_server, live_handles) = runtime.block_on(async {
        let server = ProtocolServer::without_runtime(ServerConfig::default())
            .expect("protocol server")
            .with_durable_journal(journal.clone());
        let mut handles = Vec::new();
        for observers in [1usize, 4, 16] {
            let session_id = format!("live-{observers}");
            server.session(&session_id).expect("create live session");
            let handle = server
                .open_session(&session_id)
                .await
                .expect("recover production server session");
            handles.push((session_id, handle));
        }
        (server, handles)
    });

    let mut group = criterion.benchmark_group("durable_session_journal_reference");
    group.sample_size(10);
    group.warm_up_time(Duration::from_millis(100));
    group.measurement_time(Duration::from_secs(1));
    group.bench_function("serialization/encode_5000", |bencher| {
        bencher.iter(|| {
            let bytes = (1..=5_000u64)
                .map(|sequence| {
                    serde_json::to_vec(&journal_entry("serialization", sequence).envelope)
                        .expect("encode")
                })
                .map(|encoded| encoded.len())
                .sum::<usize>();
            black_box(bytes)
        });
    });
    group.bench_function("serialization/decode_5000", |bencher| {
        let encoded = (1..=5_000u64)
            .map(|sequence| {
                serde_json::to_vec(&journal_entry("serialization", sequence).envelope)
                    .expect("encode")
            })
            .collect::<Vec<_>>();
        bencher.iter(|| {
            let decoded = encoded
                .iter()
                .map(|bytes| serde_json::from_slice::<serde_json::Value>(bytes).expect("decode"))
                .collect::<Vec<_>>();
            black_box(decoded.len())
        });
    });
    for observers in [1usize, 4, 16] {
        let journal = journal.clone();
        group.bench_function(
            format!("cold_recovery_5000/observers_{observers}"),
            |bencher| {
                let mut measured = (0usize, 0usize);
                bencher.iter(|| {
                    let rows = runtime.block_on(async {
                        let mut tasks = tokio::task::JoinSet::new();
                        for _ in 0..observers {
                            let journal = journal.clone();
                            tasks.spawn(async move {
                                journal
                                    .recover(
                                        replay_session,
                                        5_000,
                                        8 * 1024 * 1024,
                                        20_000,
                                        replay_token,
                                    )
                                    .await
                                    .expect("bounded recovery")
                                    .entries
                                    .len()
                            });
                        }
                        let mut rows = 0;
                        while let Some(result) = tasks.join_next().await {
                            rows += result.expect("observer recovery");
                        }
                        rows
                    });
                    measured.0 += rows;
                    measured.1 += observers;
                    black_box(rows)
                });
                eprintln!(
                    "reference recovery observers={observers}: scanned rows={}, recovery calls={}",
                    measured.0, measured.1
                );
            },
        );
    }

    for session_count in [1usize, 8, 32] {
        for observers in [1usize, 4, 16] {
            let sessions = (0..session_count)
                .map(|index| format!("mixed-{session_count}-{observers}-{index}"))
                .collect::<Vec<_>>();
            let tokens = runtime.block_on(async {
                let mut tokens = Vec::with_capacity(session_count);
                for session in &sessions {
                    tokens.push(
                        journal
                            .acquire(session, "benchmark-mixed", 3_600_000)
                            .await
                            .expect("lease")
                            .fencing_token,
                    );
                }
                tokens
            });
            let mut sequences = vec![0u64; session_count];
            group.bench_function(format!("mixed_rates_4_writes/sessions_{session_count}/observers_{observers}"), |bencher| {
                let mut measured = (0usize, 0usize, 0usize);
                bencher.iter(|| {
                    let counts = runtime.block_on(async {
                        for operation in 0..4usize {
                            let session_index = if session_count == 1 || operation % 2 == 0 { 0 } else { 1 + operation % (session_count - 1) };
                            sequences[session_index] += 1;
                            journal.append(journal_entry(&sessions[session_index], sequences[session_index]), tokens[session_index]).await.expect("mixed-rate append");
                        }
                        let mut rows = 0usize;
                        for observer in 0..observers {
                            let primary = observer % session_count;
                            let recovery = journal.recover(&sessions[primary], 256, 4 * 1024 * 1024, 20_000, tokens[primary]).await.expect("observer recovery");
                            rows += recovery.entries.len();
                        }
                        (4usize, rows, observers)
                    });
                    measured.0 += counts.0;
                    measured.1 += counts.1;
                    measured.2 += counts.2;
                    black_box(counts)
                });
                eprintln!("mixed reference workload sessions={session_count} observers={observers}: writes={}, scanned rows={}, recovery calls={}", measured.0, measured.1, measured.2);
            });
        }
    }

    for (observers, (session_id, handle)) in [1usize, 4, 16].into_iter().zip(live_handles.iter()) {
        let mut revision = 0u64;
        group.bench_function(
            format!("integrated_live_wake/observers_{observers}"),
            |bencher| {
                let mut deliveries = 0usize;
                bencher.iter(|| {
                    revision += 1;
                    let counts = runtime.block_on(publish_to_waiting_observers(
                        handle.clone(),
                        session_id.clone(),
                        revision - 1,
                        revision,
                        observers,
                    ));
                    deliveries += counts.0;
                    black_box(counts)
                });
                eprintln!(
                    "integrated reference-port observers={observers}: deliveries={deliveries}"
                );
            },
        );
    }
    group.finish();
    drop(live_handles);
    drop(live_server);
}

#[derive(Debug)]
struct WebSocketBenchError(String);

impl std::fmt::Display for WebSocketBenchError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for WebSocketBenchError {}

struct WebSocketBenchCarrier(
    WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
);

impl Carrier for WebSocketBenchCarrier {
    type Error = WebSocketBenchError;

    #[allow(clippy::manual_async_fn)]
    fn send<'a>(
        &'a mut self,
        envelope: Envelope<serde_json::Value>,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'a {
        async move {
            let text = serde_json::to_string(&envelope)
                .map_err(|error| WebSocketBenchError(error.to_string()))?;
            self.0
                .send(Message::Text(text.into()))
                .await
                .map_err(|error| WebSocketBenchError(error.to_string()))
        }
    }

    #[allow(clippy::manual_async_fn)]
    fn recv(
        &mut self,
    ) -> impl Future<Output = Result<Option<Envelope<serde_json::Value>>, Self::Error>> + Send {
        async move {
            loop {
                match self.0.next().await {
                    Some(Ok(Message::Text(text))) => {
                        let frame = serde_json::from_str(text.as_str())
                            .map_err(|error| WebSocketBenchError(error.to_string()))?;
                        return Ok(Some(frame));
                    }
                    Some(Ok(Message::Close(_))) | None => return Ok(None),
                    Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => continue,
                    Some(Ok(Message::Binary(_))) => {
                        return Err(WebSocketBenchError("unexpected binary message".to_owned()))
                    }
                    Some(Err(error)) => return Err(WebSocketBenchError(error.to_string())),
                }
            }
        }
    }

    #[allow(clippy::manual_async_fn)]
    fn shutdown(&mut self) -> impl Future<Output = Result<(), Self::Error>> + Send {
        async move {
            self.0
                .send(Message::Close(None))
                .await
                .map_err(|error| WebSocketBenchError(error.to_string()))
        }
    }
}

#[derive(Clone)]
struct BenchmarkExecution;

impl ExecutionControl for BenchmarkExecution {
    type Error = RuntimeError;

    fn submit<'a>(
        &'a self,
        _session: &'a raep_domain::EntityId,
        _input: UserInput,
    ) -> BoxFuture<'a, Result<ExecutionId, Self::Error>> {
        Box::pin(async { ExecutionId::new("bench-execution") })
    }

    fn submit_idempotent<'a>(
        &'a self,
        _session: &'a raep_domain::EntityId,
        _input: UserInput,
        key: &'a raep_core::OperationKey,
        _fingerprint: &'a raep_core::Fingerprint,
    ) -> BoxFuture<'a, Result<ExecutionId, Self::Error>> {
        Box::pin(async move { ExecutionId::new(key.operation()) })
    }

    fn steer<'a>(
        &'a self,
        _execution: &'a ExecutionId,
        _input: UserInput,
        _key: &'a raep_core::OperationKey,
        _fingerprint: &'a raep_core::Fingerprint,
    ) -> BoxFuture<'a, Result<raep_types::SteeringState, Self::Error>> {
        Box::pin(async { Err(RuntimeError::Unsupported) })
    }

    fn cancel<'a>(
        &'a self,
        _execution: &'a ExecutionId,
        _request: CancelTurn,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async { Ok(()) })
    }
}

#[derive(Clone)]
struct BenchmarkObservations;

impl ExecutionObservationPort for BenchmarkObservations {
    type Error = RuntimeError;

    fn next<'a>(
        &'a self,
        _execution: &'a ExecutionId,
        after_cursor: u64,
    ) -> ExecutionObservationFuture<'a, Self::Error> {
        Box::pin(async move {
            Ok((after_cursor == 0).then_some((
                1,
                ExecutionObservation::Settled(ExecutionOutcome::Completed {
                    stop_reason: Some("benchmark".to_owned()),
                }),
            )))
        })
    }
}

#[derive(Clone)]
struct BenchmarkAuthenticator;

impl Authenticator for BenchmarkAuthenticator {
    type Error = raep_http::auth::AuthError;

    fn authenticate<'a>(
        &'a self,
        credential: &'a str,
    ) -> BoxFuture<'a, Result<raep_ports::Authentication, Self::Error>> {
        Box::pin(async move {
            if credential != "bench" {
                return Err(raep_http::auth::AuthError::Invalid);
            }
            Ok(raep_ports::Authentication {
                principal: Principal::new("benchmark", None, json!({})),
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
struct BenchmarkAuthorizer;

impl Authorizer for BenchmarkAuthorizer {
    type Error = std::convert::Infallible;

    fn authorize<'a>(
        &'a self,
        _principal: &'a str,
        _scope: &'a raep_domain::Scope,
    ) -> BoxFuture<'a, Result<raep_ports::Authorization, Self::Error>> {
        Box::pin(async { Ok(raep_ports::Authorization::Allowed) })
    }
}

async fn connect_benchmark_carrier(address: SocketAddr) -> WebSocketBenchCarrier {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest;
    let mut request = format!("ws://{address}/raep/v1/ws")
        .into_client_request()
        .expect("valid benchmark URL");
    request
        .headers_mut()
        .insert("Sec-WebSocket-Protocol", "raep.v1".parse().expect("header"));
    request
        .headers_mut()
        .insert("Authorization", "Bearer bench".parse().expect("header"));
    let (socket, _) = tokio_tungstenite::connect_async(request)
        .await
        .expect("benchmark client connects");
    WebSocketBenchCarrier(socket)
}

fn production_websocket(criterion: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("benchmark runtime");
    let (address, server_task) = runtime.block_on(async {
        let capabilities = RuntimeCapabilities::<
            Absent,
            BenchmarkExecution,
            BenchmarkObservations,
            Absent,
            Absent,
            Absent,
        >::shared(
            None,
            Some(BenchmarkExecution),
            Some(BenchmarkObservations),
            None,
            None,
            None,
            None,
        );
        let server = ProtocolServer::with_runtime(ServerConfig::default(), capabilities)
            .expect("benchmark server configuration");
        server.session("bench-session").expect("benchmark session");
        let state = raep_http::router::shared_state(
            server,
            BenchmarkAuthorizer,
            BenchmarkAuthenticator,
            32,
        )
        .expect("benchmark carrier state");
        let app = raep_http::router::router(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind benchmark server");
        let address = listener.local_addr().expect("benchmark address");
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (address, task)
    });
    let session_id = SessionId::new("bench-session").expect("valid session id");
    let (mut client, attachment_id) = runtime.block_on(async {
        let mut client = Client::connect(connect_benchmark_carrier(address).await, &[], 256)
            .await
            .expect("client handshake");
        let mut attach = Envelope::new(
            FrameType::Standard(StandardFrameType::SessionAttach),
            json!({"agent_id": "benchmark", "mode": "controller"}),
            0,
        );
        attach.session_id = session_id.as_str().to_owned();
        let attachment = client.send(attach).await.expect("send attach");
        loop {
            let processed = tokio::time::timeout(Duration::from_secs(5), client.receive())
                .await
                .expect("attachment response arrives")
                .expect("client receives attachment response")
                .expect("server remains connected");
            if processed.frame.kind == FrameType::Standard(StandardFrameType::SessionAttached) {
                break;
            }
        }
        (client, attachment)
    });

    let mut group = criterion.benchmark_group("production_loopback");
    group.sample_size(10);
    group.warm_up_time(Duration::from_millis(250));
    group.measurement_time(Duration::from_secs(2));
    group.bench_function("websocket_submit_observe_ack", |bencher| {
        bencher.iter(|| {
            runtime.block_on(async {
                let mut input = Envelope::new(
                    FrameType::Standard(StandardFrameType::UserInput),
                    serde_json::to_value(
                        UserInput::prompt("measure the real RAEP carrier path").expect("input"),
                    )
                    .expect("encode input"),
                    0,
                );
                input.session_id = session_id.as_str().to_owned();
                input.turn_id = Some(
                    raep_types::TurnId::new(format!("turn-{}", input.id.as_str()))
                        .expect("bounded benchmark turn id"),
                );
                let request_id = client.send(input).await.expect("send user input");
                let mut got_result = false;
                let mut events = 0usize;
                while !got_result || events < 2 {
                    let processed = tokio::time::timeout(Duration::from_secs(5), client.receive())
                        .await
                        .unwrap_or_else(|_| panic!("production response timed out: result={got_result}, events={events}, cursor={}", client.cursor()))
                        .expect("client receives response")
                        .expect("server remains connected");
                    if matches!(processed.delivery, Delivery::Deliver { .. }) {
                        client
                            .confirm_processed(&processed)
                            .expect("apply the sequenced event");
                        events += 1;
                    }
                    if processed.frame.kind
                        == FrameType::Standard(StandardFrameType::OperationResult)
                        && matches!(
                            processed.correlation,
                            Correlated::Answer { ref request, .. } if request == &request_id
                        )
                    {
                        got_result = true;
                    }
                }
                let ack = client
                    .acknowledge_confirmed(&session_id, attachment_id.as_str(), 0)
                    .await
                    .expect("send application-confirmed ACK")
                    .expect("new event advances ACK");
                loop {
                    let processed = tokio::time::timeout(Duration::from_secs(5), client.receive())
                        .await
                        .expect("ACK result arrives")
                        .expect("client receives ACK result")
                        .expect("server remains connected");
                    if matches!(
                        processed.correlation,
                        Correlated::Answer { ref request, .. } if request == &ack
                    ) {
                        black_box(processed.frame.payload);
                        break;
                    }
                }
                black_box(events)
            })
        });
    });
    group.finish();
    runtime.block_on(async {
        client.shutdown().await.expect("client shutdown");
        server_task.abort();
    });
}

criterion_group!(
    benches,
    sequencing,
    publication,
    replay,
    admission,
    client_delivery,
    durable_journal_delivery,
    production_websocket
);
criterion_main!(benches);
