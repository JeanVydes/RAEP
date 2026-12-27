#![cfg(test)]
//! End-to-end RAEP server restart recovery over [`raep_memory::PersistentJournal`]:
//! server drops and restarts on the same directory with a fresh owner fence,
//! a new client resumes from `after = seq1` receiving only `seq2` without
//! duplicate execution, and evicted positions report an explicit replay gap.

#[path = "support/auth.rs"]
mod auth;
#[path = "support/carrier.rs"]
mod carrier;

use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Arc;

use raep_client::{Client, Delivery};
use raep_memory::PersistentJournal;
use raep_ports::{DurableSessionJournal, JournalEntry, ObservationCursor, SessionAccess};
use raep_reference::*;
use raep_server::{ProtocolServer, ServerConfig};

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
            "persistent-recovery-{}-{nanos}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn nz(n: usize) -> NonZeroUsize {
    NonZeroUsize::new(n).unwrap()
}

fn lifecycle_entry(
    session: &SessionId,
    stream: &StreamId,
    seq: u64,
    exec: &ExecutionId,
    lifecycle: ExecutionLifecycle,
) -> JournalEntry<ReferenceDomain> {
    let metadata = EventPosition {
        session: session.clone(),
        position: StreamPosition {
            stream: stream.clone(),
            sequence: Sequence::new(seq).unwrap(),
        },
        request: Some(FrameId::generate()),
    };
    let event = Event::Execution(ExecutionObservationPayload {
        execution_id: exec.clone(),
        observation: ExecutionObservation::Lifecycle(lifecycle),
    });
    JournalEntry {
        domain: ReferenceDomain::identity().unwrap(),
        envelope: Envelope::new(FrameId::generate(), 1, metadata, event),
        operation: None,
        cursor: Some(ObservationCursor::new(format!("c-{seq}")).unwrap()),
    }
}

async fn seed_pair(
    dir: &std::path::Path,
    owner: &str,
    session: &SessionId,
    stream: &StreamId,
    exec_name: &str,
    first_seq: u64,
    seed: u8,
) {
    let journal = PersistentJournal::<ReferenceDomain>::open(dir, nz(2), nz(16)).unwrap();
    let lease = journal
        .acquire(session.as_str(), owner, 60_000)
        .await
        .unwrap();
    let exec = ExecutionId::new(exec_name).unwrap();
    let key = raep_core::OperationKey::new(
        Principal {
            subject: SubjectId::new("alice").unwrap(),
            tenant: None,
        },
        ResourceRef::Session(session.clone()),
        InvocationId::generate(),
    );
    let fp = raep_core::Fingerprint::new([seed; 32]);
    let input = Message {
        id: MessageId::generate(),
        content: Content::new(vec![ContentPart::Text("recovery test".into())]).unwrap(),
    };
    let reservation = raep_ports::OperationReservation {
        allow_effect: true,
        session: session.clone(),
        key: key.clone(),
        fingerprint: fp.clone(),
        now_millis: 1,
        retention_millis: 60_000,
        intent: raep_ports::OperationIntent::Submission {
            input: Box::new(input),
            negotiated: CapabilitySet::new(),
        },
        retry_with_stable_key: false,
    };
    let tok = lease.fencing_token;
    journal.reserve_operation(&reservation, tok).await.unwrap();
    let accepted = Response::Accepted(ExecutionAccepted {
        execution: exec.clone(),
    });
    journal
        .settle_operation(session, &key, &fp, &accepted, 1, tok)
        .await
        .unwrap();
    let active = lifecycle_entry(
        session,
        stream,
        first_seq,
        &exec,
        ExecutionLifecycle::Active,
    );
    journal.append(active, tok).await.unwrap();
    let done = ExecutionLifecycle::Settled {
        outcome: ExecutionOutcome::Cancelled,
    };
    let settled = lifecycle_entry(session, stream, first_seq.saturating_add(1), &exec, done);
    journal.append(settled, tok).await.unwrap();
    journal.release(&lease).await.unwrap();
}

async fn spawn_server(
    runtime: raep_conformance::reference_runtime::ReferenceRuntime,
    journal: Arc<PersistentJournal<ReferenceDomain>>,
    lease_ms: u64,
) -> (
    SocketAddr,
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let mut cfg = ServerConfig::default();
    cfg.replay.events = nz(2);
    cfg.admission.ownership_lease = std::time::Duration::from_millis(lease_ms);
    let server = ProtocolServer::with_runtime(cfg, runtime.binding())
        .unwrap()
        .with_durable_journal(journal);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let state = raep_http::shared_state(server, auth::AllowAlice, auth::Authenticator, 4).unwrap();
    let router = raep_http::router(state);
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async move {
                let _ = stop_rx.await;
            })
            .await
            .unwrap();
    });
    (addr, stop_tx, task)
}

async fn connect_ws(addr: SocketAddr) -> Client<ReferenceDomain, carrier::WebSocketCarrier> {
    let mut req = tokio_tungstenite::tungstenite::client::IntoClientRequest::into_client_request(
        format!("ws://{addr}/raep/v3/ws"),
    )
    .unwrap();
    req.headers_mut()
        .insert("Sec-WebSocket-Protocol", "raep.v3".parse().unwrap());
    req.headers_mut().insert(
        "Authorization",
        format!("Bearer {}", auth::TOKEN).parse().unwrap(),
    );
    let (stream, _) = tokio_tungstenite::connect_async(req).await.unwrap();
    let offer = Negotiate {
        client: ClientId::generate(),
        domain: ReferenceDomain::identity().unwrap(),
        capabilities: vec![AdvertisedCapability::Known(
            StandardCapability::DurableRecovery,
        )],
    };
    Client::connect(carrier::WebSocketCarrier(stream), offer, 8)
        .await
        .unwrap()
}

async fn attach_raw(
    client: &mut Client<ReferenceDomain, carrier::WebSocketCarrier>,
    session: &SessionId,
    stream: &StreamId,
    seq: u64,
) -> Response {
    let request = Request::Attach(AttachRequest {
        target: SessionTarget::Existing(session.clone()),
        access: AttachAccess::Observe,
        invocation: InvocationId::generate(),
        after: Some(StreamPosition {
            stream: stream.clone(),
            sequence: Sequence::new(seq).unwrap(),
        }),
    });
    let id = client
        .send(Envelope::new(FrameId::generate(), 0, (), request))
        .await
        .unwrap();
    let Frame::Response(reply) = client.receive().await.unwrap().unwrap().frame else {
        panic!("expected response frame");
    };
    assert_eq!(reply.header.metadata.request, id);
    reply.message
}

#[tokio::test]
async fn server_restart_resumes_unconfirmed_events_and_reports_eviction_gap() {
    let dir = TempDir::new();
    let runtime = raep_conformance::reference_runtime::ReferenceRuntime::default();
    let agent = AgentId::new("demo").unwrap();
    let ctx = raep_ports::InvocationContext::new(
        raep_core::OperationKey::new(
            Principal {
                subject: SubjectId::new("alice").unwrap(),
                tenant: None,
            },
            ResourceRef::Server,
            InvocationId::generate(),
        ),
        raep_core::Fingerprint::new([1; 32]),
        CapabilitySet::new(),
    );
    let session = runtime.create(&ctx, &agent).await.unwrap();
    let stream = StreamId::generate();

    seed_pair(&dir.0, "seeder", &session, &stream, "exec-1", 1, 9).await;
    let journal =
        Arc::new(PersistentJournal::<ReferenceDomain>::open(&dir.0, nz(2), nz(16)).unwrap());
    let (addr, stop_tx, task) = spawn_server(runtime.clone(), journal.clone(), 200).await;
    let mut client = connect_ws(addr).await;
    let binding = match attach_raw(&mut client, &session, &stream, 1).await {
        Response::Attached(binding) => binding,
        other => panic!("expected attached response, got {other:?}"),
    };
    assert_eq!(binding.stream, stream);
    assert_eq!(binding.high_water.map(Sequence::get), Some(2));
    match client.receive().await.unwrap().unwrap().delivery {
        Delivery::Deliver { sequence } => assert_eq!(sequence, 2),
        other => panic!("expected delivered seq 2, got {other:?}"),
    }
    client.shutdown().await.unwrap();
    let _ = stop_tx.send(());
    task.await.unwrap();
    drop(journal);
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    seed_pair(&dir.0, "advancer", &session, &stream, "exec-2", 3, 11).await;
    let journal =
        Arc::new(PersistentJournal::<ReferenceDomain>::open(&dir.0, nz(2), nz(16)).unwrap());
    let (addr, stop_tx, task) = spawn_server(runtime, journal, 5_000).await;
    let mut client = connect_ws(addr).await;
    match attach_raw(&mut client, &session, &stream, 1).await {
        Response::Rejected(error) => {
            assert_eq!(
                error.code,
                ErrorCode::Standard(StandardErrorCode::ReplayUnavailable)
            );
            assert!(error.replay_gap.is_some());
        }
        other => panic!("expected replay gap rejection, got {other:?}"),
    }
    client.shutdown().await.unwrap();
    let _ = stop_tx.send(());
    task.await.unwrap();
}
