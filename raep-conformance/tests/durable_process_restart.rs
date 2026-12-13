//! Each stage uses a fresh executable, server, host and authenticated socket.
//! Only disk artifacts cross the process boundary.
#[path = "support/auth.rs"]
mod auth;
#[path = "durable_process_restart/host.rs"]
mod host;
#[path = "durable_process_restart/peer.rs"]
mod peer;
mod support;

use host::Host;
use peer::Peer;
use raep_types::*;
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use support::DurableFixture;

const STAGE: &str = "RAEP_DURABLE_PROCESS_STAGE";
const ROOT: &str = "RAEP_DURABLE_PROCESS_ROOT";
const COMMIT_EXIT: &str = "RAEP_TEST_EXIT_AFTER_COMMIT";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
enum Stage {
    Reserved,
    Applied,
    Committed,
    Running,
    Recover,
    Resume,
}

fn session() -> SessionId {
    SessionId::new("session-1").unwrap()
}
fn execution() -> ExecutionId {
    ExecutionId::new("execution-1").unwrap()
}
fn input(text: &str) -> Message {
    Message {
        id: MessageId::new("message-1").unwrap(),
        content: Content::new(vec![ContentPart::Text(text.to_owned())]).unwrap(),
    }
}

fn store(root: &Path) -> DurableFixture {
    DurableFixture::open(root.join("journal.json")).unwrap()
}

fn save(root: &Path, name: &str, event: &Envelope<Event>) {
    let file = fs::File::create_new(root.join(name)).unwrap();
    serde_json::to_writer(&file, event).unwrap();
    file.sync_all().unwrap();
}

fn load(root: &Path, name: &str) -> Envelope<Event> {
    serde_json::from_reader(fs::File::open(root.join(name)).unwrap()).unwrap()
}

fn assert_lifecycle(event: &Envelope<Event>, lifecycle: ExecutionLifecycle) {
    assert_eq!(
        event.message,
        Event::Execution(ExecutionObservationPayload {
            execution_id: execution(),
            observation: ExecutionObservation::Lifecycle(lifecycle),
        })
    );
}

async fn seed(root: &Path, mut peer: Peer, stage: Stage) {
    assert!(peer.binding.high_water.is_none());
    fs::write(
        root.join("original-stream"),
        serde_json::to_vec(&peer.binding.stream).unwrap(),
    )
    .unwrap();
    let id = peer.submit("survive process termination").await;
    let active = peer.first_delivery(&id).await;
    assert_eq!(stage, Stage::Running, "missed crash point");
    assert_lifecycle(&active, ExecutionLifecycle::Active);
    save(root, "first-delivery", &active);
    std::process::exit(88);
}

async fn recover(root: &Path, host: &Host, mut peer: Peer) {
    let original: StreamId =
        serde_json::from_slice(&fs::read(root.join("original-stream")).unwrap()).unwrap();
    assert_eq!(peer.binding.stream, original);
    // Deliberately do not resubmit. The journal alone must prompt reconciliation.
    let active = peer.event(1).await;
    assert_lifecycle(&active, ExecutionLifecycle::Active);
    if root.join("first-delivery").try_exists().unwrap() {
        assert_eq!(load(root, "first-delivery"), active);
    }
    save(root, "active", &active);
    peer.ack(&active).await;
    peer.cancel().await;
    // A cancel receipt cannot fabricate a terminal event. Only now does the
    // host produce one, with a different outcome from the requested stop.
    host.finish.notify_one();
    let terminal = peer.event(2).await;
    assert_lifecycle(
        &terminal,
        ExecutionLifecycle::Settled {
            outcome: ExecutionOutcome::Completed {
                stop_reason: Some("finished despite cancellation".into()),
            },
        },
    );
    save(root, "terminal", &terminal);
    peer.check_receipt().await;
    peer.close().await;
}

async fn resume(root: &Path, mut peer: Peer) {
    assert_eq!(peer.binding.high_water.map(Sequence::get), Some(2));
    let replay = peer.event(2).await;
    assert_eq!(replay, load(root, "terminal"));
    peer.ack(&replay).await;
    peer.check_receipt().await;
    peer.close().await;
}

async fn child(root: &Path, stage: Stage) {
    let host = Host::new(root, stage);
    let server = raep_server::ProtocolServer::with_runtime(
        raep_server::ServerConfig::default(),
        host.binding(),
    )
    .unwrap()
    .with_durable_journal(Arc::new(store(root)));
    let state = raep_http::shared_state(server, auth::AllowAlice, auth::Authenticator, 32).unwrap();
    let app = raep_http::router(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let after = (stage == Stage::Resume).then(|| load(root, "active").header.metadata.position);
    let peer = Peer::connect(address, stage, after).await;
    match stage {
        Stage::Reserved | Stage::Applied | Stage::Committed | Stage::Running => {
            seed(root, peer, stage).await
        }
        Stage::Recover => recover(root, &host, peer).await,
        Stage::Resume => resume(root, peer).await,
    }
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    fs::write(root.join(format!("{stage:?}.ok")), b"ok").unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_process_child() {
    let Ok(value) = std::env::var(STAGE) else {
        return;
    };
    let root = PathBuf::from(std::env::var_os(ROOT).unwrap());
    let stage = serde_json::from_str(&value).unwrap();
    tokio::time::timeout(Duration::from_secs(30), child(&root, stage))
        .await
        .expect("child timed out");
}

fn run(root: &Path, stage: Stage) {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "durable_process_child", "--nocapture"])
        .env(STAGE, serde_json::to_string(&stage).unwrap())
        .env(ROOT, root)
        .env_remove(COMMIT_EXIT);
    let expected = match stage {
        Stage::Reserved => 85,
        Stage::Applied => 86,
        Stage::Committed => {
            command.env(COMMIT_EXIT, "1");
            87
        }
        Stage::Running => 88,
        Stage::Recover | Stage::Resume => 0,
    };
    let output = command.output().expect("launch independent test process");
    assert_eq!(
        output.status.code(),
        Some(expected),
        "{stage:?}: {}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    if expected == 0 {
        assert!(root.join(format!("{stage:?}.ok")).is_file());
    }
}

fn wait_for_fence(root: &Path) {
    let Some(deadline) = store(root).lease_deadline_ms(session().as_str()).unwrap() else {
        return;
    };
    let expiry = UNIX_EPOCH + Duration::from_millis(deadline.try_into().unwrap());
    if let Ok(wait) = expiry.duration_since(SystemTime::now()) {
        assert!(
            wait <= Duration::from_secs(30),
            "unexpected lease: {wait:?}"
        );
        std::thread::sleep(wait);
    }
}

// Inspect without acquiring ownership: recovering here would itself change
// operation states and could hide a broken server recovery path.
fn verify_disk(root: &Path, stage: Stage) {
    let (high, work) = store(root).inspect(session().as_str()).unwrap();
    match stage {
        Stage::Reserved | Stage::Applied => {
            assert_eq!(high, 0);
            assert!(work.executions.is_empty());
            let [pending] = work.submissions.as_slice() else {
                panic!("lost reservation")
            };
            assert_eq!(pending.negotiated, host::initial_offer());
            assert_eq!(pending.input, input("survive process termination"));
            assert_eq!(pending.key.invocation().as_str(), "stable-submit");
        }
        Stage::Committed | Stage::Running => {
            assert!(work.submissions.is_empty());
            let [run] = work.executions.as_slice() else {
                panic!("lost pending execution")
            };
            assert_eq!(run.execution_id, execution());
            assert_eq!(run.key.invocation().as_str(), "stable-submit");
            let cursor = run
                .cursor
                .as_ref()
                .map(raep_ports::ObservationCursor::as_str);
            if stage == Stage::Running {
                assert_eq!(run.last_lifecycle, Some(ExecutionLifecycle::Active));
                assert_eq!((high, cursor), (1, Some("host:running")));
            } else {
                assert!(run.last_lifecycle.is_none());
                assert_eq!((high, cursor), (0, None));
            }
        }
        Stage::Recover | Stage::Resume => {
            assert_eq!(high, 2);
            assert!(work.submissions.is_empty() && work.executions.is_empty());
        }
    }
}

fn restart(stage: Stage) {
    let root = std::env::temp_dir().join(format!("raep-restart-{}", FrameId::generate().as_str()));
    fs::create_dir(&root).unwrap();
    run(&root, stage);
    verify_disk(&root, stage);
    assert_eq!(
        root.join("host-effect").try_exists().unwrap(),
        stage != Stage::Reserved
    );
    wait_for_fence(&root);
    run(&root, Stage::Recover);
    verify_disk(&root, Stage::Recover);
    wait_for_fence(&root);
    run(&root, Stage::Resume);
    verify_disk(&root, Stage::Resume);
    // Only an unfinished admission may re-enter the stable-key host. The
    // File::create_new effect is never repeated, even on reconciliation.
    let attempts = match stage {
        Stage::Reserved | Stage::Applied => 2,
        Stage::Committed | Stage::Running => 1,
        Stage::Recover | Stage::Resume => panic!("not a crash point"),
    };
    assert_eq!(fs::read(root.join("submit-calls")).unwrap().len(), attempts);
    assert_eq!(fs::read(root.join("cancel-calls")).unwrap(), b"+");
    assert_eq!(fs::read(root.join("read-active")).unwrap(), b"+");
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn restart_after_durable_reservation_before_host_effect() {
    restart(Stage::Reserved);
}

#[test]
fn restart_recovers_host_acceptance_before_receipt_commit() {
    restart(Stage::Applied);
}

#[test]
fn restart_after_atomic_settlement_before_reply() {
    restart(Stage::Committed);
}

#[test]
fn a_new_operating_system_process_replays_and_reconciles_durable_work() {
    restart(Stage::Running);
}
