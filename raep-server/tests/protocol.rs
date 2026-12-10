use raep_server::admission::{AdmissionPipeline, Decision};
use raep_server::attachments::{AttachmentError, AttachmentId, AttachmentSet};
use raep_server::delivery::SessionDelivery;
use raep_server::{ProtocolServer, ServerConfig, ServerError};
use raep_types::{Envelope, FrameType, StandardFrameType};
use serde_json::json;

fn envelope(kind: StandardFrameType, session: &str) -> Envelope<serde_json::Value> {
    let mut frame = Envelope::new(FrameType::Standard(kind), json!({"agent_id": "demo"}), 1);
    frame.session_id = session.to_owned();
    frame
}

#[test]
fn hello_carries_the_negotiated_contract() {
    let server = ProtocolServer::new(ServerConfig::default()).unwrap();
    let hello = server.hello(1).unwrap();
    assert_eq!(hello.kind, FrameType::Standard(StandardFrameType::Hello));
    assert_eq!(hello.payload["wire_versions"][0], "1.0");
    assert_eq!(hello.payload["heartbeat_s"], 20);
    assert_eq!(hello.payload["draining"], false);
}

#[test]
fn sessions_have_independent_delivery_state() {
    let mut server = ProtocolServer::new(ServerConfig::default()).unwrap();
    server
        .session("session-a")
        .unwrap()
        .emit("session-a", StandardFrameType::SessionState, json!({}), 1)
        .unwrap();
    server
        .session("session-b")
        .unwrap()
        .emit("session-b", StandardFrameType::SessionState, json!({}), 1)
        .unwrap();
    assert_eq!(server.session("session-a").unwrap().high_water(), 1);
    assert_eq!(server.session("session-b").unwrap().high_water(), 1);
}

#[test]
fn delivery_is_contiguous_and_replayable() {
    let mut delivery = SessionDelivery::new(4, 4, 0).unwrap();
    delivery.register_consumer("c1").unwrap();
    let first = delivery
        .emit("s", StandardFrameType::SessionState, json!({}), 1)
        .unwrap();
    let second = delivery
        .emit("s", StandardFrameType::SessionState, json!({}), 1)
        .unwrap();
    assert_eq!(first.seq, Some(1));
    assert_eq!(second.seq, Some(2));
    assert_eq!(delivery.replay_after(0).unwrap().len(), 2);
    delivery.acknowledge("c1", 2).unwrap();
    assert_eq!(delivery.oldest_retained(), None);
}

#[test]
fn delivery_reports_sequence_exhaustion() {
    let mut delivery = SessionDelivery::new(4, 4, u64::MAX - 1).unwrap();
    assert_eq!(delivery.reserve(), Ok(u64::MAX));
    assert!(delivery.reserve().is_err());
    assert!(delivery.is_exhausted());
}

#[test]
fn attachments_keep_the_controller_until_a_takeover_commits() {
    let mut set = AttachmentSet::new(4);
    let first = AttachmentId::new("a1").unwrap();
    let mut reservation = set
        .reserve_controller(first.clone(), "alice", false)
        .unwrap();
    set.grant(&mut reservation).unwrap();
    assert!(set.holds_control(&first));

    let second = AttachmentId::new("a2").unwrap();
    let pending = set.reserve_controller(second.clone(), "bob", true).unwrap();
    // The reservation alone changes nothing.
    assert!(set.holds_control(&first));
    assert!(!set.holds_control(&second));
    let mut pending = pending;
    let previous = set.grant(&mut pending).unwrap();
    assert_eq!(previous, Some(first));
    assert!(set.holds_control(&second));
}

#[test]
fn a_cancelled_takeover_leaves_control_intact() {
    let mut set = AttachmentSet::new(4);
    let first = AttachmentId::new("a1").unwrap();
    let mut reservation = set
        .reserve_controller(first.clone(), "alice", false)
        .unwrap();
    set.grant(&mut reservation).unwrap();

    let pending = set
        .reserve_controller(AttachmentId::new("a2").unwrap(), "bob", true)
        .unwrap();
    set.cancel(pending);
    assert!(set.holds_control(&first));
}

#[test]
fn a_second_controller_without_takeover_is_refused() {
    let mut set = AttachmentSet::new(4);
    let first = AttachmentId::new("a1").unwrap();
    let mut reservation = set
        .reserve_controller(first.clone(), "alice", false)
        .unwrap();
    set.grant(&mut reservation).unwrap();
    assert_eq!(
        set.reserve_controller(AttachmentId::new("a2").unwrap(), "bob", false)
            .err(),
        Some(AttachmentError::ControllerHeld { holder: first })
    );
}

#[test]
fn attachments_are_bounded() {
    let mut set = AttachmentSet::new(1);
    set.attach_observer(AttachmentId::new("o1").unwrap(), "alice")
        .unwrap();
    assert_eq!(
        set.attach_observer(AttachmentId::new("o2").unwrap(), "bob")
            .err(),
        Some(AttachmentError::LimitReached { max: 1 })
    );
}

#[test]
fn admission_binds_the_principal_and_replays_the_outcome() {
    let mut pipeline = AdmissionPipeline::new(8).unwrap();
    let frame = envelope(StandardFrameType::UserInput, "session-1");
    let Decision::Execute(receipt, reservation) =
        pipeline.admit(&frame, "principal-a", "session-1").unwrap()
    else {
        panic!("first admission executes");
    };
    assert_eq!(
        pipeline.admit(&frame, "principal-a", "session-1").unwrap(),
        Decision::Duplicate
    );
    pipeline
        .settle(&reservation, json!({"accepted": true}), true, 10)
        .unwrap();
    let replay = pipeline.admit(&frame, "principal-a", "session-1").unwrap();
    assert!(matches!(
        replay,
        Decision::Replay {
            outcome: Some(_),
            ..
        }
    ));

    // Another principal never sees that outcome.
    let other = pipeline.admit(&frame, "principal-b", "session-1").unwrap();
    assert!(matches!(other, Decision::Execute(..)));
    assert_eq!(receipt.key.principal(), "principal-a");
}

#[test]
fn admission_rejects_conflicting_reuse_and_unsupported_versions() {
    let mut pipeline = AdmissionPipeline::new(8).unwrap();
    let mut frame = envelope(StandardFrameType::UserInput, "session-1");
    let Decision::Execute(_, _) = pipeline.admit(&frame, "p", "session-1").unwrap() else {
        panic!("executes");
    };
    frame.payload = json!({"prompt": "different"});
    assert!(matches!(
        pipeline.admit(&frame, "p", "session-1"),
        Err(ServerError::IdempotencyConflict)
    ));

    let mut old = envelope(StandardFrameType::Ack, "session-1");
    old.version = "0.9".to_owned();
    assert!(matches!(
        pipeline.admit(&old, "p", "session-1"),
        Err(ServerError::UnsupportedVersion(_))
    ));
}

#[test]
fn the_fingerprint_ignores_transport_only_fields() {
    let mut first = envelope(StandardFrameType::UserInput, "session-1");
    let mut second = first.clone();
    second.timestamp = 9_999;
    second.id = raep_types::FrameId::generate();
    first.ext = Some(json!({"trace_id": "a"}));
    second.ext = Some(json!({"trace_id": "b"}));
    assert_eq!(
        raep_server::idempotency::request_fingerprint(&first).unwrap(),
        raep_server::idempotency::request_fingerprint(&second).unwrap()
    );
    second.payload = json!({"prompt": "changed"});
    assert_ne!(
        raep_server::idempotency::request_fingerprint(&first).unwrap(),
        raep_server::idempotency::request_fingerprint(&second).unwrap()
    );
}
