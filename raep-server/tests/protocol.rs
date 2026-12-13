use raep_server::admission::{AdmissionPipeline, Decision};
use raep_server::attachments::{AttachmentError, AttachmentId, AttachmentSet};
use raep_server::delivery::SessionDelivery;
use raep_server::dispatch::{Authenticated, Outcome, Request};

/// Runs one frame through the session's dispatch entry, as a carrier does.
fn dispatch(
    server: &raep_server::ProtocolServer,
    request: Request<'_>,
) -> Result<Outcome, ServerError> {
    let session_id = request.frame.session_id.clone();
    let mut handle = server.session(&session_id).unwrap();
    futures_lite_block_on(handle.dispatch::<raep_server::runtime::Absent, raep_server::runtime::Absent, raep_server::runtime::Absent, raep_server::runtime::Absent, raep_server::runtime::Absent, raep_server::runtime::Absent>(&raep_types::OperationCatalog::new(1), request, None))
}

fn futures_lite_block_on<T>(future: impl std::future::Future<Output = T>) -> T {
    let mut future = std::pin::pin!(future);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    loop {
        match future.as_mut().poll(&mut context) {
            std::task::Poll::Ready(value) => return value,
            std::task::Poll::Pending => std::thread::yield_now(),
        }
    }
}
use raep_server::{ProtocolServer, ServerConfig, ServerError};
use raep_types::{AttachMode, Envelope, FrameType, StandardFrameType};
use serde_json::json;

fn envelope(kind: StandardFrameType, session: &str) -> Envelope<serde_json::Value> {
    let mut frame = Envelope::new(FrameType::Standard(kind), json!({"agent_id": "demo"}), 1);
    frame.session_id = session.to_owned();
    frame.turn_id = Some(raep_types::TurnId::new("turn-1").unwrap());
    frame
}

fn caller(subject: &str) -> Authenticated {
    Authenticated {
        principal: raep_ports::Principal::new(subject, None, json!({})),
        expires_at_millis: None,
    }
}

#[test]
fn hello_carries_the_negotiated_contract() {
    let server = ProtocolServer::without_runtime(ServerConfig::default()).unwrap();
    let hello = server.hello(1).unwrap();
    assert_eq!(hello.kind, FrameType::Standard(StandardFrameType::Hello));
    assert_eq!(hello.payload["wire_versions"][0], "1.0");
    assert_eq!(hello.payload["heartbeat_s"], 20);
    assert_eq!(hello.payload["draining"], false);
}

#[test]
fn runtime_profiles_cannot_be_advertised_from_static_configuration() {
    let mut config = ServerConfig::default();
    config.capabilities.extend(
        [
            "history.item_pagination",
            "presentation",
            "usage",
            "steering",
            "operations",
        ]
        .into_iter()
        .map(str::to_owned),
    );
    let server = ProtocolServer::without_runtime(config).unwrap();
    let hello = server.hello(1).unwrap();
    for capability in [
        "history.item_pagination",
        "presentation",
        "usage",
        "steering",
        "operations",
    ] {
        assert!(!hello.payload["capabilities"]
            .as_array()
            .unwrap()
            .iter()
            .any(|advertised| advertised == capability));
    }
}

#[test]
fn sessions_have_independent_delivery_state() {
    let server = ProtocolServer::without_runtime(ServerConfig::default()).unwrap();
    {
        let handle = server.session("session-a").unwrap();
        let mut session = handle.lock();
        session
            .delivery_mut()
            .emit("session-a", StandardFrameType::SessionState, json!({}), 1)
            .unwrap();
    }
    {
        let handle = server.session("session-b").unwrap();
        let mut session = handle.lock();
        session
            .delivery_mut()
            .emit("session-b", StandardFrameType::SessionState, json!({}), 1)
            .unwrap();
    }
    assert_eq!(
        server
            .session("session-a")
            .unwrap()
            .lock()
            .delivery()
            .high_water(),
        1
    );
    assert_eq!(
        server
            .session("session-b")
            .unwrap()
            .lock()
            .delivery()
            .high_water(),
        1
    );
}

#[test]
fn acknowledgements_use_the_attachment_consumer_not_frame_ids() {
    let server = ProtocolServer::without_runtime(ServerConfig::default()).unwrap();
    let alice = caller("alice");
    let attachment = AttachmentId::new("consumer-alice").unwrap();
    let mut attach = envelope(StandardFrameType::SessionAttach, "session-ack");
    attach.payload = json!({"agent_id":"demo","mode":"observer"});
    let attached = dispatch(
        &server,
        Request {
            frame: &attach,
            caller: &alice,
            attachment: Some(&attachment),
            attachment_generation: None,
            mode: Some(AttachMode::Observer),
            now_millis: 1,
        },
    );
    assert!(matches!(attached, Ok(Outcome::Attached { .. })));
    {
        let handle = server.session("session-ack").unwrap();
        handle
            .lock()
            .delivery_mut()
            .emit("session-ack", StandardFrameType::SessionState, json!({}), 2)
            .unwrap();
    }
    for index in 0..100 {
        let mut ack = envelope(StandardFrameType::Ack, "session-ack");
        ack.id = raep_types::FrameId::new(format!("ack-{index}")).unwrap();
        ack.payload = json!({"last_seq": 0});
        assert!(matches!(
            dispatch(
                &server,
                Request {
                    frame: &ack,
                    caller: &alice,
                    attachment: Some(&attachment),
                    attachment_generation: Some(1),
                    mode: Some(AttachMode::Observer),
                    now_millis: 3
                }
            ),
            Ok(Outcome::Executed { .. })
        ));
    }
    let handle = server.session("session-ack").unwrap();
    assert_eq!(
        handle
            .lock()
            .delivery()
            .consumer_position(attachment.as_str()),
        Some(0)
    );
}

#[test]
fn an_old_connection_cannot_control_or_ack_after_same_id_reconnect() {
    let server = ProtocolServer::without_runtime(ServerConfig::default()).unwrap();
    let alice = caller("alice");
    let attachment = AttachmentId::new("reused-controller").unwrap();
    let first = envelope(StandardFrameType::SessionAttach, "session-generation");
    let first = dispatch(
        &server,
        Request {
            frame: &first,
            caller: &alice,
            attachment: Some(&attachment),
            attachment_generation: None,
            mode: Some(AttachMode::Controller),
            now_millis: 1,
        },
    )
    .unwrap();
    assert!(matches!(first, Outcome::Attached { generation: 1, .. }));

    let reconnect = envelope(StandardFrameType::SessionAttach, "session-generation");
    let reconnect = dispatch(
        &server,
        Request {
            frame: &reconnect,
            caller: &alice,
            attachment: Some(&attachment),
            attachment_generation: Some(1),
            mode: Some(AttachMode::Controller),
            now_millis: 2,
        },
    )
    .unwrap();
    assert!(matches!(reconnect, Outcome::Attached { generation: 2, .. }));

    let handle = server.session("session-generation").unwrap();
    handle
        .lock()
        .delivery_mut()
        .emit(
            "session-generation",
            StandardFrameType::SessionState,
            json!({}),
            3,
        )
        .unwrap();

    let mut input = envelope(StandardFrameType::UserInput, "session-generation");
    input.payload = json!({"prompt":"do work"});
    let stale_control = dispatch(
        &server,
        Request {
            frame: &input,
            caller: &alice,
            attachment: Some(&attachment),
            attachment_generation: Some(1),
            mode: Some(AttachMode::Controller),
            now_millis: 4,
        },
    );
    assert!(matches!(
        stale_control,
        Err(ServerError::NotAuthorizedAttachment)
    ));

    let mut ack = envelope(StandardFrameType::Ack, "session-generation");
    ack.payload = json!({"last_seq":1});
    let stale_ack = dispatch(
        &server,
        Request {
            frame: &ack,
            caller: &alice,
            attachment: Some(&attachment),
            attachment_generation: Some(1),
            mode: Some(AttachMode::Controller),
            now_millis: 5,
        },
    );
    assert!(matches!(
        stale_ack,
        Err(ServerError::NotAuthorizedAttachment)
    ));

    let current_ack = dispatch(
        &server,
        Request {
            frame: &ack,
            caller: &alice,
            attachment: Some(&attachment),
            attachment_generation: Some(2),
            mode: Some(AttachMode::Controller),
            now_millis: 6,
        },
    )
    .unwrap();
    assert!(matches!(current_ack, Outcome::Executed { .. }));
}

#[test]
fn a_dispatch_attach_establishes_controller_authority() {
    let server = ProtocolServer::without_runtime(ServerConfig::default()).unwrap();
    let frame = envelope(StandardFrameType::SessionAttach, "session-1");
    let outcome = dispatch(
        &server,
        Request {
            frame: &frame,
            caller: &caller("alice"),
            attachment: None,
            attachment_generation: None,
            mode: Some(AttachMode::Controller),
            now_millis: 1,
        },
    )
    .unwrap();
    assert!(matches!(outcome, Outcome::Attached { .. }));
    let handle = server.session("session-1").unwrap();
    let session = handle.lock();
    assert!(session.attachments().controller().is_some());
}

#[test]
fn an_unsupported_operation_is_rejected_explicitly() {
    let server = ProtocolServer::without_runtime(ServerConfig::default()).unwrap();
    let frame = envelope(StandardFrameType::TurnStateChanged, "session-1");
    let error = dispatch(
        &server,
        Request {
            frame: &frame,
            caller: &caller("alice"),
            attachment: None,
            attachment_generation: None,
            mode: None,
            now_millis: 1,
        },
    )
    .unwrap_err();
    assert!(matches!(error, ServerError::UnsupportedOperation(_)));
    assert_eq!(error.wire_code(), "UNKNOWN_TYPE");
}

#[test]
fn an_expired_credential_is_refused_before_dispatch() {
    let server = ProtocolServer::without_runtime(ServerConfig::default()).unwrap();
    let frame = envelope(StandardFrameType::SessionAttach, "session-1");
    let expired = Authenticated {
        principal: raep_ports::Principal::new("alice", None, json!({})),
        expires_at_millis: Some(10),
    };
    let error = dispatch(
        &server,
        Request {
            frame: &frame,
            caller: &expired,
            attachment: None,
            attachment_generation: None,
            mode: None,
            now_millis: 10,
        },
    )
    .unwrap_err();
    assert!(matches!(error, ServerError::Expired));
}

#[test]
fn observer_input_is_not_controller_input() {
    let server = ProtocolServer::without_runtime(ServerConfig::default()).unwrap();
    let frame = envelope(StandardFrameType::UserInput, "session-1");
    let error = dispatch(
        &server,
        Request {
            frame: &frame,
            caller: &caller("alice"),
            attachment: None,
            attachment_generation: None,
            mode: Some(AttachMode::Observer),
            now_millis: 1,
        },
    )
    .unwrap_err();
    assert!(matches!(error, ServerError::NotAuthorizedAttachment));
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
