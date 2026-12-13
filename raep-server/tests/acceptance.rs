//! Production-path acceptance: the protocol server's single dispatch entry.
//!
//! These tests use only the public API a carrier uses - a session handle and
//! [`raep_server::dispatch::Request`] - never a private field or a helper that
//! bypasses admission.

use raep_server::attachments::AttachmentId;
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

fn caller(subject: &str) -> Authenticated {
    Authenticated {
        principal: raep_ports::Principal::new(subject, None, json!({})),
        expires_at_millis: None,
    }
}

fn frame(kind: StandardFrameType, session: &str) -> Envelope<serde_json::Value> {
    let payload = match kind {
        StandardFrameType::SessionAttach => json!({"agent_id": "demo"}),
        StandardFrameType::UserInput => json!({"prompt": "hello"}),
        _ => json!({}),
    };
    let mut frame = Envelope::new(FrameType::Standard(kind), payload, 1);
    frame.session_id = session.to_owned();
    frame.turn_id = Some(raep_types::TurnId::new("turn-1").unwrap());
    frame
}

fn server() -> ProtocolServer {
    ProtocolServer::without_runtime(ServerConfig::default()).expect("valid config")
}

fn attach(
    server: &mut ProtocolServer,
    session: &str,
    attachment: &AttachmentId,
    caller: &Authenticated,
) -> Result<Outcome, ServerError> {
    let frame = frame(StandardFrameType::SessionAttach, session);
    dispatch(
        server,
        Request {
            frame: &frame,
            caller,
            attachment: Some(attachment),
            attachment_generation: None,
            mode: Some(AttachMode::Controller),
            now_millis: 1,
        },
    )
}

#[test]
fn a_controller_can_submit_input_and_an_observer_cannot() {
    let mut server = server();
    let alice = caller("alice");
    let controller = AttachmentId::new("conn-controller").unwrap();
    attach(&mut server, "session-1", &controller, &alice).unwrap();

    let input = frame(StandardFrameType::UserInput, "session-1");
    let executed = dispatch(
        &server,
        Request {
            frame: &input,
            caller: &alice,
            attachment: Some(&controller),
            attachment_generation: Some(1),
            mode: Some(AttachMode::Controller),
            now_millis: 2,
        },
    );
    assert!(matches!(
        executed,
        Ok(Outcome::Executed {
            outcome: raep_types::OperationResult::Rejected { ref code, .. }
        }) if code == "CAPABILITY_REQUIRED"
    ));

    let observer = AttachmentId::new("conn-observer").unwrap();
    let observer_frame = frame(StandardFrameType::SessionAttach, "session-1");
    dispatch(
        &server,
        Request {
            frame: &observer_frame,
            caller: &alice,
            attachment: Some(&observer),
            attachment_generation: None,
            mode: Some(AttachMode::Observer),
            now_millis: 2,
        },
    )
    .unwrap();
    let denied = dispatch(
        &server,
        Request {
            frame: &input,
            caller: &alice,
            attachment: Some(&observer),
            attachment_generation: Some(2),
            mode: Some(AttachMode::Observer),
            now_millis: 3,
        },
    )
    .unwrap_err();
    assert!(matches!(denied, ServerError::NotAuthorizedAttachment));
}

#[test]
fn a_duplicate_operation_does_not_repeat_its_effect() {
    let mut server = server();
    let alice = caller("alice");
    let controller = AttachmentId::new("conn-1").unwrap();
    attach(&mut server, "session-1", &controller, &alice).unwrap();
    let input = frame(StandardFrameType::UserInput, "session-1");
    let request = || Request {
        frame: &input,
        caller: &alice,
        attachment: Some(&controller),
        attachment_generation: Some(1),
        mode: Some(AttachMode::Controller),
        now_millis: 2,
    };
    let first = dispatch(&server, request());
    assert!(matches!(
        first,
        Ok(Outcome::Executed {
            outcome: raep_types::OperationResult::Rejected { ref code, .. }
        }) if code == "CAPABILITY_REQUIRED"
    ));
    let second = dispatch(&server, request()).unwrap();
    assert!(matches!(
        second,
        Outcome::Replayed {
            outcome: Some(raep_types::OperationResult::Rejected { code, .. })
        } if code == "CAPABILITY_REQUIRED"
    ));
    let handle = server.session("session-1").unwrap();
    let session = handle.lock();
    assert_eq!(session.delivery().high_water(), 0);
}

#[test]
fn an_unsupported_operation_is_never_executed() {
    let server = server();
    let alice = caller("alice");
    let unsupported = frame(StandardFrameType::SessionFork, "session-1");
    let error = dispatch(
        &server,
        Request {
            frame: &unsupported,
            caller: &alice,
            attachment: None,
            attachment_generation: None,
            mode: None,
            now_millis: 1,
        },
    )
    .unwrap_err();
    assert!(matches!(
        error,
        ServerError::CapabilityRequired(ref capability) if capability == "fork"
    ));
    assert_eq!(error.wire_code(), "CAPABILITY_REQUIRED");
    // No effect: no event was published and nothing attached.
    let handle = server.session("session-1").unwrap();
    let session = handle.lock();
    assert_eq!(session.delivery().high_water(), 0);
    assert!(session.attachments().is_empty());
}

#[test]
fn an_unattached_caller_cannot_control_a_session() {
    let server = server();
    let alice = caller("alice");
    let input = frame(StandardFrameType::UserInput, "session-1");
    let error = dispatch(
        &server,
        Request {
            frame: &input,
            caller: &alice,
            attachment: None,
            attachment_generation: None,
            mode: Some(AttachMode::Controller),
            now_millis: 1,
        },
    )
    .unwrap_err();
    assert!(matches!(error, ServerError::NotAuthorizedAttachment));
}

#[test]
fn independent_sessions_progress_independently() {
    use std::sync::mpsc;
    use std::thread;

    let server = server();
    let handle_a = server.session("session-a").unwrap();
    let handle_b = server.session("session-b").unwrap();
    let (locked_tx, locked_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();

    // Hold session A's lock while session B is fully served.
    let holder = thread::spawn(move || {
        let _guard = handle_a.lock();
        locked_tx.send(()).unwrap();
        release_rx.recv().unwrap();
    });
    locked_rx.recv().unwrap();
    let served_b = handle_b.lock().delivery_mut().emit(
        "session-b",
        StandardFrameType::SessionState,
        json!({}),
        1,
    );
    assert!(served_b.is_ok());
    release_tx.send(()).unwrap();
    holder.join().unwrap();
}

#[test]
fn the_session_directory_is_bounded() {
    let config = ServerConfig {
        max_sessions: 1,
        ..ServerConfig::default()
    };
    let server = ProtocolServer::without_runtime(config).unwrap();
    server.session("first").unwrap();
    let error = server.session("second").unwrap_err();
    assert!(matches!(error, ServerError::SessionLimit { max: 1 }));
}

#[test]
fn cancellation_without_a_known_runtime_execution_is_rejected() {
    let mut server = server();
    let alice = caller("alice");
    let controller = AttachmentId::new("conn-1").unwrap();
    attach(&mut server, "session-1", &controller, &alice).unwrap();
    let mut cancel = frame(StandardFrameType::CancelTurn, "session-1");
    cancel.payload = json!({"reason": "user"});
    cancel.turn_id = Some(raep_types::TurnId::new("turn-missing").unwrap());
    let run = || {
        let mut handle = server.session("session-1").unwrap();
        futures_lite_block_on(handle.dispatch::<raep_server::runtime::Absent, raep_server::runtime::Absent, raep_server::runtime::Absent, raep_server::runtime::Absent, raep_server::runtime::Absent, raep_server::runtime::Absent>(
            &raep_types::OperationCatalog::new(1),
            Request {
                frame: &cancel,
                caller: &alice,
                attachment: Some(&controller),
                attachment_generation: Some(1),
                mode: Some(AttachMode::Controller),
                now_millis: 2,
            },
            None,
        ))
    };
    assert!(matches!(
        run(),
        Ok(Outcome::Executed {
            outcome: raep_types::OperationResult::Rejected { code, retryable: false, .. }
        }) if code == "TURN_NOT_FOUND"
    ));
}
