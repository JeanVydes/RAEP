//! Production-path acceptance: the protocol server's single dispatch entry.
//!
//! These tests use only the public API a carrier uses - a session handle and
//! [`raep_server::dispatch::Request`] - never a private field or a helper that
//! bypasses admission.

use raep_server::attachments::AttachmentId;
use raep_server::dispatch::{Authenticated, Outcome, Request};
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
    let mut frame = Envelope::new(
        FrameType::Standard(kind),
        json!({"agent_id": "demo", "prompt": "hello"}),
        1,
    );
    frame.session_id = session.to_owned();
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
    server.dispatch(Request {
        frame: &frame,
        caller,
        attachment: Some(attachment),
        mode: Some(AttachMode::Controller),
        now_millis: 1,
    })
}

#[test]
fn a_controller_can_submit_input_and_an_observer_cannot() {
    let mut server = server();
    let alice = caller("alice");
    let controller = AttachmentId::new("conn-controller").unwrap();
    attach(&mut server, "session-1", &controller, &alice).unwrap();

    let input = frame(StandardFrameType::UserInput, "session-1");
    let executed = server
        .dispatch(Request {
            frame: &input,
            caller: &alice,
            attachment: Some(&controller),
            mode: Some(AttachMode::Controller),
            now_millis: 2,
        })
        .unwrap();
    assert!(matches!(executed, Outcome::Executed { .. }));

    let observer = AttachmentId::new("conn-observer").unwrap();
    let observer_frame = frame(StandardFrameType::SessionAttach, "session-1");
    server
        .dispatch(Request {
            frame: &observer_frame,
            caller: &alice,
            attachment: Some(&observer),
            mode: Some(AttachMode::Observer),
            now_millis: 2,
        })
        .unwrap();
    let denied = server
        .dispatch(Request {
            frame: &input,
            caller: &alice,
            attachment: Some(&observer),
            mode: Some(AttachMode::Observer),
            now_millis: 3,
        })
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
        mode: Some(AttachMode::Controller),
        now_millis: 2,
    };
    let first = server.dispatch(request()).unwrap();
    let Outcome::Executed { outcome } = first else {
        panic!("the first operation executes");
    };
    let second = server.dispatch(request()).unwrap();
    assert!(matches!(
        second,
        Outcome::Replayed { .. } | Outcome::InFlight
    ));
    let handle = server.session("session-1").unwrap();
    let session = handle.lock();
    // One accepted input produced exactly one sequenced event.
    assert_eq!(session.delivery().high_water(), 1);
    assert!(outcome.get("seq").is_some());
}

#[test]
fn an_unsupported_operation_is_never_executed() {
    let mut server = server();
    let alice = caller("alice");
    let unsupported = frame(StandardFrameType::SessionFork, "session-1");
    let error = server
        .dispatch(Request {
            frame: &unsupported,
            caller: &alice,
            attachment: None,
            mode: None,
            now_millis: 1,
        })
        .unwrap_err();
    assert!(matches!(error, ServerError::UnsupportedOperation(_)));
    assert_eq!(error.wire_code(), "UNKNOWN_TYPE");
    assert!(!server.has_session("session-1") || server.session_count() == 0);
}

#[test]
fn an_unattached_caller_cannot_control_a_session() {
    let mut server = server();
    let alice = caller("alice");
    let input = frame(StandardFrameType::UserInput, "session-1");
    let error = server
        .dispatch(Request {
            frame: &input,
            caller: &alice,
            attachment: None,
            mode: Some(AttachMode::Controller),
            now_millis: 1,
        })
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
