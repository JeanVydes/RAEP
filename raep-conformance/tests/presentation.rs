//! Operational presentation: a runtime publishes a view, a client discovers
//! it, the revision changes, and an action is authorized through the ordinary
//! operation path.

use raep_conformance::reference_runtime::ReferenceRuntime;
use raep_ports::PresentationAccess;
use raep_server::dispatch::{Authenticated, Outcome, Request};
use raep_server::runtime::Absent;
use raep_server::{ProtocolServer, ServerConfig};
use raep_types::{AttachMode, Envelope, FrameType, StandardFrameType};
use raep_types::{Component, PresentationLimits, StatusLevel, ValidatedView, View, ViewOutcome};
use serde_json::json;

fn view(revision: u64) -> View {
    View {
        id: "view-1".to_owned(),
        resource: "session-1".to_owned(),
        revision,
        title: Some("Build status".to_owned()),
        accessible_label: Some("Build status for the session".to_owned()),
        root: Component::Status {
            level: StatusLevel::Success,
            text: format!("revision {revision}"),
        },
        metadata: Default::default(),
        fallback: Some(Box::new(Component::Text {
            text: "build status".to_owned(),
        })),
    }
}

fn block_on<T>(future: impl std::future::Future<Output = T>) -> T {
    let mut future = std::pin::pin!(future);
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    loop {
        match future.as_mut().poll(&mut context) {
            std::task::Poll::Ready(value) => return value,
            std::task::Poll::Pending => std::thread::yield_now(),
        }
    }
}

#[test]
fn a_client_discovers_a_view_and_sees_its_revision_change() {
    let mut runtime = ReferenceRuntime::new();
    // No view yet.
    assert_eq!(
        block_on(runtime.view("session-1", None)).unwrap(),
        ViewOutcome::NotFound
    );

    runtime.publish_view("session-1", 1, view(1)).unwrap();
    let first = block_on(runtime.view("session-1", None)).unwrap();
    let ViewOutcome::Current { view: current } = &first else {
        panic!("the current view is returned");
    };
    assert_eq!(current.as_view().revision, 1);

    // A client that already holds revision 1 is told nothing changed.
    assert_eq!(
        block_on(runtime.view("session-1", Some(1))).unwrap(),
        ViewOutcome::NotModified { revision: 1 }
    );

    runtime.publish_view("session-1", 2, view(2)).unwrap();
    let second = block_on(runtime.view("session-1", Some(1))).unwrap();
    let ViewOutcome::Current { view: current } = &second else {
        panic!("the newer revision is returned");
    };
    assert_eq!(current.as_view().revision, 2);
}

#[test]
fn a_stale_view_cannot_overwrite_a_newer_one() {
    let mut runtime = ReferenceRuntime::new();
    runtime.publish_view("session-1", 2, view(2)).unwrap();
    assert!(runtime.publish_view("session-1", 1, view(1)).is_err());
    let current = block_on(runtime.view("session-1", None)).unwrap();
    let ViewOutcome::Current { view } = current else {
        panic!("a current view exists");
    };
    assert_eq!(view.as_view().revision, 2);
}

#[test]
fn a_view_that_violates_the_bounds_is_unavailable_not_truncated() {
    let mut runtime = ReferenceRuntime::new();
    let mut oversized = view(1);
    // Far beyond the default string bound: the runtime answers Unavailable
    // instead of silently cutting the text.
    oversized.root = Component::Text {
        text: "x".repeat(PresentationLimits::default().max_string_chars + 1),
    };
    runtime.publish_view("session-1", 1, oversized).unwrap();
    assert_eq!(
        block_on(runtime.view("session-1", None)).unwrap(),
        ViewOutcome::Unavailable { retryable: false }
    );
}

#[test]
fn a_view_carries_no_authority_and_actions_use_the_operation_path() {
    let server = ProtocolServer::without_runtime(ServerConfig::default()).unwrap();
    let mut handle = server.session("session-1").unwrap();
    let caller = Authenticated {
        principal: raep_ports::Principal::new("alice", None, json!({})),
        expires_at_millis: None,
    };
    let attach = {
        let mut frame = Envelope::new(
            FrameType::Standard(StandardFrameType::SessionAttach),
            json!({"agent_id": "demo", "mode": "controller"}),
            1,
        );
        frame.id = raep_types::FrameId::new("attach-1").unwrap();
        frame.session_id = "session-1".to_owned();
        frame
    };
    block_on(
        handle.dispatch::<Absent, Absent, Absent, Absent, Absent, Absent>(
            &raep_types::OperationCatalog::new(1),
            Request {
                frame: &attach,
                caller: &caller,
                attachment: None,
                attachment_generation: None,
                mode: Some(AttachMode::Controller),
                now_millis: 1,
            },
            None,
        ),
    )
    .unwrap();

    // A view whose action names an operation does not grant anything: the
    // action is only a hint, and the operation still goes through admission.
    let action_view = View {
        id: "view-2".to_owned(),
        resource: "session-1".to_owned(),
        revision: 1,
        title: None,
        accessible_label: None,
        root: Component::Action {
            operation: "session.detach".to_owned(),
            label: "Detach".to_owned(),
            enabled: true,
        },
        metadata: Default::default(),
        fallback: None,
    };
    ValidatedView::new(action_view, &PresentationLimits::default()).unwrap();

    // An unavailable optional profile is still rejected even though a view offered it.
    let mut unsupported = attach.clone();
    unsupported.id = raep_types::FrameId::new("fork-1").unwrap();
    unsupported.kind = FrameType::Standard(StandardFrameType::SessionFork);
    let outcome = block_on(
        handle.dispatch::<Absent, Absent, Absent, Absent, Absent, Absent>(
            &raep_types::OperationCatalog::new(1),
            Request {
                frame: &unsupported,
                caller: &caller,
                attachment: None,
                attachment_generation: None,
                mode: Some(AttachMode::Controller),
                now_millis: 2,
            },
            None,
        ),
    );
    assert!(matches!(
        outcome,
        Err(raep_server::ServerError::CapabilityRequired(capability)) if capability == "fork"
    ));
    let _ = Outcome::InFlight;
}

#[test]
fn a_configuration_change_is_conditional_on_its_revision() {
    use raep_ports::{Configuration, ConfigurationChange, ConfigurationOutcome};
    let runtime = ReferenceRuntime::new();
    let session = raep_domain::EntityId::new("session-1").unwrap();
    let first = block_on(runtime.apply(
        &session,
        ConfigurationChange {
            expected_revision: Some(0),
            override_value: json!({"sampling": {"temperature": 0.2}}),
            apply_now: true,
        },
    ))
    .unwrap();
    assert_eq!(first, ConfigurationOutcome::Applied { revision: 1 });

    // A caller that read revision 0 must not overwrite revision 1.
    let stale = block_on(runtime.apply(
        &session,
        ConfigurationChange {
            expected_revision: Some(0),
            override_value: json!({"sampling": {"temperature": 0.9}}),
            apply_now: true,
        },
    ))
    .unwrap();
    assert_eq!(stale, ConfigurationOutcome::Conflict { current: 1 });

    // The effective snapshot carries the revision it belongs to.
    let snapshot = block_on(runtime.effective(&session)).unwrap();
    assert_eq!(snapshot.revision, 1);
    assert_eq!(snapshot.value["sampling"]["temperature"], 0.2);

    // Every rejected field is reported, and nothing is applied.
    let rejected = block_on(runtime.apply(
        &session,
        ConfigurationChange {
            expected_revision: Some(1),
            override_value: json!({"sampling": {"temperature": 0.1}, "unknown": 1}),
            apply_now: true,
        },
    ))
    .unwrap();
    assert_eq!(
        rejected,
        ConfigurationOutcome::Unsupported {
            fields: vec!["unknown".to_owned()]
        }
    );
    assert_eq!(block_on(runtime.effective(&session)).unwrap().revision, 1);

    // A deferred change does not advance the revision until it activates.
    let deferred = block_on(runtime.apply(
        &session,
        ConfigurationChange {
            expected_revision: Some(1),
            override_value: json!({"reasoning": {"effort": "low"}}),
            apply_now: false,
        },
    ))
    .unwrap();
    assert_eq!(deferred, ConfigurationOutcome::Deferred { revision: 1 });
    assert_eq!(block_on(runtime.effective(&session)).unwrap().revision, 1);
}
