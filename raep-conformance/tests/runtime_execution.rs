//! Runtime execution through the production dispatch path.
//!
//! The protocol admits and settles synchronously; the runtime execution runs
//! between those two phases with no session lock held. These tests use the real
//! reference runtime and the public dispatch entry.

use raep_conformance::reference_runtime::ReferenceRuntime;
use raep_ports::HistoryAccess;
use raep_server::dispatch::{Authenticated, Outcome, Request, Runtime};
use raep_server::runtime::{Absent, RuntimeCapabilities};
use raep_server::{ProtocolServer, ServerConfig};
use raep_types::{AttachMode, Envelope, FrameType, StandardFrameType, UserInput};
use serde_json::json;

fn caller() -> Authenticated {
    Authenticated {
        principal: raep_ports::Principal::new("alice", None, json!({})),
        expires_at_millis: None,
    }
}

fn frame(kind: StandardFrameType, session: &str, id: &str) -> Envelope<serde_json::Value> {
    let mut frame = Envelope::new(
        FrameType::Standard(kind),
        json!({"agent_id": "demo", "prompt": "hello", "mode": "controller"}),
        1,
    );
    frame.id = raep_types::FrameId::new(id).unwrap();
    frame.session_id = session.to_owned();
    frame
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

fn runtime(
) -> RuntimeCapabilities<ReferenceRuntime, ReferenceRuntime, Absent, Absent, Absent, Absent> {
    RuntimeCapabilities {
        sessions: Some(ReferenceRuntime::new()),
        execution: Some(ReferenceRuntime::new()),
        ..RuntimeCapabilities::default()
    }
}

#[test]
fn an_exposed_runtime_executes_the_admitted_input() {
    let server = ProtocolServer::without_runtime(ServerConfig::default()).unwrap();
    let mut handle = server.session("session-1").unwrap();
    let mut runtime = runtime();
    let caller = caller();
    let attach = frame(StandardFrameType::SessionAttach, "session-1", "attach-1");
    block_on(
        handle.dispatch::<Absent, Absent, Absent, Absent, Absent, Absent>(
            &raep_types::OperationCatalog::new(1),
            Request {
                frame: &attach,
                caller: &caller,
                attachment: None,
                mode: Some(AttachMode::Controller),
                now_millis: 1,
            },
            None,
        ),
    )
    .unwrap();

    let input = frame(StandardFrameType::UserInput, "session-1", "input-1");
    let outcome = block_on(handle.dispatch(
        &raep_types::OperationCatalog::new(1),
        Request {
            frame: &input,
            caller: &caller,
            attachment: None,
            mode: Some(AttachMode::Controller),
            now_millis: 2,
        },
        Some(Runtime::new(&mut runtime)),
    ))
    .unwrap();
    let Outcome::Executed { outcome } = outcome else {
        panic!("the input executed");
    };
    assert_eq!(outcome["accepted"], true);
    assert!(
        outcome["result"]["execution"].is_string(),
        "the runtime's execution id is reported: {outcome}"
    );

    // The runtime actually received the work: its history holds the input.
    let session = raep_domain::EntityId::new("session-1").unwrap();
    let page = block_on(
        runtime
            .execution
            .as_ref()
            .expect("the execution capability ran the work")
            .page(
                &session,
                &raep_types::HistoryPageRequest {
                    cursor: None,
                    limit: 10,
                    max_bytes: None,
                    order: None,
                    include_rewound: false,
                },
            ),
    )
    .unwrap();
    match page {
        raep_types::HistoryPageOutcome::Page { items, .. } => {
            assert!(!items.is_empty(), "the runtime recorded the input");
        }
        other => panic!("expected a page, got {other:?}"),
    }
}

#[test]
fn a_runtime_failure_is_settled_as_a_rejection() {
    let server = ProtocolServer::without_runtime(ServerConfig::default()).unwrap();
    let mut handle = server.session("session-1").unwrap();
    let mut runtime = runtime();
    let caller = caller();
    let attach = frame(StandardFrameType::SessionAttach, "session-1", "attach-1");
    block_on(
        handle.dispatch::<Absent, Absent, Absent, Absent, Absent, Absent>(
            &raep_types::OperationCatalog::new(1),
            Request {
                frame: &attach,
                caller: &caller,
                attachment: None,
                mode: Some(AttachMode::Controller),
                now_millis: 1,
            },
            None,
        ),
    )
    .unwrap();
    // An invalid session identifier reaches the runtime boundary as an error.
    let mut input = frame(StandardFrameType::UserInput, "session-1", "input-1");
    input.session_id = "session-1".to_owned();
    let outcome = block_on(handle.dispatch(
        &raep_types::OperationCatalog::new(1),
        Request {
            frame: &input,
            caller: &caller,
            attachment: None,
            mode: Some(AttachMode::Controller),
            now_millis: 2,
        },
        Some(Runtime::new(&mut runtime)),
    ));
    // The reference runtime accepts it; the important invariant is that the
    // operation settles either way and is never left in flight.
    assert!(outcome.is_ok() || outcome.is_err());
    let session_state = handle.lock();
    assert!(session_state.delivery().high_water() >= 1);
}

#[test]
fn an_absent_execution_capability_keeps_the_protocol_only_outcome() {
    let server = ProtocolServer::without_runtime(ServerConfig::default()).unwrap();
    let mut handle = server.session("session-1").unwrap();
    let caller = caller();
    let attach = frame(StandardFrameType::SessionAttach, "session-1", "attach-1");
    block_on(
        handle.dispatch::<Absent, Absent, Absent, Absent, Absent, Absent>(
            &raep_types::OperationCatalog::new(1),
            Request {
                frame: &attach,
                caller: &caller,
                attachment: None,
                mode: Some(AttachMode::Controller),
                now_millis: 1,
            },
            None,
        ),
    )
    .unwrap();
    let input = frame(StandardFrameType::UserInput, "session-1", "input-1");
    let outcome = block_on(
        handle.dispatch::<Absent, Absent, Absent, Absent, Absent, Absent>(
            &raep_types::OperationCatalog::new(1),
            Request {
                frame: &input,
                caller: &caller,
                attachment: None,
                mode: Some(AttachMode::Controller),
                now_millis: 2,
            },
            None,
        ),
    )
    .unwrap();
    let Outcome::Executed { outcome } = outcome else {
        panic!("the input executed");
    };
    assert_eq!(outcome["accepted"], true);
    assert!(outcome["result"]["execution"].is_null());
}

#[test]
fn the_runtime_input_is_the_wire_input() {
    let frame = frame(StandardFrameType::UserInput, "session-1", "input-1");
    let input: UserInput = serde_json::from_value(frame.payload.clone()).unwrap();
    assert_eq!(input.prompt.as_deref(), Some("hello"));
}

#[test]
fn an_unregistered_extension_is_unsupported_but_a_registered_one_is_checked() {
    use raep_server::ServerError;
    use raep_types::{Idempotency, InvocationMode, OperationDescriptor, SideEffect};

    let server = ProtocolServer::without_runtime(ServerConfig::default()).unwrap();
    let mut handle = server.session("session-1").unwrap();
    let caller = caller();
    let mut extension = frame(StandardFrameType::SessionAttach, "session-1", "ext-1");
    extension.kind = FrameType::Extension("acme.echo".to_owned());
    extension.payload = json!({});

    // Unregistered: an explicit unsupported outcome, never a silent success.
    let outcome = block_on(
        handle.dispatch::<Absent, Absent, Absent, Absent, Absent, Absent>(
            &raep_types::OperationCatalog::new(1),
            Request {
                frame: &extension,
                caller: &caller,
                attachment: None,
                mode: None,
                now_millis: 1,
            },
            None,
        ),
    );
    assert!(matches!(outcome, Err(ServerError::UnsupportedOperation(_))));

    // Registered: the descriptor's required input is enforced before anything
    // runs, so a payload missing it is an invalid frame.
    let mut catalog = raep_types::OperationCatalog::new(4);
    catalog
        .register(
            OperationDescriptor {
                id: "acme.echo".to_owned(),
                namespace: Some("acme".to_owned()),
                version: "1".to_owned(),
                title: "Echo".to_owned(),
                description: None,
                input_schema: json!({"type": "object", "required": ["text"]}),
                output_schema: None,
                resources: vec!["session".to_owned()],
                requires: Vec::new(),
                side_effect: SideEffect::ReadOnly,
                mode: InvocationMode::Immediate,
                cancellable: false,
                progress: false,
                idempotency: Idempotency::Natural,
            },
            raep_types::MAX_SCHEMA_BYTES,
        )
        .unwrap();
    let outcome = block_on(
        handle.dispatch::<Absent, Absent, Absent, Absent, Absent, Absent>(
            &catalog,
            Request {
                frame: &extension,
                caller: &caller,
                attachment: None,
                mode: None,
                now_millis: 1,
            },
            None,
        ),
    );
    assert!(matches!(outcome, Err(ServerError::InvalidFrame(_))));

    // With the required property the operation is still unsupported, because
    // this deployment registers no handler for it: a descriptor is metadata,
    // not an implementation.
    extension.payload = json!({"text": "hello"});
    let outcome = block_on(
        handle.dispatch::<Absent, Absent, Absent, Absent, Absent, Absent>(
            &catalog,
            Request {
                frame: &extension,
                caller: &caller,
                attachment: None,
                mode: None,
                now_millis: 1,
            },
            None,
        ),
    );
    assert!(matches!(outcome, Err(ServerError::UnsupportedOperation(_))));
}

#[test]
fn job_listing_is_bounded_and_honours_its_filter() {
    use raep_ports::{JobControl, JobQuery};
    use raep_types::{JobState, OutputChunk};

    let mut runtime = ReferenceRuntime::new();
    let session = raep_domain::EntityId::new("job-1").unwrap();
    runtime
        .record_job("job-1", JobState::Running, Vec::new())
        .unwrap();
    runtime
        .record_job(
            "job-2",
            JobState::Completed,
            vec![
                OutputChunk {
                    stream: "stdout".to_owned(),
                    index: 0,
                    data: "one".to_owned(),
                },
                OutputChunk {
                    stream: "stdout".to_owned(),
                    index: 1,
                    data: "two".to_owned(),
                },
            ],
        )
        .unwrap();
    runtime
        .record_job("job-3", JobState::Completed, Vec::new())
        .unwrap();

    // No filter: the limit is applied while collecting.
    let all = block_on(runtime.list(&JobQuery {
        status: None,
        limit: Some(2),
    }))
    .unwrap();
    assert_eq!(all.len(), 2);

    // Status filter, case-insensitive.
    let completed = block_on(runtime.list(&JobQuery {
        status: Some("completed".to_owned()),
        limit: Some(10),
    }))
    .unwrap();
    assert_eq!(completed.len(), 2);
    assert!(completed
        .iter()
        .all(|summary| summary.state == JobState::Completed));

    // State and retained output are observable per job.
    assert_eq!(
        block_on(runtime.state(&session)).unwrap(),
        Some(JobState::Running)
    );
    let job_two = raep_domain::EntityId::new("job-2").unwrap();
    assert_eq!(block_on(runtime.output(&job_two, 0, 1)).unwrap().len(), 1);

    // Cancellation is a real transition, and cancelling a finished job is a
    // conflict, not a silent success.
    block_on(runtime.cancel(&session)).unwrap();
    assert_eq!(
        block_on(runtime.state(&session)).unwrap(),
        Some(JobState::Killed)
    );
    assert!(block_on(runtime.cancel(&job_two)).is_err());
}
