//! Runtime execution through the production dispatch path.
//!
//! The protocol admits and settles synchronously; the runtime execution runs
//! between those two phases with no session lock held. These tests use the real
//! reference runtime and the public dispatch entry.

use raep_conformance::reference_runtime::ReferenceRuntime;
use raep_ports::{BoxFuture, ExecutionId, HistoryAccess, SessionAccess};
use raep_server::attachments::AttachmentId;
use raep_server::dispatch::{Authenticated, Outcome, Request, Runtime};
use raep_server::runtime::{Absent, RuntimeCapabilities};
use raep_server::{CarrierProtocolServer, ProtocolServer, ServerConfig};
use raep_types::{AttachMode, Envelope, FrameType, StandardFrameType, UserInput};
use serde_json::json;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

fn caller() -> Authenticated {
    Authenticated {
        principal: raep_ports::Principal::new("alice", None, json!({})),
        expires_at_millis: None,
    }
}

fn controller_attachment() -> AttachmentId {
    AttachmentId::new("attach-1").unwrap()
}

fn frame(kind: StandardFrameType, session: &str, id: &str) -> Envelope<serde_json::Value> {
    let payload = match &kind {
        StandardFrameType::SessionAttach => json!({"agent_id": "demo", "mode": "controller"}),
        StandardFrameType::UserInput => json!({"prompt": "hello"}),
        StandardFrameType::CancelTurn => json!({"reason": "test cancellation"}),
        _ => json!({}),
    };
    let mut frame = Envelope::new(FrameType::Standard(kind), payload, 1);
    frame.id = raep_types::FrameId::new(id).unwrap();
    frame.session_id = session.to_owned();
    frame.turn_id = Some(raep_types::TurnId::new("turn-1").unwrap());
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
) -> RuntimeCapabilities<ReferenceRuntime, ReferenceRuntime, Absent, ReferenceRuntime, Absent, Absent>
{
    let runtime = ReferenceRuntime::new();
    RuntimeCapabilities::shared(
        Some(runtime.clone()),
        Some(runtime.clone()),
        None,
        Some(runtime),
        None,
        None,
        None,
    )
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
                attachment_generation: None,
                mode: Some(AttachMode::Controller),
                now_millis: 1,
            },
            None,
        ),
    )
    .unwrap();

    let controller = controller_attachment();
    let input = frame(StandardFrameType::UserInput, "session-1", "input-1");
    let outcome = block_on(handle.dispatch(
        &raep_types::OperationCatalog::new(1),
        Request {
            frame: &input,
            caller: &caller,
            attachment: Some(&controller),
            attachment_generation: Some(1),
            mode: Some(AttachMode::Controller),
            now_millis: 2,
        },
        Some(Runtime::new(&mut runtime)),
    ))
    .unwrap();
    let Outcome::Executed { outcome } = outcome else {
        panic!("the input executed");
    };
    let raep_types::OperationResult::UserInputAccepted { execution_id, .. } = outcome else {
        panic!("the accepted input reports its execution identity");
    };
    assert_eq!(execution_id, "execution-1");

    // The runtime actually received the work: its history holds the input.
    let session = raep_domain::EntityId::new("session-1").unwrap();
    let request = raep_types::HistoryPageRequest {
        cursor: None,
        limit: 10,
        max_bytes: None,
        order: None,
        include_rewound: false,
    };
    let page = block_on(
        runtime
            .history
            .as_ref()
            .expect("the history capability shares runtime state")
            .page(&session, &request),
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
fn a_settled_cancel_retry_replays_before_turn_mapping_lookup() {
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
                attachment_generation: None,
                mode: Some(AttachMode::Controller),
                now_millis: 1,
            },
            None,
        ),
    )
    .unwrap();

    let attachment = controller_attachment();
    let input = frame(StandardFrameType::UserInput, "session-1", "input-cancel");
    let accepted = block_on(handle.dispatch(
        &raep_types::OperationCatalog::new(1),
        Request {
            frame: &input,
            caller: &caller,
            attachment: Some(&attachment),
            attachment_generation: Some(1),
            mode: Some(AttachMode::Controller),
            now_millis: 2,
        },
        Some(Runtime::new(&mut runtime)),
    ))
    .unwrap();
    let Outcome::Executed {
        outcome: raep_types::OperationResult::UserInputAccepted { execution_id, .. },
    } = accepted
    else {
        panic!("input was accepted");
    };

    let cancel = frame(StandardFrameType::CancelTurn, "session-1", "cancel-exact");
    let request = || Request {
        frame: &cancel,
        caller: &caller,
        attachment: Some(&attachment),
        attachment_generation: Some(1),
        mode: Some(AttachMode::Controller),
        now_millis: 3,
    };
    let cancelled = block_on(handle.dispatch(
        &raep_types::OperationCatalog::new(1),
        request(),
        Some(Runtime::new(&mut runtime)),
    ))
    .unwrap();
    assert!(matches!(
        cancelled,
        Outcome::Executed {
            outcome: raep_types::OperationResult::CancellationRequested { .. }
        }
    ));

    let execution = ExecutionId::new(execution_id).unwrap();
    assert!(handle.lock().finish_execution_mapping("turn-1", &execution));
    let replay = block_on(handle.dispatch(
        &raep_types::OperationCatalog::new(1),
        request(),
        Some(Runtime::new(&mut runtime)),
    ))
    .unwrap();
    assert!(matches!(
        replay,
        Outcome::Replayed {
            outcome: Some(raep_types::OperationResult::CancellationRequested { .. })
        }
    ));
}

#[derive(Clone)]
struct JoinedExecution {
    submissions: Arc<AtomicUsize>,
    ready: Arc<tokio::sync::Notify>,
}

impl raep_ports::ExecutionControl for JoinedExecution {
    type Error = raep_ports::RuntimeError;

    fn submit<'a>(
        &'a self,
        _session: &'a raep_domain::EntityId,
        _input: UserInput,
    ) -> BoxFuture<'a, Result<ExecutionId, Self::Error>> {
        self.submissions.fetch_add(1, Ordering::SeqCst);
        self.ready.notify_waiters();
        Box::pin(async {
            ExecutionId::new("joined-execution").map_err(|error| raep_ports::RuntimeError::Failed {
                message: error.to_string(),
                retryable: false,
            })
        })
    }

    fn submit_idempotent<'a>(
        &'a self,
        session: &'a raep_domain::EntityId,
        input: UserInput,
        _key: &'a raep_core::OperationKey,
        _fingerprint: &'a raep_core::Fingerprint,
    ) -> BoxFuture<'a, Result<ExecutionId, Self::Error>> {
        self.submit(session, input)
    }

    fn steer<'a>(
        &'a self,
        _execution: &'a ExecutionId,
        _input: UserInput,
        _key: &'a raep_core::OperationKey,
        _fingerprint: &'a raep_core::Fingerprint,
    ) -> BoxFuture<'a, Result<raep_types::SteeringState, Self::Error>> {
        Box::pin(async { Err(raep_ports::RuntimeError::Unsupported) })
    }

    fn cancel<'a>(
        &'a self,
        _execution: &'a ExecutionId,
        _request: raep_types::CancelTurn,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async { Err(raep_ports::RuntimeError::Unsupported) })
    }
}

impl raep_ports::ExecutionObservationPort for JoinedExecution {
    type Error = raep_ports::RuntimeError;

    fn next<'a>(
        &'a self,
        _execution: &'a ExecutionId,
        after_cursor: u64,
    ) -> raep_ports::ExecutionObservationFuture<'a, Self::Error> {
        Box::pin(async move {
            if after_cursor == 0 {
                loop {
                    let ready = self.ready.notified();
                    tokio::pin!(ready);
                    ready.as_mut().enable();
                    if self.submissions.load(Ordering::SeqCst) >= 2 {
                        break;
                    }
                    ready.await;
                }
                return Ok(Some((
                    1,
                    raep_ports::ExecutionObservation::Lifecycle(
                        raep_types::ExecutionLifecycle::Active,
                    ),
                )));
            }
            if after_cursor == 1 {
                return Ok(Some((
                    2,
                    raep_ports::ExecutionObservation::Usage(raep_types::UsageObservation {
                        input_tokens: Some(raep_types::Measured {
                            value: 17,
                            source: raep_types::UsageSource::Provider,
                        }),
                        ..raep_types::UsageObservation::default()
                    }),
                )));
            }
            if after_cursor == 2 {
                return Ok(Some((
                    3,
                    raep_ports::ExecutionObservation::Settled(
                        raep_types::ExecutionOutcome::Completed {
                            stop_reason: Some("joined work completed".to_owned()),
                        },
                    ),
                )));
            }
            Ok(None)
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn joined_execution_turns_observe_independent_replayable_cursors() {
    use raep_server::CarrierProtocolServer;

    let reference = ReferenceRuntime::new();
    raep_ports::SessionAccess::create(&reference, "demo", "join-seed", "join-fingerprint")
        .await
        .unwrap();
    let joined = JoinedExecution {
        submissions: Arc::new(AtomicUsize::new(0)),
        ready: Arc::new(tokio::sync::Notify::new()),
    };
    let capabilities = RuntimeCapabilities::<
        ReferenceRuntime,
        JoinedExecution,
        JoinedExecution,
        Absent,
        Absent,
        Absent,
    >::shared(
        Some(reference),
        Some(joined.clone()),
        Some(joined),
        None,
        None,
        None,
        None,
    );
    let server = ProtocolServer::with_runtime(ServerConfig::default(), capabilities).unwrap();
    assert!(server.capabilities().iter().any(|name| name == "usage"));
    let mut handle = server.open_session("session-1").await.unwrap();
    let caller = caller();
    let attachment = controller_attachment();
    let attach = frame(StandardFrameType::SessionAttach, "session-1", "attach-1");
    let attached = server
        .dispatch(
            &mut handle,
            Request {
                frame: &attach,
                caller: &caller,
                attachment: None,
                attachment_generation: None,
                mode: Some(AttachMode::Controller),
                now_millis: 1,
            },
            None,
        )
        .await
        .unwrap();
    assert!(matches!(attached, Outcome::Attached { .. }));

    for (id, turn) in [("join-input-1", "turn-1"), ("join-input-2", "turn-2")] {
        let mut input = frame(StandardFrameType::UserInput, "session-1", id);
        input.turn_id = Some(raep_types::TurnId::new(turn).unwrap());
        let outcome = server
            .dispatch(
                &mut handle,
                Request {
                    frame: &input,
                    caller: &caller,
                    attachment: Some(&attachment),
                    attachment_generation: Some(1),
                    mode: Some(AttachMode::Controller),
                    now_millis: 2,
                },
                None,
            )
            .await
            .unwrap();
        assert!(matches!(outcome, Outcome::Executed { .. }));
    }

    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if handle.lock().delivery().high_water() >= 8 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("both joined turns receive both observations");
    let observations: Vec<_> = handle
        .events_after(0, 8, 16_384)
        .unwrap()
        .into_iter()
        .filter(|event| event.kind == FrameType::Standard(StandardFrameType::ExecutionObservation))
        .collect();
    assert_eq!(observations.len(), 6);
    for turn in ["turn-1", "turn-2"] {
        let matching: Vec<_> = observations
            .iter()
            .filter(|event| {
                event
                    .turn_id
                    .as_ref()
                    .is_some_and(|value| value.as_str() == turn)
            })
            .collect();
        assert_eq!(matching.len(), 3, "all three events belong to {turn}");
        assert_eq!(matching[0].payload["observation"]["kind"], "lifecycle");
        assert_eq!(matching[1].payload["observation"]["kind"], "usage");
        assert_eq!(
            matching[1].payload["observation"]["input_tokens"]["value"],
            17
        );
        assert_eq!(matching[2].payload["observation"]["kind"], "settled");
    }
}

#[test]
fn a_runtime_failure_is_settled_as_a_rejection() {
    let server = ProtocolServer::without_runtime(ServerConfig::default()).unwrap();
    let mut handle = server.session("session-1").unwrap();
    let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let reference = ReferenceRuntime::new();
    let mut runtime = RuntimeCapabilities::<
        ReferenceRuntime,
        RejectingExecution,
        Absent,
        ReferenceRuntime,
        Absent,
        Absent,
    >::shared(
        Some(reference.clone()),
        Some(RejectingExecution {
            calls: calls.clone(),
        }),
        None,
        Some(reference),
        None,
        None,
        None,
    );
    let caller = caller();
    let attach = frame(StandardFrameType::SessionAttach, "session-1", "attach-1");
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
    let controller = controller_attachment();
    let input = frame(StandardFrameType::UserInput, "session-1", "input-1");
    let outcome = block_on(handle.dispatch(
        &raep_types::OperationCatalog::new(1),
        Request {
            frame: &input,
            caller: &caller,
            attachment: Some(&controller),
            attachment_generation: Some(1),
            mode: Some(AttachMode::Controller),
            now_millis: 2,
        },
        Some(Runtime::new(&mut runtime)),
    ));
    assert!(matches!(
        outcome,
        Ok(Outcome::Executed {
            outcome: raep_types::OperationResult::Rejected { .. }
        })
    ));
    let replay = block_on(handle.dispatch(
        &raep_types::OperationCatalog::new(1),
        Request {
            frame: &input,
            caller: &caller,
            attachment: Some(&controller),
            attachment_generation: Some(1),
            mode: Some(AttachMode::Controller),
            now_millis: 3,
        },
        Some(Runtime::new(&mut runtime)),
    ))
    .unwrap();
    assert!(matches!(
        replay,
        Outcome::Replayed {
            outcome: Some(raep_types::OperationResult::Rejected { .. })
        }
    ));
    assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    let session_state = handle.lock();
    assert_eq!(session_state.delivery().high_water(), 0);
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
                attachment_generation: None,
                mode: Some(AttachMode::Controller),
                now_millis: 1,
            },
            None,
        ),
    )
    .unwrap();
    let controller = controller_attachment();
    let input = frame(StandardFrameType::UserInput, "session-1", "input-1");
    let outcome = block_on(
        handle.dispatch::<Absent, Absent, Absent, Absent, Absent, Absent>(
            &raep_types::OperationCatalog::new(1),
            Request {
                frame: &input,
                caller: &caller,
                attachment: Some(&controller),
                attachment_generation: Some(1),
                mode: Some(AttachMode::Controller),
                now_millis: 2,
            },
            None,
        ),
    );
    assert!(matches!(
        outcome,
        Ok(Outcome::Executed {
            outcome: raep_types::OperationResult::Rejected { code, .. }
        }) if code == "CAPABILITY_REQUIRED"
    ));
}

#[derive(Clone)]
struct RejectingExecution {
    calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl raep_ports::ExecutionControl for RejectingExecution {
    type Error = raep_ports::RuntimeError;

    fn submit<'a>(
        &'a self,
        _session: &'a raep_domain::EntityId,
        _input: UserInput,
    ) -> BoxFuture<'a, Result<ExecutionId, Self::Error>> {
        Box::pin(async move {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Err(raep_ports::RuntimeError::Failed {
                message: "scripted definite rejection".to_owned(),
                retryable: false,
            })
        })
    }

    fn submit_idempotent<'a>(
        &'a self,
        session: &'a raep_domain::EntityId,
        input: UserInput,
        _key: &'a raep_core::OperationKey,
        _fingerprint: &'a raep_core::Fingerprint,
    ) -> BoxFuture<'a, Result<ExecutionId, Self::Error>> {
        self.submit(session, input)
    }

    fn steer<'a>(
        &'a self,
        _execution: &'a ExecutionId,
        _input: UserInput,
        _key: &'a raep_core::OperationKey,
        _fingerprint: &'a raep_core::Fingerprint,
    ) -> BoxFuture<'a, Result<raep_types::SteeringState, Self::Error>> {
        Box::pin(async { Ok(raep_types::SteeringState::Accepted) })
    }

    fn cancel<'a>(
        &'a self,
        _execution: &'a ExecutionId,
        _request: raep_types::CancelTurn,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async { Ok(()) })
    }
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
    let attach_frame = frame(StandardFrameType::SessionAttach, "session-1", "attach-1");
    block_on(
        handle.dispatch::<Absent, Absent, Absent, Absent, Absent, Absent>(
            &raep_types::OperationCatalog::new(1),
            Request {
                frame: &attach_frame,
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
    let attachment = controller_attachment();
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
                attachment: Some(&attachment),
                attachment_generation: Some(1),
                mode: Some(AttachMode::Controller),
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
                attachment: Some(&attachment),
                attachment_generation: Some(1),
                mode: Some(AttachMode::Controller),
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
                attachment: Some(&attachment),
                attachment_generation: Some(1),
                mode: Some(AttachMode::Controller),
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
    let resource = raep_domain::EntityId::new("session-1").unwrap();
    let job_one = raep_domain::EntityId::new("job-1").unwrap();
    runtime
        .record_job("session-1", "job-1", JobState::Running, Vec::new())
        .unwrap();
    runtime
        .record_job(
            "session-1",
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
        .record_job("session-1", "job-3", JobState::Completed, Vec::new())
        .unwrap();

    // No filter: the limit is applied while collecting.
    let all = block_on(runtime.list(&JobQuery {
        resource: resource.clone(),
        status: None,
        limit: Some(2),
    }))
    .unwrap();
    assert_eq!(all.len(), 2);

    // Status filter, case-insensitive.
    let completed = block_on(runtime.list(&JobQuery {
        resource: resource.clone(),
        status: Some(vec!["completed".to_owned()]),
        limit: Some(10),
    }))
    .unwrap();
    assert_eq!(completed.len(), 2);
    assert!(completed
        .iter()
        .all(|summary| summary.state == JobState::Completed));

    // State and retained output are observable per job.
    assert_eq!(
        block_on(runtime.state(&resource, &job_one)).unwrap(),
        Some(JobState::Running)
    );
    let job_two = raep_domain::EntityId::new("job-2").unwrap();
    assert_eq!(
        block_on(runtime.output(&resource, &job_two, 0, 1)).unwrap(),
        raep_ports::JobOutput::Available(vec![OutputChunk {
            stream: "stdout".to_owned(),
            index: 0,
            data: "one".to_owned(),
        }])
    );

    // Cancellation is a real transition, and cancelling a finished job is a
    // conflict, not a silent success.
    let cancel_key = raep_core::OperationKey::new("alice", "session-1", "cancel-1").unwrap();
    let cancel_fingerprint = raep_core::Fingerprint::new("cancel-fp-1").unwrap();
    let cancelled = block_on(runtime.cancel(
        &resource,
        &job_one,
        Some("test cancellation"),
        5_000,
        &cancel_key,
        &cancel_fingerprint,
    ))
    .unwrap();
    let retried = block_on(runtime.cancel(
        &resource,
        &job_one,
        Some("test cancellation"),
        5_000,
        &cancel_key,
        &cancel_fingerprint,
    ))
    .unwrap();
    assert_eq!(retried, cancelled);
    assert_eq!(cancelled.status, JobState::Killed);
    assert_eq!(
        block_on(runtime.state(&resource, &job_one)).unwrap(),
        Some(JobState::Killed)
    );
    let completed_job_key = raep_core::OperationKey::new("alice", "session-1", "cancel-2").unwrap();
    assert!(block_on(runtime.cancel(
        &resource,
        &job_two,
        None,
        5_000,
        &completed_job_key,
        &raep_core::Fingerprint::new("cancel-fp-2").unwrap(),
    ))
    .is_err());
    let other_resource = raep_domain::EntityId::new("session-2").unwrap();
    assert_eq!(
        block_on(runtime.state(&other_resource, &job_one)).unwrap(),
        None
    );
}

#[tokio::test]
async fn job_read_operations_are_session_scoped_and_use_standard_response_frames() {
    use raep_server::CarrierProtocolServer;
    use raep_types::{JobState, OutputChunk};

    let mut jobs = ReferenceRuntime::new();
    jobs.clone()
        .record_job(
            "session-1",
            "job-1",
            JobState::Running,
            vec![OutputChunk {
                stream: "stdout".to_owned(),
                index: 0,
                data: "hello".to_owned(),
            }],
        )
        .unwrap();
    let capabilities = RuntimeCapabilities::<
        Absent,
        Absent,
        Absent,
        Absent,
        Absent,
        ReferenceRuntime,
    >::shared(None, None, None, None, None, Some(jobs.clone()), None)
    .with_jobs_support()
    .unwrap();
    let server = ProtocolServer::with_runtime(ServerConfig::default(), capabilities).unwrap();
    let caller = caller();
    let attachment = AttachmentId::new("job-attach").unwrap();
    let mut handle = server.session("session-1").unwrap();
    let mut attach = frame(StandardFrameType::SessionAttach, "session-1", "job-attach");
    attach.payload = json!({"agent_id":"demo", "mode":"observer"});
    let attached = server
        .dispatch(
            &mut handle,
            Request {
                frame: &attach,
                caller: &caller,
                attachment: None,
                attachment_generation: None,
                mode: Some(AttachMode::Observer),
                now_millis: 1,
            },
            None,
        )
        .await
        .unwrap();
    let generation = match attached {
        Outcome::Attached { generation, .. } => generation,
        other => panic!("unexpected attachment outcome: {other:?}"),
    };

    let mut get = frame(StandardFrameType::JobGet, "session-1", "job-get");
    get.payload = json!({"job_id":"job-1", "from_index":0});
    let state = server
        .dispatch(
            &mut handle,
            Request {
                frame: &get,
                caller: &caller,
                attachment: Some(&attachment),
                attachment_generation: Some(generation),
                mode: Some(AttachMode::Observer),
                now_millis: 2,
            },
            None,
        )
        .await
        .unwrap();
    assert!(matches!(
        state,
        Outcome::Response {
            kind: StandardFrameType::JobState,
            ref payload,
        } if payload["output"] == "hello" && payload["status"] == "RUNNING"
    ));

    let mut list = frame(StandardFrameType::JobList, "session-1", "job-list");
    list.payload = json!({"status":["RUNNING"], "limit":10});
    let listed = server
        .dispatch(
            &mut handle,
            Request {
                frame: &list,
                caller: &caller,
                attachment: Some(&attachment),
                attachment_generation: Some(generation),
                mode: Some(AttachMode::Observer),
                now_millis: 3,
            },
            None,
        )
        .await
        .unwrap();
    assert!(matches!(
        listed,
        Outcome::Response {
            kind: StandardFrameType::JobListResult,
            ref payload,
        } if payload["jobs"].as_array().is_some_and(|jobs| jobs.len() == 1)
    ));

    jobs.expire_job_output("session-1", "job-1");
    let mut expired_get = frame(StandardFrameType::JobGet, "session-1", "job-output-expired");
    expired_get.payload = json!({"job_id":"job-1", "from_index":0});
    let expired = server
        .dispatch(
            &mut handle,
            Request {
                frame: &expired_get,
                caller: &caller,
                attachment: Some(&attachment),
                attachment_generation: Some(generation),
                mode: Some(AttachMode::Observer),
                now_millis: 4,
            },
            None,
        )
        .await;
    assert!(matches!(
        expired,
        Err(raep_server::ServerError::JobOutputExpired)
    ));
}

#[tokio::test]
async fn cancel_job_is_idempotent_and_publishes_a_correlated_terminal_event() {
    use raep_server::CarrierProtocolServer;
    use raep_types::{FrameType, JobState};

    let jobs = ReferenceRuntime::new();
    jobs.clone()
        .record_job("session-1", "job-1", JobState::Running, Vec::new())
        .unwrap();
    let capabilities = RuntimeCapabilities::<
        Absent,
        Absent,
        Absent,
        Absent,
        Absent,
        ReferenceRuntime,
    >::shared(None, None, None, None, None, Some(jobs), None)
    .with_jobs_support()
    .unwrap();
    let server = ProtocolServer::with_runtime(ServerConfig::default(), capabilities).unwrap();
    assert!(server
        .capabilities()
        .iter()
        .any(|capability| capability == "jobs"));
    let caller = caller();
    let attachment = AttachmentId::new("job-controller").unwrap();
    let mut handle = server.session("session-1").unwrap();
    let mut attach = frame(
        StandardFrameType::SessionAttach,
        "session-1",
        "job-controller",
    );
    attach.payload = json!({"agent_id":"demo", "mode":"controller"});
    let attached = server
        .dispatch(
            &mut handle,
            Request {
                frame: &attach,
                caller: &caller,
                attachment: Some(&attachment),
                attachment_generation: None,
                mode: Some(AttachMode::Controller),
                now_millis: 1,
            },
            None,
        )
        .await
        .unwrap();
    let generation = match attached {
        Outcome::Attached { generation, .. } => generation,
        other => panic!("unexpected attachment outcome: {other:?}"),
    };
    let mut cancel = frame(StandardFrameType::CancelJob, "session-1", "cancel-job-1");
    cancel.payload = json!({"job_id":"job-1", "reason":"test", "grace_ms":0});
    let published = server
        .dispatch(
            &mut handle,
            Request {
                frame: &cancel,
                caller: &caller,
                attachment: Some(&attachment),
                attachment_generation: Some(generation),
                mode: Some(AttachMode::Controller),
                now_millis: 2,
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        published,
        Outcome::EventPublished {
            kind: StandardFrameType::JobFinished,
        }
    );
    let event = handle
        .events_after(0, 10, 1024 * 1024)
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(
        event.kind,
        FrameType::Standard(StandardFrameType::JobFinished)
    );
    assert_eq!(event.reference, Some(cancel.id.clone()));
    assert_eq!(event.job_id.as_ref().map(|job| job.as_str()), Some("job-1"));
    assert_eq!(event.payload["status"], "KILLED");

    let replayed = server
        .dispatch(
            &mut handle,
            Request {
                frame: &cancel,
                caller: &caller,
                attachment: Some(&attachment),
                attachment_generation: Some(generation),
                mode: Some(AttachMode::Controller),
                now_millis: 3,
            },
            None,
        )
        .await
        .unwrap();
    assert!(matches!(
        replayed,
        Outcome::Replayed {
            outcome: Some(raep_types::OperationResult::JobCancellation { .. })
        }
    ));
}

#[tokio::test]
async fn an_installed_job_port_is_not_advertised_or_invocable_without_the_profile_claim() {
    use raep_server::CarrierProtocolServer;

    let capabilities =
        RuntimeCapabilities::<Absent, Absent, Absent, Absent, Absent, ReferenceRuntime>::shared(
            None,
            None,
            None,
            None,
            None,
            Some(ReferenceRuntime::new()),
            None,
        );
    let mut config = ServerConfig::default();
    config.capabilities.push("jobs".to_owned());
    let server = ProtocolServer::with_runtime(config, capabilities).unwrap();
    assert!(!server
        .capabilities()
        .iter()
        .any(|capability| capability == "jobs"));

    let caller = caller();
    let mut handle = server.session("session-1").unwrap();
    let mut list = frame(StandardFrameType::JobList, "session-1", "jobs-unclaimed");
    list.payload = json!({"limit":10});
    let result = server
        .dispatch(
            &mut handle,
            Request {
                frame: &list,
                caller: &caller,
                attachment: None,
                attachment_generation: None,
                mode: None,
                now_millis: 1,
            },
            None,
        )
        .await;
    assert!(matches!(
        result,
        Err(raep_server::ServerError::CapabilityRequired(capability)) if capability == "jobs"
    ));
}

#[tokio::test]
async fn session_close_uses_the_host_port_and_publishes_a_replayable_terminal_event() {
    let host = ReferenceRuntime::new();
    host.create("demo", "close-test-create", "close-test-session-v1")
        .await
        .unwrap();
    let capabilities = RuntimeCapabilities::<
        ReferenceRuntime,
        Absent,
        Absent,
        Absent,
        Absent,
        Absent,
    >::shared(Some(host.clone()), None, None, None, None, None, None);
    let server = ProtocolServer::with_runtime(ServerConfig::default(), capabilities).unwrap();
    let caller = caller();
    let mut handle = server.session("session-1").unwrap();
    let attach_id = controller_attachment();
    let attach = frame(StandardFrameType::SessionAttach, "session-1", "attach-1");
    let attached = server
        .dispatch(
            &mut handle,
            Request {
                frame: &attach,
                caller: &caller,
                attachment: Some(&attach_id),
                attachment_generation: None,
                mode: Some(AttachMode::Controller),
                now_millis: 1,
            },
            None,
        )
        .await
        .unwrap();
    let generation = match attached {
        Outcome::Attached { generation, .. } => generation,
        other => panic!("unexpected attach result: {other:?}"),
    };

    let mut close = frame(StandardFrameType::SessionClose, "session-1", "close-1");
    close.payload = json!({"reason":"client", "purge":true});
    let request = || Request {
        frame: &close,
        caller: &caller,
        attachment: Some(&attach_id),
        attachment_generation: Some(generation),
        mode: Some(AttachMode::Controller),
        now_millis: 2,
    };
    let closed = server.dispatch(&mut handle, request(), None).await.unwrap();
    assert!(matches!(
        closed,
        Outcome::EventPublished {
            kind: StandardFrameType::SessionClosed
        }
    ));
    let events = handle.events_after(0, 8, 32 * 1024).unwrap();
    assert!(events.iter().any(|event| {
        event.kind == FrameType::Standard(StandardFrameType::SessionClosed)
            && event
                .reference
                .as_ref()
                .is_some_and(|reference| reference.as_str() == "close-1")
            && event.payload["reason"] == "client"
    }));

    let replayed = server.dispatch(&mut handle, request(), None).await.unwrap();
    assert!(matches!(
        replayed,
        Outcome::Replayed {
            outcome: Some(raep_types::OperationResult::SessionClose { purged: true, .. })
        }
    ));

    let detach = frame(
        StandardFrameType::SessionDetach,
        "session-1",
        "detach-after-close",
    );
    let result = server
        .dispatch(
            &mut handle,
            Request {
                frame: &detach,
                caller: &caller,
                attachment: Some(&attach_id),
                attachment_generation: Some(generation),
                mode: Some(AttachMode::Controller),
                now_millis: 3,
            },
            None,
        )
        .await;
    assert!(matches!(
        result,
        Err(raep_server::ServerError::SessionClosed)
    ));
}
