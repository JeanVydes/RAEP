use raep_domain::{DomainEvent, DomainEventKind, EntityId, Session};
use raep_ports::{
    AgentDescriptor, BoxFuture, Clock, Configuration, ConfigurationChange, ConfigurationOutcome,
    ConfigurationSnapshot, ExecutionControl, ExecutionId, HistoryAccess, SessionAccess,
    SessionStore,
};
use raep_types::{CancelTurn, UserInput};
use std::{convert::Infallible, sync::Mutex};

struct TestStore(Mutex<Option<Session>>);

impl SessionStore for TestStore {
    type Error = Infallible;

    fn load(&self, id: &EntityId) -> Result<Option<Session>, Self::Error> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .as_ref()
            .filter(|session| session.id() == id)
            .cloned())
    }

    fn commit(
        &self,
        session: Session,
        events: Vec<DomainEvent>,
    ) -> Result<Vec<raep_ports::RecordedEvent>, Self::Error> {
        assert_eq!(events.len(), 1);
        assert!(matches!(
            events[0].kind(),
            DomainEventKind::SessionCreated { .. }
        ));
        *self.0.lock().unwrap() = Some(session);
        Ok(Vec::new())
    }

    fn events_after(
        &self,
        _id: &EntityId,
        _sequence: u64,
        _limit: usize,
    ) -> Result<Vec<raep_ports::RecordedEvent>, Self::Error> {
        Ok(Vec::new())
    }
}

struct TestClock;

impl Clock for TestClock {
    fn now_millis(&self) -> i64 {
        123
    }
}

#[test]
fn the_core_storage_and_clock_contracts_need_no_framework_types() {
    let id = EntityId::new("session").unwrap();
    let store = TestStore(Mutex::new(None));
    let clock = TestClock;
    let event = DomainEvent::new(
        clock.now_millis(),
        DomainEventKind::SessionCreated {
            session_id: id.clone(),
        },
    );
    store.commit(Session::new(id.clone()), vec![event]).unwrap();
    assert!(store.load(&id).unwrap().is_some());
}

/// A runtime that exposes sessions, execution and history but no jobs,
/// approvals, delegation or model loop of its own.
struct WorkflowRuntime {
    sessions: Mutex<Vec<EntityId>>,
}

impl SessionAccess for WorkflowRuntime {
    type Error = Infallible;

    fn create<'a>(
        &'a self,
        _agent_id: &'a str,
        _idempotency_key: &'a str,
        _request_fingerprint: &'a str,
    ) -> BoxFuture<'a, Result<EntityId, Self::Error>> {
        Box::pin(async move {
            let mut sessions = self.sessions.lock().unwrap();
            let id = EntityId::new(format!("session-{}", sessions.len())).unwrap();
            sessions.push(id.clone());
            Ok(id)
        })
    }

    fn exists<'a>(&'a self, session: &'a EntityId) -> BoxFuture<'a, Result<bool, Self::Error>> {
        Box::pin(async move { Ok(self.sessions.lock().unwrap().contains(session)) })
    }

    fn close<'a>(
        &'a self,
        _session: &'a EntityId,
        _purge: bool,
        _key: &'a raep_core::OperationKey,
        _fingerprint: &'a raep_core::Fingerprint,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async { Ok(()) })
    }
}

impl ExecutionControl for WorkflowRuntime {
    type Error = Infallible;

    fn submit<'a>(
        &'a self,
        _session: &'a EntityId,
        _input: UserInput,
    ) -> BoxFuture<'a, Result<ExecutionId, Self::Error>> {
        Box::pin(async { Ok(ExecutionId::new("execution-1").unwrap()) })
    }

    fn submit_idempotent<'a>(
        &'a self,
        session: &'a EntityId,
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
        _request: CancelTurn,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async { Ok(()) })
    }
}

impl HistoryAccess for WorkflowRuntime {
    type Error = Infallible;

    fn page<'a>(
        &'a self,
        _session: &'a EntityId,
        _request: &'a raep_types::HistoryPageRequest,
    ) -> BoxFuture<'a, Result<raep_types::HistoryPageOutcome, Self::Error>> {
        Box::pin(async {
            Ok(raep_types::HistoryPageOutcome::Page {
                items: vec![raep_types::PageItem {
                    id: "item-1".to_owned(),
                    kind: "message".to_owned(),
                    content: serde_json::json!({"text": "hello"}),
                    created_at: 1,
                    truncated: false,
                }],
                next: None,
                revision: None,
            })
        })
    }
}

impl Configuration for WorkflowRuntime {
    type Error = Infallible;

    fn effective<'a>(
        &'a self,
        _session: &'a EntityId,
    ) -> BoxFuture<'a, Result<ConfigurationSnapshot, Self::Error>> {
        Box::pin(async {
            Ok(ConfigurationSnapshot {
                value: serde_json::json!({"profile": "workflow"}),
                revision: 1,
            })
        })
    }

    fn apply<'a>(
        &'a self,
        _session: &'a EntityId,
        _change: ConfigurationChange,
    ) -> BoxFuture<'a, Result<ConfigurationOutcome, Self::Error>> {
        Box::pin(async {
            Ok(ConfigurationOutcome::Unsupported {
                fields: vec!["sampling.temperature".to_owned()],
            })
        })
    }
}

#[test]
fn a_runtime_implements_only_the_capabilities_it_has() {
    let runtime = WorkflowRuntime {
        sessions: Mutex::new(Vec::new()),
    };
    let session = futures_lite::future::block_on(runtime.create(
        "deterministic-workflow",
        "contract-test-create",
        "contract-test-fingerprint",
    ))
    .unwrap();
    assert!(futures_lite::future::block_on(runtime.exists(&session)).unwrap());
    let execution = futures_lite::future::block_on(
        runtime.submit(&session, UserInput::prompt("run the workflow").unwrap()),
    )
    .unwrap();
    assert_eq!(execution.as_str(), "execution-1");
    let request = raep_types::HistoryPageRequest {
        cursor: None,
        limit: 10,
        max_bytes: None,
        order: None,
        include_rewound: false,
    };
    let page = futures_lite::future::block_on(runtime.page(&session, &request)).unwrap();
    assert!(matches!(
        page,
        raep_types::HistoryPageOutcome::Page { items, .. } if items.len() == 1
    ));
    let outcome = futures_lite::future::block_on(runtime.apply(
        &session,
        ConfigurationChange {
            expected_revision: Some(1),
            override_value: serde_json::json!({"sampling": {"temperature": 0.2}}),
            apply_now: true,
        },
    ))
    .unwrap();
    assert_eq!(
        outcome,
        ConfigurationOutcome::Unsupported {
            fields: vec!["sampling.temperature".to_owned()]
        }
    );
}

#[test]
fn an_agent_descriptor_is_optional_beyond_its_identity() {
    let minimal = AgentDescriptor::new("workflow");
    assert_eq!(minimal.id, "workflow");
    assert!(minimal.title.is_none());
    assert!(minimal.capabilities.is_empty());
}

#[test]
fn runtime_errors_distinguish_retryable_failures_from_unknown_outcomes() {
    use raep_ports::{Recovery, RuntimeError};
    assert!(!RuntimeError::Unsupported.is_retryable());
    assert_eq!(RuntimeError::Unsupported.recovery(), Recovery::DoNotRetry);
    // An unknown outcome is never retried blindly: its effects may already
    // have happened. The caller reconciles first.
    let unknown = RuntimeError::OutcomeUnknown {
        message: "connection lost".to_owned(),
    };
    assert!(!unknown.is_retryable());
    assert_eq!(unknown.recovery(), Recovery::Reconcile);
    let transient = RuntimeError::Failed {
        message: "backend hiccup".to_owned(),
        retryable: true,
    };
    assert!(transient.is_retryable());
    assert_eq!(transient.recovery(), Recovery::Retry);
    assert!(!RuntimeError::Conflict {
        reason: "turn active".to_owned()
    }
    .is_retryable());
}

#[test]
fn only_authoritative_lifecycle_observations_are_terminal() {
    use raep_ports::{ExecutionObservation, OutputChannel};
    use raep_types::{ExecutionLifecycle, ExecutionOutcome};

    let active = ExecutionObservation::Lifecycle(ExecutionLifecycle::Active);
    assert!(!active.is_terminal());

    let settled = ExecutionObservation::Lifecycle(ExecutionLifecycle::Settled {
        outcome: ExecutionOutcome::Completed { stop_reason: None },
    });
    assert!(settled.is_terminal());

    // An opaque runtime state never acquires terminal authority.
    let unknown = ExecutionObservation::UnknownState {
        state: "COMPLETED".to_owned(),
    };
    assert!(!unknown.is_terminal());

    let typed = ExecutionObservation::Settled(ExecutionOutcome::Indeterminate {
        reason: "crash".to_owned(),
    });
    assert!(typed.is_terminal());

    let delta = ExecutionObservation::Delta {
        channel: OutputChannel::Text,
        delta: "x".to_owned(),
        index: 0,
    };
    assert!(!delta.is_terminal());
}
