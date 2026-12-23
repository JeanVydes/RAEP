//! Minimal non-AI runtime for the service domain.
use super::domain::*;
use raep_core::OperationKey;
use raep_ports::{
    AgentDiscovery, ExecutionControl, ExecutionObservationPort, InteractionAccess,
    InvocationContext, ObservationCursor, ResourceAccess, RuntimeError, RuntimeFuture,
    SessionAccess, Steering, StreamingInput,
};
use raep_types::*;
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, MutexGuard, PoisonError,
    },
};

mod access;
mod execution;

/// Shared deterministic service host. Clones share all state.
#[derive(Clone)]
pub struct ServiceHost {
    state: Arc<Mutex<State>>,
    fail_next: Arc<AtomicBool>,
    uncertain_next: Arc<AtomicBool>,
}

#[derive(Default)]
struct State {
    session: Option<SessionId>,
    closed: bool,
    answers: usize,
    runs: BTreeMap<ExecutionId, Run>,
    submissions: BTreeMap<OperationKey<ServiceResource>, ExecutionId>,
}

struct Run {
    session: SessionId,
    challenge: InteractionId,
    request: ServiceChallenge,
    events: Vec<Event<ServiceDomain>>,
}

fn now_millis() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis(),
    )
    .unwrap_or(i64::MAX)
}

fn phase(id: &ExecutionId, state: ExecutionLifecycle) -> Event<ServiceDomain> {
    Event::Execution(ExecutionObservationPayload {
        execution_id: id.clone(),
        observation: ExecutionObservation::Lifecycle(state),
    })
}

impl ServiceHost {
    /// Creates an empty host.
    pub fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(State::default())),
            fail_next: Arc::new(AtomicBool::new(false)),
            uncertain_next: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Makes the next interaction response fail definitively.
    pub fn fail_next_answer(&self) {
        self.fail_next.store(true, Ordering::SeqCst);
    }

    /// Makes the next interaction response have an unknown outcome.
    pub fn uncertain_next_answer(&self) {
        self.uncertain_next.store(true, Ordering::SeqCst);
    }

    /// Number of interaction answers actually handed to the runtime.
    pub fn answer_count(&self) -> usize {
        self.lock().answers
    }

    /// Whether the execution has published a terminal lifecycle observation.
    pub fn is_settled(&self, execution: &ExecutionId) -> bool {
        self.lock().runs.get(execution).is_some_and(|run| {
            matches!(
                run.events.last(),
                Some(Event::Execution(payload)) if payload.observation.is_terminal()
            )
        })
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn fail_requested(&self) -> bool {
        self.fail_next.swap(false, Ordering::SeqCst)
    }

    fn uncertainty_requested(&self) -> bool {
        self.uncertain_next.swap(false, Ordering::SeqCst)
    }
}

impl Default for ServiceHost {
    fn default() -> Self {
        Self::new()
    }
}

impl AgentDiscovery<ServiceDomain> for ServiceHost {
    fn discover<'a>(
        &'a self,
        _principal: &'a Principal,
    ) -> RuntimeFuture<'a, Vec<AgentDescriptor<ServiceFront, ResourceRef<ServiceResource>>>> {
        Box::pin(async { Ok(Vec::new()) })
    }
}

impl SessionAccess<ServiceDomain> for ServiceHost {
    fn create<'a>(
        &'a self,
        _ctx: &'a InvocationContext<ServiceResource>,
        target: &'a ServiceRequest,
    ) -> RuntimeFuture<'a, SessionId> {
        Box::pin(async move {
            if target.service != "diagnostics" || target.channel != "ops" {
                return Err(RuntimeError::NotFound);
            }
            let mut state = self.lock();
            if state.closed {
                return Err(RuntimeError::Conflict {
                    reason: "service session closed".into(),
                });
            }
            if let Some(session) = &state.session {
                return Ok(session.clone());
            }
            let session = SessionId::generate();
            state.session = Some(session.clone());
            Ok(session)
        })
    }

    fn exists<'a>(
        &'a self,
        _principal: &'a Principal,
        session: &'a SessionId,
    ) -> RuntimeFuture<'a, bool> {
        Box::pin(async move {
            let state = self.lock();
            Ok(!state.closed && state.session.as_ref() == Some(session))
        })
    }

    fn close<'a>(
        &'a self,
        _ctx: &'a InvocationContext<ServiceResource>,
        session: &'a SessionId,
    ) -> RuntimeFuture<'a, ()> {
        Box::pin(async move {
            let mut state = self.lock();
            if state.session.as_ref() != Some(session) {
                return Err(RuntimeError::NotFound);
            }
            state.closed = true;
            Ok(())
        })
    }
}

impl Steering<ServiceDomain> for ServiceHost {
    fn steer<'a>(
        &'a self,
        _ctx: &'a InvocationContext<ServiceResource>,
        request: &'a SteerRequest<ServiceDomain>,
    ) -> RuntimeFuture<'a, SteeringUpdate> {
        Box::pin(async move {
            let state = self.lock();
            if !state.runs.contains_key(&request.execution) {
                return Err(RuntimeError::NotFound);
            }
            Ok(SteeringUpdate {
                execution: request.execution.clone(),
                invocation: request.invocation.clone(),
                state: SteeringState::Accepted,
            })
        })
    }
}

impl StreamingInput<ServiceDomain> for ServiceHost {
    fn append<'a>(
        &'a self,
        _ctx: &'a InvocationContext<ServiceResource>,
        request: &'a StreamInputRequest<ServiceDomain>,
    ) -> RuntimeFuture<'a, String> {
        Box::pin(async move { Ok(request.message.clone()) })
    }
}
