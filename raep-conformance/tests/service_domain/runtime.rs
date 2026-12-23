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
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

mod access;

/// Shared deterministic service host. Clones share all state.
#[derive(Clone)]
pub struct ServiceHost {
    state: Arc<Mutex<State>>,
}

#[derive(Default)]
struct State {
    session: Option<SessionId>,
    closed: bool,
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
        }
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

impl ExecutionControl<ServiceDomain> for ServiceHost {
    fn submit<'a>(
        &'a self,
        ctx: &'a InvocationContext<ServiceResource>,
        session: &'a SessionId,
        message: ServiceMessage,
    ) -> RuntimeFuture<'a, ExecutionId> {
        Box::pin(async move {
            let mut state = self.lock();
            if state.closed || state.session.as_ref() != Some(session) {
                return Err(RuntimeError::NotFound);
            }
            if let Some(id) = state.submissions.get(ctx.key()) {
                return Ok(id.clone());
            }
            let execution = ExecutionId::generate();
            let challenge = InteractionId::generate();
            let request = ServiceChallenge {
                action: "confirm".into(),
                detail: message.id,
                client_tools: false,
            };
            let opened = InteractionOpened {
                id: challenge.clone(),
                expires_at_ms: now_millis().saturating_add(60_000),
                request: request.clone(),
            };
            let events = vec![
                phase(&execution, ExecutionLifecycle::Admitted),
                phase(&execution, ExecutionLifecycle::Active),
                Event::Execution(ExecutionObservationPayload {
                    execution_id: execution.clone(),
                    observation: ExecutionObservation::Activities(ActivitySet {
                        active: vec![ServiceActivity {
                            label: "awaiting-decision".into(),
                        }],
                    }),
                }),
                Event::Message(Observed {
                    execution: execution.clone(),
                    value: ServiceProgress {
                        label: "service-started".into(),
                        percent: 25,
                    },
                }),
                Event::Interaction(Observed {
                    execution: execution.clone(),
                    value: InteractionEvent::Opened(opened),
                }),
            ];
            state
                .submissions
                .insert(ctx.key().clone(), execution.clone());
            state.runs.insert(
                execution.clone(),
                Run {
                    session: session.clone(),
                    challenge,
                    request,
                    events,
                },
            );
            Ok(execution)
        })
    }

    fn cancel<'a>(
        &'a self,
        _ctx: &'a InvocationContext<ServiceResource>,
        execution: &'a ExecutionId,
    ) -> RuntimeFuture<'a, ()> {
        Box::pin(async move {
            let mut state = self.lock();
            let run = state
                .runs
                .get_mut(execution)
                .ok_or(RuntimeError::NotFound)?;
            run.events
                .push(phase(execution, ExecutionLifecycle::Cancelling));
            run.events.push(phase(
                execution,
                ExecutionLifecycle::Settled {
                    outcome: ExecutionOutcome::Cancelled,
                },
            ));
            Ok(())
        })
    }
}

impl ExecutionObservationPort<ServiceDomain> for ServiceHost {
    fn next<'a>(
        &'a self,
        id: &'a ExecutionId,
        after: Option<&'a ObservationCursor>,
    ) -> RuntimeFuture<'a, Option<(ObservationCursor, Event<ServiceDomain>)>> {
        Box::pin(async move {
            let state = self.lock();
            let run = state.runs.get(id).ok_or(RuntimeError::NotFound)?;
            let index = match after {
                None => 0,
                Some(cursor) => cursor
                    .as_str()
                    .parse::<usize>()
                    .ok()
                    .filter(|i| *i > 0 && *i <= run.events.len())
                    .ok_or(RuntimeError::InvalidIdentifier)?,
            };
            let Some(event) = run.events.get(index) else {
                return Ok(None);
            };
            let next = index
                .checked_add(1)
                .ok_or(RuntimeError::InvalidIdentifier)?;
            Ok(Some((
                ObservationCursor::new(next.to_string())?,
                event.clone(),
            )))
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
