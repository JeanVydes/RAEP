//! Test host ports for the real external-consumer transport check.
use raep_client::types::*;
use raep_client::Client;
use raep_net::NetworkCarrier;
use raep_ports::{
    AgentDiscovery, Authentication, Authenticator, BoxFuture, ExecutionControl,
    ExecutionObservationPort, InteractionAccess, InvocationContext, ObservationCursor,
    ResourceAccess, RuntimeError, RuntimeFuture, SessionAccess,
};
use service_domain::ServiceDomain;
use std::sync::{Arc, Mutex};

pub(super) type ServiceResource = <ServiceDomain as Domain>::Resource;
pub(super) type ClientType = Client<ServiceDomain, NetworkCarrier<ServiceDomain>>;

pub(super) struct Token;
impl Authenticator for Token {
    type Error = raep_http::auth::AuthError;
    fn authenticate<'a>(
        &'a self,
        credential: &'a str,
    ) -> BoxFuture<'a, Result<Authentication, Self::Error>> {
        Box::pin(async move {
            if credential != "alice" {
                return Err(raep_http::auth::AuthError::Invalid);
            }
            Ok(Authentication {
                principal: Principal {
                    subject: SubjectId::new("alice").unwrap(),
                    tenant: None,
                },
                expires_at_millis: None,
            })
        })
    }
    fn refresh<'a>(
        &'a self,
        credential: &'a str,
    ) -> BoxFuture<'a, Result<Authentication, Self::Error>> {
        self.authenticate(credential)
    }
}

#[derive(Clone)]
pub(super) struct Host {
    pub(super) session: SessionId,
    execution: ExecutionId,
    events: Arc<Mutex<Vec<Event<ServiceDomain>>>>,
}

impl Host {
    pub(super) fn new() -> Self {
        Self {
            session: SessionId::new("external-session").unwrap(),
            execution: ExecutionId::generate(),
            events: Arc::new(Mutex::new(Vec::new())),
        }
    }
    fn phase(id: &ExecutionId, phase: ExecutionLifecycle) -> Event<ServiceDomain> {
        Event::Execution(ExecutionObservationPayload {
            execution_id: id.clone(),
            observation: ExecutionObservation::Lifecycle(phase),
        })
    }
}

impl AgentDiscovery<ServiceDomain> for Host {
    fn discover<'a>(
        &'a self,
        _principal: &'a Principal,
    ) -> RuntimeFuture<'a, Vec<DomainAgentDescriptor<ServiceDomain>>> {
        Box::pin(async { Ok(Vec::new()) })
    }
}

impl SessionAccess<ServiceDomain> for Host {
    fn create<'a>(
        &'a self,
        _ctx: &'a InvocationContext<ServiceResource>,
        _target: &'a String,
    ) -> RuntimeFuture<'a, SessionId> {
        Box::pin(async { Ok(self.session.clone()) })
    }
    fn exists<'a>(
        &'a self,
        _principal: &'a Principal,
        session: &'a SessionId,
    ) -> RuntimeFuture<'a, bool> {
        Box::pin(async move { Ok(session == &self.session) })
    }
    fn close<'a>(
        &'a self,
        _ctx: &'a InvocationContext<ServiceResource>,
        _session: &'a SessionId,
    ) -> RuntimeFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }
}

impl ExecutionControl<ServiceDomain> for Host {
    fn submit<'a>(
        &'a self,
        _ctx: &'a InvocationContext<ServiceResource>,
        _session: &'a SessionId,
        _message: String,
    ) -> RuntimeFuture<'a, ExecutionId> {
        Box::pin(async move {
            let execution = self.execution.clone();
            let events = vec![
                Self::phase(&execution, ExecutionLifecycle::Admitted),
                Self::phase(&execution, ExecutionLifecycle::Active),
                Event::Message(Observed {
                    execution: execution.clone(),
                    value: "progress".into(),
                }),
                Self::phase(
                    &execution,
                    ExecutionLifecycle::Settled {
                        outcome: ExecutionOutcome::Completed { stop_reason: None },
                    },
                ),
            ];
            *self.events.lock().unwrap() = events;
            Ok(execution)
        })
    }
    fn cancel<'a>(
        &'a self,
        _ctx: &'a InvocationContext<ServiceResource>,
        _execution: &'a ExecutionId,
    ) -> RuntimeFuture<'a, ()> {
        Box::pin(async { Ok(()) })
    }
}

impl ExecutionObservationPort<ServiceDomain> for Host {
    fn next<'a>(
        &'a self,
        execution: &'a ExecutionId,
        after: Option<&'a ObservationCursor>,
    ) -> RuntimeFuture<'a, Option<(ObservationCursor, Event<ServiceDomain>)>> {
        Box::pin(async move {
            if execution != &self.execution {
                return Err(RuntimeError::NotFound);
            }
            let events = self.events.lock().unwrap();
            let index = match after {
                None => 0,
                Some(cursor) => cursor
                    .as_str()
                    .parse::<usize>()
                    .map_err(|_| RuntimeError::InvalidIdentifier)?,
            };
            let Some(event) = events.get(index) else {
                return Ok(None);
            };
            let next = index.checked_add(1).ok_or(RuntimeError::InvalidIdentifier)?;
            Ok(Some((
                ObservationCursor::new(next.to_string())?,
                event.clone(),
            )))
        })
    }
}

impl InteractionAccess<ServiceDomain> for Host {
    fn respond<'a>(
        &'a self,
        _ctx: &'a InvocationContext<ServiceResource>,
        _session: &'a SessionId,
        _interaction: &'a InteractionId,
        _answer: String,
    ) -> RuntimeFuture<'a, ()> {
        Box::pin(async { Err(RuntimeError::Unsupported) })
    }
}

impl ResourceAccess<ServiceDomain> for Host {
    fn belongs_to<'a>(
        &'a self,
        _principal: &'a Principal,
        session: &'a SessionId,
        resource: &'a ResourceRef<ServiceResource>,
    ) -> RuntimeFuture<'a, bool> {
        Box::pin(async move {
            Ok(match resource {
                ResourceRef::Session(id) => id == session && session == &self.session,
                _ => false,
            })
        })
    }
    fn resolve<'a>(
        &'a self,
        _principal: &'a Principal,
        resource: &'a ResourceRef<ServiceResource>,
    ) -> RuntimeFuture<'a, ResourceResult<ServiceDomain>> {
        Box::pin(async move {
            Ok(ResourceResult {
                resource: resource.clone(),
                content: "external online".into(),
            })
        })
    }
}
