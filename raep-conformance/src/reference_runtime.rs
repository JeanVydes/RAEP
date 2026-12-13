//! Small, bounded in-memory host for public-port conformance. Not a durable
//! runtime or an inference loop. Clones share the same host and test clock.

use raep_core::{Fingerprint, OperationKey};
use raep_ports::{
    AgentDiscovery, ExecutionControl, ExecutionObservationPort, InteractionAccess,
    InvocationContext, ObservationCursor, ResourceAccess, RuntimeError, RuntimeFuture,
    SessionAccess,
};
use raep_server::{operations::OperationRegistry, runtime::RuntimeBinding};
use raep_types::*;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard},
};

const CAPACITY: usize = 64;

#[derive(Clone, Debug, Default)]
enum Profile {
    #[default]
    Conversation,
    Interactive,
    ClientTools,
}

/// A fixture for consumers that exercise RAEP through its actual host ports.
/// Each instance admits up to 64 sessions and 64 executions; use a fresh
/// instance for a new test. Multiple executions per session are independent.
#[derive(Clone, Debug, Default)]
pub struct ReferenceRuntime {
    profile: Profile,
    state: Arc<Mutex<State>>,
}

#[derive(Default, Debug)]
struct State {
    now_ms: i64,
    sessions: BTreeMap<SessionId, Session>,
    runs: BTreeMap<ExecutionId, Run>,
}

#[derive(Debug)]
struct Session {
    create: Receipt,
    closed: Option<Receipt>,
}
#[derive(Debug)]
struct Receipt {
    owner: Principal,
    key: OperationKey,
    fingerprint: Fingerprint,
}
impl Receipt {
    fn new(ctx: &InvocationContext) -> Self {
        Self {
            owner: ctx.principal.clone(),
            key: ctx.key.clone(),
            fingerprint: ctx.fingerprint.clone(),
        }
    }
    fn matches(&self, ctx: &InvocationContext) -> Result<bool, RuntimeError> {
        if self.owner != ctx.principal || self.key != ctx.key {
            return Ok(false);
        }
        if self.fingerprint != ctx.fingerprint {
            return Err(conflict("different invocation content"));
        }
        Ok(true)
    }
}
#[derive(Debug)]
struct Run {
    submit: Receipt,
    session: SessionId,
    input: Message,
    operation_output: Option<OperationOutput>,
    events: Vec<Event>,
    interaction: Option<InteractionOpened>,
    settlement: Option<Receipt>,
}
fn conflict(reason: &str) -> RuntimeError {
    RuntimeError::Conflict {
        reason: reason.into(),
    }
}

mod execution;
pub mod operations;
use execution::interaction;
impl ReferenceRuntime {
    /// A conversation without tools, reasoning or external interactions.
    pub fn new() -> Self {
        Self::default()
    }
    /// A host that observes a lookup and requests approval to show the result.
    /// Time starts at zero and advances only through [Self::advance_to].
    pub fn interactive() -> Self {
        Self {
            profile: Profile::Interactive,
            ..Self::default()
        }
    }
    /// A host requiring negotiated client-tool interactions for each submission.
    /// A matching client answer, not the observation alone, completes the tool.
    pub fn client_tools() -> Self {
        Self {
            profile: Profile::ClientTools,
            ..Self::default()
        }
    }
    /// Installs the core ports and exactly the optional ports of this profile.
    pub fn binding(&self) -> RuntimeBinding {
        self.bind_operations(OperationRegistry::new(8, 16 * 1024, 64 * 1024))
    }
    /// Uses caller-supplied registrations instead of an empty registry.
    pub fn bind_operations(&self, operations: OperationRegistry) -> RuntimeBinding {
        let host = Arc::new(self.clone());
        let binding = RuntimeBinding::new(
            host.clone(),
            host.clone(),
            host.clone(),
            host.clone(),
            host.clone(),
            host.clone(),
            operations,
        );
        match self.profile {
            Profile::ClientTools => binding.with_client_tools(host),
            Profile::Conversation | Profile::Interactive => binding,
        }
    }
    fn state(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
    /// Number of admitted executions including finished ones.
    pub fn execution_count(&self) -> usize {
        self.state().runs.len()
    }
    /// Number of host sessions including closed ones.
    pub fn session_count(&self) -> usize {
        self.state().sessions.len()
    }
    /// Inspect an admitted input from the harness side of the test, never over RAEP.
    pub fn submitted(&self, id: &ExecutionId) -> Option<Message> {
        self.state().runs.get(id).map(|run| run.input.clone())
    }
    /// Move the host clock forward to a Unix millisecond instant. Past times are ignored.
    /// Expiry wins atomically against answers or cancellation under the host lock.
    pub fn advance_to(&self, now_ms: i64) {
        let mut state = self.state();
        state.now_ms = state.now_ms.max(now_ms);
        let now = state.now_ms;
        for (id, run) in &mut state.runs {
            if let Some(opened) = run.interaction.take_if(|item| item.expires_at_ms <= now) {
                run.events
                    .push(interaction(id, InteractionEvent::Expired(opened.id)));
                run.finish(id, ExecutionOutcome::Cancelled);
            }
        }
    }
}
fn agent() -> Result<AgentId, RuntimeError> {
    AgentId::new("demo").map_err(|_| RuntimeError::InvalidIdentifier)
}
impl AgentDiscovery for ReferenceRuntime {
    fn discover<'a>(&'a self, _: &'a Principal) -> RuntimeFuture<'a, Vec<AgentDescriptor>> {
        Box::pin(async {
            Ok(vec![AgentDescriptor {
                id: agent()?,
                name: "Demo".into(),
                description: None,
                resources: vec![],
            }])
        })
    }
}
impl SessionAccess for ReferenceRuntime {
    fn create<'a>(
        &'a self,
        ctx: &'a InvocationContext,
        target: &'a AgentId,
    ) -> RuntimeFuture<'a, SessionId> {
        Box::pin(async move {
            if *target != agent()? {
                return Err(RuntimeError::NotFound);
            }
            let mut state = self.state();
            for (id, session) in &state.sessions {
                if session.create.matches(ctx)? {
                    return Ok(id.clone());
                }
            }
            if state.sessions.len() >= CAPACITY {
                return Err(conflict("session capacity"));
            }
            let id = SessionId::generate();
            state.sessions.insert(
                id.clone(),
                Session {
                    create: Receipt::new(ctx),
                    closed: None,
                },
            );
            Ok(id)
        })
    }
    fn exists<'a>(
        &'a self,
        principal: &'a Principal,
        id: &'a SessionId,
    ) -> RuntimeFuture<'a, bool> {
        Box::pin(async move {
            Ok(self
                .state()
                .sessions
                .get(id)
                .is_some_and(|s| s.create.owner == *principal && s.closed.is_none()))
        })
    }
    fn close<'a>(&'a self, ctx: &'a InvocationContext, id: &'a SessionId) -> RuntimeFuture<'a, ()> {
        Box::pin(async move {
            let mut state = self.state();
            if state.runs.values().any(|r| {
                r.submit.owner == ctx.principal && r.session == *id && r.interaction.is_some()
            }) {
                return Err(conflict("active execution"));
            }
            let session = state
                .sessions
                .get_mut(id)
                .filter(|s| s.create.owner == ctx.principal)
                .ok_or(RuntimeError::NotFound)?;
            if let Some(closed) = &session.closed {
                if closed.matches(ctx)? {
                    return Ok(());
                }
                return Err(RuntimeError::NotFound);
            }
            session.closed = Some(Receipt::new(ctx));
            Ok(())
        })
    }
}

impl ResourceAccess for ReferenceRuntime {
    fn belongs_to<'a>(
        &'a self,
        principal: &'a Principal,
        session: &'a SessionId,
        resource: &'a ResourceRef,
    ) -> RuntimeFuture<'a, bool> {
        Box::pin(async move {
            let state = self.state();
            if !state
                .sessions
                .get(session)
                .is_some_and(|s| s.closed.is_none() && s.create.owner == *principal)
            {
                return Ok(false);
            }
            let owns = |run: &Run| run.session == *session && run.submit.owner == *principal;
            Ok(match resource {
                ResourceRef::Agent(id)=>*id==agent()?,
                ResourceRef::Session(id)=>id==session,
                ResourceRef::Execution(id)=>state.runs.get(id).is_some_and(owns),
                ResourceRef::Message(id)=>state.runs.values().any(|run| owns(run) && (run.input.id==*id || run.events.iter().any(|event| matches!(event,Event::Message(Observed{value:MessageEvent::Opened(message),..}) if message==id)))),
                ResourceRef::Server|ResourceRef::Extension(_)=>false,
            })
        })
    }
    fn resolve<'a>(
        &'a self,
        principal: &'a Principal,
        resource: &'a ResourceRef,
    ) -> RuntimeFuture<'a, ResourceResult> {
        Box::pin(async move {
            let ResourceRef::Execution(id) = resource else {
                return Err(RuntimeError::NotFound);
            };
            let state = self.state();
            let run = state
                .runs
                .get(id)
                .filter(|r| r.submit.owner == *principal)
                .ok_or(RuntimeError::NotFound)?;
            let session = state
                .sessions
                .get(&run.session)
                .ok_or(RuntimeError::NotFound)?;
            if session.closed.is_some() {
                return Err(RuntimeError::NotFound);
            }
            Ok(ResourceResult {
                resource: resource.clone(),
                content: run.input.content.clone(),
            })
        })
    }
}
