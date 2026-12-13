#![warn(missing_docs)]

//! Runtime composition.
//!
//! A deployment supplies a runtime that implements some capability
//! contracts. This module exposes them to the protocol server as separate
//! optional capabilities, so a runtime with sessions and history but no jobs
//! is fully usable, and nothing forces one universal runtime object.

use raep_ports::{
    AdapterError, BoxFuture, Configuration, ExecutionControl, ExecutionObservationPort,
    HistoryAccess, JobControl, PresentationAccess, SessionAccess,
};
use std::sync::Arc;

/// The session capability as the server composes it: lifecycle plus agent
/// discovery of the sessions a runtime exposes.
pub trait SessionAccessSlot: SessionAccess {}

impl<T: SessionAccess> SessionAccessSlot for T {}

/// The execution capability as the server composes it.
pub trait ExecutionControlSlot: ExecutionControl {}

impl<T: ExecutionControl> ExecutionControlSlot for T {}

/// The observation capability as the server composes it.
pub trait ObservationSlot: ExecutionObservationPort {}

impl<T: ExecutionObservationPort> ObservationSlot for T {}

/// The history capability as the server composes it.
pub trait HistorySlot: HistoryAccess {}

impl<T: HistoryAccess> HistorySlot for T {}

/// The presentation capability as the server composes it.
pub trait PresentationSlot: PresentationAccess {}

impl<T: PresentationAccess> PresentationSlot for T {}

impl PresentationAccess for Absent {
    type Error = raep_ports::RuntimeError;

    fn view<'a>(
        &'a self,
        _resource: &'a str,
        _known_revision: Option<u64>,
    ) -> BoxFuture<'a, Result<raep_types::ViewOutcome, Self::Error>> {
        Self::unsupported()
    }
}

/// The configuration capability as the server composes it.
pub trait ConfigurationSlot: Configuration {}

impl<T: Configuration> ConfigurationSlot for T {}

/// The job capability as the server composes it.
pub trait JobSlot: JobControl {}

impl<T: JobControl> JobSlot for T {}

/// Stable shared capability handles. Each adapter owns synchronization for
/// its resource scope; the server never locks a whole capability across an
/// asynchronous call.
pub type SharedRuntimeCapabilities<S, E, O, H, C, J, P = Absent> =
    RuntimeCapabilities<S, E, O, H, C, J, P>;

/// A runtime assembled from independently optional capabilities.
///
/// Each field is a separate, stable contract instance. `None` means "this
/// runtime does not expose that capability", which the protocol reports as
/// unsupported rather than as a failure. Concurrent calls use shared
/// references; each adapter owns synchronization at its resource boundary.
pub struct RuntimeCapabilities<S, E, O, H, C, J, P = Absent> {
    /// Session lifecycle, if exposed.
    pub sessions: Option<Arc<S>>,
    /// Execution control, if exposed.
    pub execution: Option<Arc<E>>,
    /// Execution observation, if exposed.
    pub observation: Option<Arc<O>>,
    /// History retrieval, if exposed.
    pub history: Option<Arc<H>>,
    /// Configuration access, if exposed.
    pub configuration: Option<Arc<C>>,
    /// Job control, if exposed.
    pub jobs: Option<Arc<J>>,
    /// Semantic presentation, if exposed.
    pub presentation: Option<Arc<P>>,
    /// Whether the runtime explicitly implements steering.
    steering_supported: bool,
    /// Whether the runtime explicitly implements the complete Jobs profile.
    jobs_supported: bool,
}

impl<S, E, O, H, C, J, P> Clone for RuntimeCapabilities<S, E, O, H, C, J, P> {
    fn clone(&self) -> Self {
        Self {
            sessions: self.sessions.clone(),
            execution: self.execution.clone(),
            observation: self.observation.clone(),
            history: self.history.clone(),
            configuration: self.configuration.clone(),
            jobs: self.jobs.clone(),
            presentation: self.presentation.clone(),
            steering_supported: self.steering_supported,
            jobs_supported: self.jobs_supported,
        }
    }
}

impl<S, E, O, H, C, J, P> RuntimeCapabilities<S, E, O, H, C, J, P> {
    /// Wraps installed capability implementations in stable shared handles.
    pub fn shared(
        sessions: Option<S>,
        execution: Option<E>,
        observation: Option<O>,
        history: Option<H>,
        configuration: Option<C>,
        jobs: Option<J>,
        presentation: Option<P>,
    ) -> Self {
        Self {
            sessions: sessions.map(Arc::new),
            execution: execution.map(Arc::new),
            observation: observation.map(Arc::new),
            history: history.map(Arc::new),
            configuration: configuration.map(Arc::new),
            jobs: jobs.map(Arc::new),
            presentation: presentation.map(Arc::new),
            steering_supported: false,
            jobs_supported: false,
        }
    }
}

impl<S, E, O, H, C, J, P> Default for RuntimeCapabilities<S, E, O, H, C, J, P> {
    fn default() -> Self {
        Self {
            sessions: None,
            execution: None,
            observation: None,
            history: None,
            configuration: None,
            jobs: None,
            presentation: None,
            steering_supported: false,
            jobs_supported: false,
        }
    }
}

impl<S, E, O, H, C, J, P> RuntimeCapabilities<S, E, O, H, C, J, P> {
    /// Returns the capability names this runtime exposes.
    pub fn capability_names(&self) -> Vec<&'static str> {
        let mut names = Vec::new();
        if self.sessions.is_some() {
            names.push("runtime.sessions");
        }
        if self.execution.is_some() {
            names.push("runtime.execution");
        }
        if self.observation.is_some() {
            names.push("runtime.observation");
        }
        if self.history.is_some() {
            names.push("runtime.history");
        }
        if self.configuration.is_some() {
            names.push("runtime.configuration");
        }
        if self.jobs_supported && self.jobs.is_some() {
            names.push("runtime.jobs");
        }
        if self.presentation.is_some() {
            names.push("runtime.presentation");
        }
        if self.steering_supported {
            names.push("runtime.steering");
        }
        names
    }

    /// Returns whether the execution adapter explicitly implements steering.
    pub(crate) fn supports_steering(&self) -> bool {
        self.steering_supported
    }

    /// Returns whether the host declares the complete Jobs profile.
    pub(crate) fn supports_jobs(&self) -> bool {
        self.jobs_supported && self.jobs.is_some()
    }

    /// Copies the dispatch capabilities into the core dispatcher view.
    /// Presentation is served as a read resource and is not needed by command
    /// dispatch.
    pub(crate) fn for_dispatch(&self) -> RuntimeCapabilities<S, E, O, H, C, J> {
        RuntimeCapabilities {
            sessions: self.sessions.clone(),
            execution: self.execution.clone(),
            observation: self.observation.clone(),
            history: self.history.clone(),
            configuration: self.configuration.clone(),
            jobs: self.jobs.clone(),
            presentation: None,
            steering_supported: self.steering_supported,
            jobs_supported: self.jobs_supported,
        }
    }

    /// Declares that the installed execution adapter implements the complete
    /// steering profile, including stable-key retries and milestones.
    pub fn with_steering_support(mut self) -> Result<Self, &'static str> {
        if self.execution.is_none() {
            return Err("steering requires an execution-control adapter");
        }
        self.steering_supported = true;
        Ok(self)
    }

    /// Declares that the installed host job adapter implements the complete
    /// RFC Jobs profile, including lifecycle/progress publication, retention,
    /// limits, session-close behavior, and stable-key cancellation recovery.
    /// RAEP delegates job execution and policy to that adapter.
    pub fn with_jobs_support(mut self) -> Result<Self, &'static str> {
        if self.jobs.is_none() {
            return Err("Jobs support requires a JobControl adapter");
        }
        self.jobs_supported = true;
        Ok(self)
    }
}

/// Applies a closure to a capability only when the runtime exposes it.
///
/// When it does not, the answer is an explicit unsupported outcome, never a
/// silent success or a fabricated empty result.
///
/// # Errors
///
/// Returns the adapter error from the capability.
pub fn with_capability<'a, T, R, F, E>(
    capability: Option<&'a mut T>,
    apply: F,
) -> BoxFuture<'a, Result<Option<R>, E>>
where
    T: Send + 'a,
    R: Send + 'a,
    F: FnOnce(&'a mut T) -> BoxFuture<'a, Result<R, E>> + Send + 'a,
    E: AdapterError,
{
    Box::pin(async move {
        match capability {
            Some(capability) => apply(capability).await.map(Some),
            None => Ok(None),
        }
    })
}

/// The capability contracts a full reference runtime can implement.
pub trait FullRuntime:
    SessionAccess
    + ExecutionControl
    + ExecutionObservationPort
    + HistoryAccess
    + Configuration
    + JobControl
{
}

impl<T> FullRuntime for T where
    T: SessionAccess
        + ExecutionControl
        + ExecutionObservationPort
        + HistoryAccess
        + Configuration
        + JobControl
{
}

/// A capability a deployment does not expose.
///
/// Every method reports [`raep_ports::RuntimeError::Unsupported`]; it never
/// fabricates an empty success.
#[derive(Clone, Copy, Debug, Default)]
pub struct Absent;

impl Absent {
    fn unsupported<T>() -> BoxFuture<'static, Result<T, raep_ports::RuntimeError>> {
        Box::pin(async { Err(raep_ports::RuntimeError::Unsupported) })
    }
}

impl SessionAccess for Absent {
    type Error = raep_ports::RuntimeError;

    fn create<'a>(
        &'a self,
        _agent_id: &'a str,
        _idempotency_key: &'a str,
        _request_fingerprint: &'a str,
    ) -> BoxFuture<'a, Result<raep_domain::EntityId, Self::Error>> {
        Self::unsupported()
    }

    fn exists<'a>(
        &'a self,
        _session: &'a raep_domain::EntityId,
    ) -> BoxFuture<'a, Result<bool, Self::Error>> {
        Self::unsupported()
    }

    fn close<'a>(
        &'a self,
        _session: &'a raep_domain::EntityId,
        _purge: bool,
        _key: &'a raep_core::OperationKey,
        _fingerprint: &'a raep_core::Fingerprint,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Self::unsupported()
    }
}

impl ExecutionControl for Absent {
    type Error = raep_ports::RuntimeError;

    fn submit<'a>(
        &'a self,
        _session: &'a raep_domain::EntityId,
        _input: raep_types::UserInput,
    ) -> BoxFuture<'a, Result<raep_ports::ExecutionId, Self::Error>> {
        Self::unsupported()
    }

    fn submit_idempotent<'a>(
        &'a self,
        _session: &'a raep_domain::EntityId,
        _input: raep_types::UserInput,
        _key: &'a raep_core::OperationKey,
        _fingerprint: &'a raep_core::Fingerprint,
    ) -> BoxFuture<'a, Result<raep_ports::ExecutionId, Self::Error>> {
        Self::unsupported()
    }

    fn steer<'a>(
        &'a self,
        _execution: &'a raep_ports::ExecutionId,
        _input: raep_types::UserInput,
        _key: &'a raep_core::OperationKey,
        _fingerprint: &'a raep_core::Fingerprint,
    ) -> BoxFuture<'a, Result<raep_types::SteeringState, Self::Error>> {
        Self::unsupported()
    }

    fn cancel<'a>(
        &'a self,
        _execution: &'a raep_ports::ExecutionId,
        _request: raep_types::CancelTurn,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Self::unsupported()
    }
}

impl ExecutionObservationPort for Absent {
    type Error = raep_ports::RuntimeError;

    fn next<'a>(
        &'a self,
        _execution: &'a raep_ports::ExecutionId,
        _after_cursor: u64,
    ) -> raep_ports::ExecutionObservationFuture<'a, Self::Error> {
        Self::unsupported()
    }
}

impl HistoryAccess for Absent {
    type Error = raep_ports::RuntimeError;

    fn page<'a>(
        &'a self,
        _session: &'a raep_domain::EntityId,
        _request: &'a raep_types::HistoryPageRequest,
    ) -> BoxFuture<'a, Result<raep_types::HistoryPageOutcome, Self::Error>> {
        Self::unsupported()
    }
}

impl Configuration for Absent {
    type Error = raep_ports::RuntimeError;

    fn effective<'a>(
        &'a self,
        _session: &'a raep_domain::EntityId,
    ) -> BoxFuture<'a, Result<raep_ports::ConfigurationSnapshot, Self::Error>> {
        Self::unsupported()
    }

    fn apply<'a>(
        &'a self,
        _session: &'a raep_domain::EntityId,
        _change: raep_ports::ConfigurationChange,
    ) -> BoxFuture<'a, Result<raep_ports::ConfigurationOutcome, Self::Error>> {
        Self::unsupported()
    }
}

impl JobControl for Absent {
    type Error = raep_ports::RuntimeError;

    fn state<'a>(
        &'a self,
        _resource: &'a raep_domain::EntityId,
        _job: &'a raep_domain::EntityId,
    ) -> BoxFuture<'a, Result<Option<raep_types::JobState>, Self::Error>> {
        Self::unsupported()
    }

    fn output<'a>(
        &'a self,
        _resource: &'a raep_domain::EntityId,
        _job: &'a raep_domain::EntityId,
        _from_index: u64,
        _limit: usize,
    ) -> BoxFuture<'a, Result<raep_ports::JobOutput, Self::Error>> {
        Self::unsupported()
    }

    fn cancel<'a>(
        &'a self,
        _resource: &'a raep_domain::EntityId,
        _job: &'a raep_domain::EntityId,
        _reason: Option<&'a str>,
        _grace_millis: u64,
        _key: &'a raep_core::OperationKey,
        _fingerprint: &'a raep_core::Fingerprint,
    ) -> BoxFuture<'a, Result<raep_types::JobFinished, Self::Error>> {
        Self::unsupported()
    }

    fn list<'a>(
        &'a self,
        _query: &'a raep_ports::JobQuery,
    ) -> BoxFuture<'a, Result<Vec<raep_ports::JobSummary>, Self::Error>> {
        Self::unsupported()
    }
}
