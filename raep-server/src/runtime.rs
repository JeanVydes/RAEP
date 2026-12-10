#![warn(missing_docs)]

//! Runtime composition.
//!
//! A deployment supplies a runtime that implements some capability
//! contracts. This module exposes them to the protocol server as separate
//! optional capabilities, so a runtime with sessions and history but no jobs
//! is fully usable, and nothing forces one universal runtime object.

use raep_ports::{
    AdapterError, BoxFuture, Configuration, ExecutionControl, ExecutionObservationPort,
    HistoryAccess, JobControl, SessionAccess,
};

/// A runtime assembled from independently optional capabilities.
///
/// Each field is a separate contract instance. `None` means "this runtime
/// does not expose that capability", which the protocol reports as
/// unsupported rather than as a failure.
pub struct RuntimeCapabilities<S, E, O, H, C, J> {
    /// Session lifecycle, if exposed.
    pub sessions: Option<S>,
    /// Execution control, if exposed.
    pub execution: Option<E>,
    /// Execution observation, if exposed.
    pub observation: Option<O>,
    /// History retrieval, if exposed.
    pub history: Option<H>,
    /// Configuration access, if exposed.
    pub configuration: Option<C>,
    /// Job control, if exposed.
    pub jobs: Option<J>,
}

impl<S, E, O, H, C, J> Default for RuntimeCapabilities<S, E, O, H, C, J> {
    fn default() -> Self {
        Self {
            sessions: None,
            execution: None,
            observation: None,
            history: None,
            configuration: None,
            jobs: None,
        }
    }
}

impl<S, E, O, H, C, J> RuntimeCapabilities<S, E, O, H, C, J> {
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
        if self.jobs.is_some() {
            names.push("runtime.jobs");
        }
        names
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
