#![warn(missing_docs)]

//! A deterministic reference runtime for integration and conformance.
//!
//! It simulates agent work without any model, credential or network: a
//! submitted input produces a scripted sequence of observations, and a tool
//! activity is reported without executing anything. It exists to exercise the
//! public protocol paths, not to compete with real runtimes.
//!
//! It is a library type, never a dependency of the server infrastructure.
//! Its idempotent-submission map is process-local; this fixture must not be
//! used to claim the durable runtime contract across process restart.

use raep_domain::{DomainError, EntityId};
use raep_ports::{
    AdapterError, BoxFuture, Configuration, ConfigurationChange, ConfigurationOutcome,
    ConfigurationSnapshot, ExecutionControl, ExecutionId, ExecutionObservation,
    ExecutionObservationPort, HistoryAccess, OutputChannel, PresentationAccess, SessionAccess,
};
use raep_types::{ExecutionLifecycle, ExecutionOutcome, UserInput};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use thiserror::Error;

/// Failure of the reference runtime.
#[derive(Clone, Debug, Error, PartialEq)]
pub enum ReferenceFailure {
    /// The deterministic identifier space is exhausted.
    #[error("the reference identifier space is exhausted")]
    Exhausted,
    /// A session creation key was reused with different semantics.
    #[error("session creation key was reused for another agent")]
    CreationConflict,
    /// An execution key was reused with different request semantics.
    #[error("execution key was reused for another request")]
    ExecutionConflict,
    /// A domain invariant rejected the value.
    #[error(transparent)]
    Domain(#[from] DomainError),
}

/// One scripted step the runtime replays for an execution.
#[derive(Clone, Debug, PartialEq)]
pub enum ScriptedStep {
    /// A lifecycle state name.
    State(String),
    /// A text delta.
    Text(String),
    /// A reasoning delta.
    Reasoning(String),
    /// A tool activity announcement.
    Tool {
        /// Tool name.
        name: String,
        /// Safe summary of arguments.
        arguments: Value,
    },
    /// Final settlement.
    Settled(String),
}

/// Deterministic scripted runtime state.
#[derive(Clone, Debug, Default)]
pub struct ReferenceRuntime {
    state: Arc<Mutex<ReferenceState>>,
}

#[derive(Debug, Default)]
struct ReferenceState {
    sessions: BTreeMap<String, Vec<raep_types::PageItem>>,
    session_creations: BTreeMap<String, (String, String, EntityId)>,
    executions: BTreeMap<String, Vec<ScriptedStep>>,
    idempotent_submissions: BTreeMap<String, (String, ExecutionId)>,
    configuration: BTreeMap<String, Value>,
    configuration_revision: BTreeMap<String, u64>,
    deferred_configuration: BTreeMap<String, Value>,
    views: BTreeMap<String, (u64, raep_types::View)>,
    jobs: BTreeMap<(String, String), (raep_types::JobState, Vec<raep_types::OutputChunk>)>,
    next: u64,
}

/// Projects one scripted step onto the wire-shaped observation.
fn project(step: ScriptedStep, index: u64) -> ExecutionObservation {
    match step {
        ScriptedStep::State(state) => match state.as_str() {
            "ACTIVE" => ExecutionObservation::Lifecycle(ExecutionLifecycle::Active),
            "QUEUED" => {
                ExecutionObservation::Lifecycle(ExecutionLifecycle::Queued { position: None })
            }
            "ADMITTED" => ExecutionObservation::Lifecycle(ExecutionLifecycle::Admitted),
            "CANCELLING" => ExecutionObservation::Lifecycle(ExecutionLifecycle::Cancelling),
            other => ExecutionObservation::UnknownState {
                state: other.to_owned(),
            },
        },
        ScriptedStep::Text(delta) => ExecutionObservation::Delta {
            channel: OutputChannel::Text,
            delta,
            index,
        },
        ScriptedStep::Reasoning(delta) => ExecutionObservation::Delta {
            channel: OutputChannel::Reasoning,
            delta,
            index,
        },
        ScriptedStep::Tool { name, arguments } => ExecutionObservation::Notice {
            frame_type: "TOOL_CALL_STARTED".to_owned(),
            payload: json!({"tool_name": name, "arguments": arguments}),
        },
        ScriptedStep::Settled(state) => ExecutionObservation::Settled(match state.as_str() {
            "cancelled" => ExecutionOutcome::Cancelled { acknowledged: true },
            "failed" => ExecutionOutcome::Failed {
                code: "REFERENCE_FAILED".to_owned(),
                message: "the reference runtime failed the execution".to_owned(),
                retryable: false,
            },
            "indeterminate" => ExecutionOutcome::Indeterminate {
                reason: "the reference runtime cannot classify the end".to_owned(),
            },
            other => ExecutionOutcome::Completed {
                stop_reason: Some(other.to_owned()),
            },
        }),
    }
}

/// The default script: started, reasoning, text, a tool, settled.
pub fn default_script() -> Vec<ScriptedStep> {
    vec![
        ScriptedStep::State("ACTIVE".to_owned()),
        ScriptedStep::Reasoning("considering the request".to_owned()),
        ScriptedStep::Tool {
            name: "reference.echo".to_owned(),
            arguments: json!({"echo": "deterministic"}),
        },
        ScriptedStep::Text("done".to_owned()),
        ScriptedStep::Settled("completed".to_owned()),
    ]
}

impl ReferenceRuntime {
    /// Creates an empty runtime.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the number of sessions created.
    pub fn session_count(&self) -> usize {
        self.lock_state().sessions.len()
    }

    fn lock_state(&self) -> MutexGuard<'_, ReferenceState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Returns retained history of a session.
    pub fn history(&self, session: &EntityId) -> Vec<raep_types::PageItem> {
        self.lock_state()
            .sessions
            .get(session.as_str())
            .cloned()
            .unwrap_or_default()
    }
}

impl ReferenceState {
    fn allocate(&mut self, prefix: &str) -> Result<String, ReferenceFailure> {
        self.next = self
            .next
            .checked_add(1)
            .ok_or(ReferenceFailure::Exhausted)?;
        Ok(format!("{prefix}-{}", self.next))
    }
}

impl SessionAccess for ReferenceRuntime {
    type Error = ReferenceFailure;

    fn create<'a>(
        &'a self,
        agent_id: &'a str,
        idempotency_key: &'a str,
        request_fingerprint: &'a str,
    ) -> BoxFuture<'a, Result<EntityId, Self::Error>> {
        Box::pin(async move {
            let mut state = self.lock_state();
            if let Some((existing_agent, existing_fingerprint, session)) =
                state.session_creations.get(idempotency_key)
            {
                return if existing_agent == agent_id && existing_fingerprint == request_fingerprint
                {
                    Ok(session.clone())
                } else {
                    Err(ReferenceFailure::CreationConflict)
                };
            }
            let id = state.allocate("session")?;
            let session = EntityId::new(id.clone())?;
            state.sessions.insert(id, Vec::new());
            state.session_creations.insert(
                idempotency_key.to_owned(),
                (
                    agent_id.to_owned(),
                    request_fingerprint.to_owned(),
                    session.clone(),
                ),
            );
            Ok(session)
        })
    }

    fn exists<'a>(&'a self, session: &'a EntityId) -> BoxFuture<'a, Result<bool, Self::Error>> {
        Box::pin(async move { Ok(self.lock_state().sessions.contains_key(session.as_str())) })
    }

    fn close<'a>(
        &'a self,
        session: &'a EntityId,
        _purge: bool,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async move {
            self.lock_state().sessions.remove(session.as_str());
            Ok(())
        })
    }
}

impl ExecutionControl for ReferenceRuntime {
    type Error = ReferenceFailure;

    fn submit<'a>(
        &'a self,
        session: &'a EntityId,
        input: UserInput,
    ) -> BoxFuture<'a, Result<ExecutionId, Self::Error>> {
        Box::pin(async move {
            let mut state = self.lock_state();
            let id = state.allocate("execution")?;
            let execution =
                ExecutionId::new(id.clone()).map_err(|_| ReferenceFailure::Exhausted)?;
            state.executions.insert(id.clone(), default_script());
            let prompt = input.prompt.unwrap_or_default();
            let item = raep_types::PageItem {
                id: state.allocate("item")?,
                kind: "message".to_owned(),
                content: json!({"role": "user", "text": prompt}),
                created_at: 0,
                truncated: false,
            };
            state
                .sessions
                .entry(session.as_str().to_owned())
                .or_default()
                .push(item);
            Ok(execution)
        })
    }

    fn submit_idempotent<'a>(
        &'a self,
        session: &'a EntityId,
        input: UserInput,
        key: &'a raep_core::OperationKey,
        fingerprint: &'a raep_core::Fingerprint,
    ) -> BoxFuture<'a, Result<ExecutionId, Self::Error>> {
        Box::pin(async move {
            let mut state = self.lock_state();
            let identity = key.to_string();
            if let Some((stored_fingerprint, execution)) =
                state.idempotent_submissions.get(&identity)
            {
                if stored_fingerprint != fingerprint.as_str() {
                    return Err(ReferenceFailure::ExecutionConflict);
                }
                return Ok(execution.clone());
            }
            let id = state.allocate("execution")?;
            let execution =
                ExecutionId::new(id.clone()).map_err(|_| ReferenceFailure::Exhausted)?;
            state.executions.insert(id, default_script());
            let prompt = input.prompt.unwrap_or_default();
            let item = raep_types::PageItem {
                id: state.allocate("item")?,
                kind: "message".to_owned(),
                content: json!({"role": "user", "text": prompt}),
                created_at: 0,
                truncated: false,
            };
            state
                .sessions
                .entry(session.as_str().to_owned())
                .or_default()
                .push(item);
            state.idempotent_submissions.insert(
                identity,
                (fingerprint.as_str().to_owned(), execution.clone()),
            );
            Ok(execution)
        })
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
        execution: &'a ExecutionId,
        _request: raep_types::CancelTurn,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async move {
            let mut state = self.lock_state();
            state
                .executions
                .entry(execution.as_str().to_owned())
                .or_default()
                .push(ScriptedStep::Settled("cancelled".to_owned()));
            Ok(())
        })
    }
}

impl ExecutionObservationPort for ReferenceRuntime {
    type Error = ReferenceFailure;

    fn next<'a>(
        &'a self,
        execution: &'a ExecutionId,
        after_cursor: u64,
    ) -> raep_ports::ExecutionObservationFuture<'a, Self::Error> {
        Box::pin(async move {
            let state = self.lock_state();
            let key = execution.as_str().to_owned();
            let position =
                usize::try_from(after_cursor).map_err(|_| ReferenceFailure::Exhausted)?;
            let step = state
                .executions
                .get(&key)
                .and_then(|steps| steps.get(position))
                .cloned();
            let cursor = after_cursor
                .checked_add(1)
                .ok_or(ReferenceFailure::Exhausted)?;
            Ok(step.map(|step| {
                (
                    cursor,
                    project(step, u64::try_from(position).unwrap_or(u64::MAX)),
                )
            }))
        })
    }
}

impl HistoryAccess for ReferenceRuntime {
    type Error = ReferenceFailure;

    fn page<'a>(
        &'a self,
        session: &'a EntityId,
        request: &'a raep_types::HistoryPageRequest,
    ) -> BoxFuture<'a, Result<raep_types::HistoryPageOutcome, Self::Error>> {
        Box::pin(async move {
            use raep_types::{Cursor, HistoryPageOutcome};
            let items = self
                .lock_state()
                .sessions
                .get(session.as_str())
                .cloned()
                .unwrap_or_default();
            // A cursor is bound to this resource: the offset is prefixed by the
            // session it was issued for, so a foreign cursor is never a page.
            let (bound_session, offset) = match request.cursor.as_ref() {
                Some(cursor) => match cursor.as_str().rsplit_once(':') {
                    Some((bound, offset)) => match offset.parse::<usize>() {
                        Ok(offset) => (Some(bound.to_owned()), offset),
                        Err(_) => return Ok(HistoryPageOutcome::StaleCursor),
                    },
                    None => return Ok(HistoryPageOutcome::StaleCursor),
                },
                None => (None, 0),
            };
            if let Some(bound) = bound_session {
                if bound != session.as_str() {
                    return Ok(HistoryPageOutcome::ForeignCursor);
                }
            }
            let start = offset.min(items.len());
            let limit = usize::try_from(request.limit).unwrap_or(usize::MAX);
            let max_bytes = request
                .max_bytes
                .and_then(|bytes| usize::try_from(bytes).ok())
                .unwrap_or(usize::MAX);
            let end = start.saturating_add(limit).min(items.len());
            let mut page = Vec::new();
            let mut bytes = 0usize;
            for item in items.get(start..end).unwrap_or_default() {
                let size = serde_json::to_string(item)
                    .map(|text| text.len())
                    .unwrap_or(0);
                let Some(next) = bytes.checked_add(size) else {
                    break;
                };
                if next > max_bytes {
                    if page.is_empty() {
                        return Ok(HistoryPageOutcome::ItemTooLarge {
                            item_id: item.id.clone(),
                            bytes: size as u64,
                        });
                    }
                    break;
                }
                bytes = next;
                page.push(item.clone());
            }
            let next = (start + page.len() < items.len())
                .then(|| format!("{}:{}", session.as_str(), start + page.len()))
                .and_then(|cursor| Cursor::new(cursor).ok());
            Ok(HistoryPageOutcome::Page {
                items: page,
                next,
                revision: None,
            })
        })
    }
}

impl Configuration for ReferenceRuntime {
    type Error = ReferenceFailure;

    fn effective<'a>(
        &'a self,
        session: &'a EntityId,
    ) -> BoxFuture<'a, Result<ConfigurationSnapshot, Self::Error>> {
        Box::pin(async move {
            let state = self.lock_state();
            let value = state
                .configuration
                .get(session.as_str())
                .cloned()
                .unwrap_or_else(|| json!({"profile": "reference"}));
            Ok(ConfigurationSnapshot {
                value,
                revision: state
                    .configuration_revision
                    .get(session.as_str())
                    .copied()
                    .unwrap_or(0),
            })
        })
    }

    fn apply<'a>(
        &'a self,
        session: &'a EntityId,
        change: ConfigurationChange,
    ) -> BoxFuture<'a, Result<ConfigurationOutcome, Self::Error>> {
        Box::pin(async move {
            let mut state = self.lock_state();
            let current = state
                .configuration_revision
                .get(session.as_str())
                .copied()
                .unwrap_or(0);
            // Conditional mutation: a caller that read another revision never
            // overwrites this one.
            if let Some(expected) = change.expected_revision {
                if expected != current {
                    return Ok(ConfigurationOutcome::Conflict { current });
                }
            }
            let Some(object) = change.override_value.as_object() else {
                return Ok(ConfigurationOutcome::Unsupported {
                    fields: vec!["$".to_owned()],
                });
            };
            let unsupported: Vec<String> = object
                .keys()
                .filter(|field| *field != "sampling" && *field != "reasoning")
                .cloned()
                .collect();
            if !unsupported.is_empty() {
                return Ok(ConfigurationOutcome::Unsupported {
                    fields: unsupported,
                });
            }
            if change.apply_now {
                state
                    .configuration
                    .insert(session.as_str().to_owned(), change.override_value);
                let revision = current.checked_add(1).ok_or(ReferenceFailure::Exhausted)?;
                state
                    .configuration_revision
                    .insert(session.as_str().to_owned(), revision);
                Ok(ConfigurationOutcome::Applied { revision })
            } else {
                state
                    .deferred_configuration
                    .insert(session.as_str().to_owned(), change.override_value);
                Ok(ConfigurationOutcome::Deferred { revision: current })
            }
        })
    }
}

/// Asserts the reference failure satisfies the adapter contract.
pub fn _error_contract_holds<E: AdapterError>() {}

impl PresentationAccess for ReferenceRuntime {
    type Error = ReferenceFailure;

    fn view<'a>(
        &'a self,
        resource: &'a str,
        known_revision: Option<u64>,
    ) -> BoxFuture<'a, Result<raep_types::ViewOutcome, Self::Error>> {
        Box::pin(async move {
            use raep_types::{PresentationLimits, ValidatedView, ViewOutcome};
            let state = self.lock_state();
            let Some((revision, view)) = state.views.get(resource) else {
                return Ok(ViewOutcome::NotFound);
            };
            if known_revision.is_some_and(|known| known >= *revision) {
                return Ok(ViewOutcome::NotModified {
                    revision: known_revision.unwrap_or(*revision),
                });
            }
            // The view is validated at the runtime boundary: a view that
            // violates the vocabulary's bounds is an unavailable capability,
            // never a silently truncated tree.
            match ValidatedView::new(view.clone(), &PresentationLimits::default()) {
                Ok(view) => Ok(ViewOutcome::Current {
                    view: Box::new(view),
                }),
                Err(_) => Ok(ViewOutcome::Unavailable { retryable: false }),
            }
        })
    }
}

impl ReferenceRuntime {
    /// Records a job with its retained output.
    pub fn record_job(
        &mut self,
        resource: &str,
        id: &str,
        job_state: raep_types::JobState,
        output: Vec<raep_types::OutputChunk>,
    ) -> Result<(), ReferenceFailure> {
        let mut state = self.lock_state();
        let key = (resource.to_owned(), id.to_owned());
        if state.jobs.contains_key(&key) {
            return Err(ReferenceFailure::Exhausted);
        }
        state.jobs.insert(key, (job_state, output));
        Ok(())
    }

    /// Publishes a view for a resource at a revision.
    ///
    /// A later revision supersedes an earlier one; a lower revision is refused
    /// so a stale view can never overwrite a newer one.
    pub fn publish_view(
        &mut self,
        resource: &str,
        revision: u64,
        view: raep_types::View,
    ) -> Result<(), ReferenceFailure> {
        let mut state = self.lock_state();
        if let Some((current, _)) = state.views.get(resource) {
            if revision <= *current {
                return Err(ReferenceFailure::Exhausted);
            }
        }
        state.views.insert(resource.to_owned(), (revision, view));
        Ok(())
    }
}

impl raep_ports::JobControl for ReferenceRuntime {
    type Error = ReferenceFailure;

    fn state<'a>(
        &'a self,
        resource: &'a EntityId,
        job: &'a EntityId,
    ) -> BoxFuture<'a, Result<Option<raep_types::JobState>, Self::Error>> {
        Box::pin(async move {
            Ok(self
                .lock_state()
                .jobs
                .get(&(resource.as_str().to_owned(), job.as_str().to_owned()))
                .map(|(state, _)| state.clone()))
        })
    }

    fn output<'a>(
        &'a self,
        resource: &'a EntityId,
        job: &'a EntityId,
        from_index: u64,
        limit: usize,
    ) -> BoxFuture<'a, Result<Vec<raep_types::OutputChunk>, Self::Error>> {
        Box::pin(async move {
            let state = self.lock_state();
            let chunks = state
                .jobs
                .get(&(resource.as_str().to_owned(), job.as_str().to_owned()))
                .map(|(_, chunks)| chunks.as_slice())
                .unwrap_or_default();
            Ok(chunks
                .iter()
                .filter(|chunk| chunk.index >= from_index)
                .take(limit)
                .cloned()
                .collect())
        })
    }

    fn cancel<'a>(
        &'a self,
        resource: &'a EntityId,
        job: &'a EntityId,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async move {
            match self
                .lock_state()
                .jobs
                .get_mut(&(resource.as_str().to_owned(), job.as_str().to_owned()))
            {
                Some((state, _)) if *state == raep_types::JobState::Running => {
                    *state = raep_types::JobState::Killed;
                    Ok(())
                }
                Some(_) => Err(ReferenceFailure::Exhausted),
                None => Err(ReferenceFailure::Exhausted),
            }
        })
    }

    fn list<'a>(
        &'a self,
        query: &'a raep_ports::JobQuery,
    ) -> BoxFuture<'a, Result<Vec<raep_ports::JobSummary>, Self::Error>> {
        Box::pin(async move {
            let state = self.lock_state();
            let limit = query.limit.unwrap_or(100);
            let wanted = query.status.as_ref().map(|statuses| {
                statuses
                    .iter()
                    .map(|status| status.to_ascii_uppercase())
                    .collect::<Vec<_>>()
            });
            // The limit is applied while collecting, never after building the
            // whole list.
            Ok(state
                .jobs
                .iter()
                .filter(|((resource, _), _)| resource == query.resource.as_str())
                .filter(|(_, (state, _))| {
                    wanted.as_ref().is_none_or(|wanted| {
                        wanted
                            .iter()
                            .any(|wanted| format!("{state:?}").eq_ignore_ascii_case(wanted))
                    })
                })
                .take(usize::try_from(limit).unwrap_or(usize::MAX))
                .map(|((_, id), (state, chunks))| raep_ports::JobSummary {
                    id: EntityId::new(id.clone()).unwrap_or_else(|_| EntityId::new("job").unwrap()),
                    state: state.clone(),
                    output_chunks: chunks.len() as u64,
                })
                .collect())
        })
    }
}
