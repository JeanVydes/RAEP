#![warn(missing_docs)]

//! A deterministic reference runtime for integration and conformance.
//!
//! It simulates agent work without any model, credential or network: a
//! submitted input produces a scripted sequence of observations, and a tool
//! activity is reported without executing anything. It exists to exercise the
//! public protocol paths, not to compete with real runtimes.
//!
//! It is a library type, never a dependency of the server infrastructure.

use raep_domain::{DomainError, EntityId};
use raep_ports::{
    AdapterError, BoxFuture, Configuration, ConfigurationOutcome, ExecutionControl, ExecutionId,
    ExecutionObservation, ExecutionObservationPort, HistoryAccess, HistoryEntry, HistoryPage,
    OutputChannel, SessionAccess,
};
use raep_types::{ExecutionLifecycle, ExecutionOutcome, UserInput};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use thiserror::Error;

/// Failure of the reference runtime.
#[derive(Clone, Debug, Error, PartialEq)]
pub enum ReferenceFailure {
    /// The deterministic identifier space is exhausted.
    #[error("the reference identifier space is exhausted")]
    Exhausted,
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
    sessions: BTreeMap<String, Vec<HistoryEntry>>,
    executions: BTreeMap<String, Vec<ScriptedStep>>,
    positions: BTreeMap<String, usize>,
    configuration: BTreeMap<String, Value>,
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
        self.sessions.len()
    }

    fn allocate(&mut self, prefix: &str) -> Result<String, ReferenceFailure> {
        self.next = self
            .next
            .checked_add(1)
            .ok_or(ReferenceFailure::Exhausted)?;
        Ok(format!("{prefix}-{}", self.next))
    }

    /// Returns retained history of a session.
    pub fn history(&self, session: &EntityId) -> &[HistoryEntry] {
        self.sessions
            .get(session.as_str())
            .map_or(&[], Vec::as_slice)
    }
}

impl SessionAccess for ReferenceRuntime {
    type Error = ReferenceFailure;

    fn create<'a>(
        &'a mut self,
        _agent_id: &'a str,
    ) -> BoxFuture<'a, Result<EntityId, Self::Error>> {
        Box::pin(async move {
            let id = self.allocate("session")?;
            let session = EntityId::new(id.clone())?;
            self.sessions.insert(id, Vec::new());
            Ok(session)
        })
    }

    fn exists<'a>(&'a self, session: &'a EntityId) -> BoxFuture<'a, Result<bool, Self::Error>> {
        Box::pin(async move { Ok(self.sessions.contains_key(session.as_str())) })
    }

    fn close<'a>(
        &'a mut self,
        session: &'a EntityId,
        _purge: bool,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async move {
            self.sessions.remove(session.as_str());
            Ok(())
        })
    }
}

impl ExecutionControl for ReferenceRuntime {
    type Error = ReferenceFailure;

    fn submit<'a>(
        &'a mut self,
        session: &'a EntityId,
        input: UserInput,
    ) -> BoxFuture<'a, Result<ExecutionId, Self::Error>> {
        Box::pin(async move {
            let id = self.allocate("execution")?;
            let execution =
                ExecutionId::new(id.clone()).map_err(|_| ReferenceFailure::Exhausted)?;
            self.executions.insert(id.clone(), default_script());
            self.positions.insert(id.clone(), 0);
            let prompt = input.prompt.unwrap_or_default();
            let item = HistoryEntry {
                id: self.allocate("item")?,
                kind: "message".to_owned(),
                content: json!({"role": "user", "text": prompt}),
                created_at: 0,
            };
            self.sessions
                .entry(session.as_str().to_owned())
                .or_default()
                .push(item);
            Ok(execution)
        })
    }

    fn steer<'a>(
        &'a mut self,
        _execution: &'a ExecutionId,
        _input: UserInput,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async { Ok(()) })
    }

    fn cancel<'a>(
        &'a mut self,
        execution: &'a ExecutionId,
        _request: raep_types::CancelTurn,
    ) -> BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async move {
            self.executions.insert(
                execution.as_str().to_owned(),
                vec![ScriptedStep::Settled("cancelled".to_owned())],
            );
            self.positions.insert(execution.as_str().to_owned(), 0);
            Ok(())
        })
    }
}

impl ExecutionObservationPort for ReferenceRuntime {
    type Error = ReferenceFailure;

    fn next<'a>(
        &'a mut self,
        execution: &'a ExecutionId,
    ) -> BoxFuture<'a, Result<Option<ExecutionObservation>, Self::Error>> {
        Box::pin(async move {
            let key = execution.as_str().to_owned();
            let position = self.positions.get(&key).copied().unwrap_or(0);
            let step = self
                .executions
                .get(&key)
                .and_then(|steps| steps.get(position))
                .cloned();
            self.positions
                .insert(key.clone(), position.checked_add(1).unwrap_or(position));
            Ok(step.map(|step| project(step, position as u64)))
        })
    }
}

impl HistoryAccess for ReferenceRuntime {
    type Error = ReferenceFailure;

    fn page<'a>(
        &'a self,
        session: &'a EntityId,
        cursor: Option<&'a str>,
        limit: usize,
    ) -> BoxFuture<'a, Result<HistoryPage, Self::Error>> {
        Box::pin(async move {
            let items = self
                .sessions
                .get(session.as_str())
                .cloned()
                .unwrap_or_default();
            let start = cursor
                .and_then(|cursor| cursor.parse::<usize>().ok())
                .unwrap_or(0)
                .min(items.len());
            let end = start
                .checked_add(limit)
                .unwrap_or(items.len())
                .min(items.len());
            Ok(HistoryPage {
                items: items[start..end].to_vec(),
                next: (end < items.len()).then(|| end.to_string()),
            })
        })
    }
}

impl Configuration for ReferenceRuntime {
    type Error = ReferenceFailure;

    fn effective<'a>(&'a self, session: &'a EntityId) -> BoxFuture<'a, Result<Value, Self::Error>> {
        Box::pin(async move {
            Ok(self
                .configuration
                .get(session.as_str())
                .cloned()
                .unwrap_or_else(|| json!({"profile": "reference"})))
        })
    }

    fn apply<'a>(
        &'a mut self,
        session: &'a EntityId,
        override_value: Value,
    ) -> BoxFuture<'a, Result<ConfigurationOutcome, Self::Error>> {
        Box::pin(async move {
            let object = match override_value.as_object() {
                Some(object) => object,
                None => {
                    return Ok(ConfigurationOutcome::Unsupported {
                        field: "$".to_owned(),
                    });
                }
            };
            for field in object.keys() {
                if field == "sampling" || field == "reasoning" {
                    continue;
                }
                return Ok(ConfigurationOutcome::Unsupported {
                    field: field.clone(),
                });
            }
            self.configuration
                .insert(session.as_str().to_owned(), override_value);
            Ok(ConfigurationOutcome::Applied { revision: 1 })
        })
    }
}

/// Asserts the reference failure satisfies the adapter contract.
pub fn _error_contract_holds<E: AdapterError>() {}
