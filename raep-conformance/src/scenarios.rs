#![warn(missing_docs)]

//! Executable component scenarios.
//!
//! These drive individual protocol mechanisms - delivery, admission,
//! attachment authority, a runtime capability - against a fixture that holds
//! them as separate objects. They are component and composition tests, not
//! protocol conformance: they never open a carrier connection and never
//! exercise the server's dispatch path. Public black-box conformance lives in
//! `raep-conformance/tests/black_box.rs`, which speaks real WebSocket and
//! HTTP/SSE to the reference server.

use crate::reference_runtime::ReferenceRuntime;
use raep_ports::{
    ExecutionControl, ExecutionObservation, ExecutionObservationPort, HistoryAccess, SessionAccess,
};
use raep_server::admission::{AdmissionPipeline, Decision};
use raep_server::attachments::{AttachmentId, AttachmentSet};
use raep_server::delivery::SessionDelivery;
use raep_server::{ProtocolServer, ServerConfig};
use raep_types::{Envelope, FrameType, StandardFrameType, UserInput};
use serde_json::json;

/// The outcome of one scenario.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ScenarioResult {
    /// Every check held.
    Pass,
    /// At least one check failed.
    Fail {
        /// Human-readable failure.
        reason: String,
    },
    /// The server does not advertise a required capability.
    Skip {
        /// The missing capability.
        requires: String,
    },
}

/// One executable scenario.
#[derive(Clone, Debug)]
pub struct Scenario {
    /// Stable identifier.
    pub id: String,
    /// Human-readable title.
    pub title: String,
    /// Capability the server must advertise.
    pub requires: Option<String>,
    /// The checks to run, in order.
    pub steps: Vec<Step>,
}

/// One executable step.
#[derive(Clone, Debug)]
pub enum Step {
    /// Attach a consumer that receives replay.
    RegisterConsumer(String),
    /// Publish one standard event.
    Publish(StandardFrameType),
    /// Acknowledge up to a sequence for a consumer.
    Acknowledge(String, u64),
    /// Read replay after a cursor.
    Replay(u64),
    /// Reserve controller authority and commit it.
    ReserveController(String),
    /// Reserve controller authority and cancel it.
    CancelControllerReservation(String),
    /// Admit one request under a principal.
    Admit(String),
    /// Settle the last admitted request.
    Settle,
    /// Submit input to the reference runtime.
    Submit(String),
    /// Read one runtime observation.
    Observe,
    /// Read a history page.
    HistoryPage,
    /// Admit one extension operation by its namespaced name.
    AdmitExtension(String),
    /// A check that must hold.
    Expect(&'static str, Expectation),
}

/// What a step checks.
#[derive(Clone, Debug)]
pub enum Expectation {
    /// Replay returned this many events.
    ReplayLen(usize),
    /// The first retained sequence is this value (or absent).
    FirstRetained(Option<u64>),
    /// The admission decision is a duplicate.
    Duplicate,
    /// The admission decision replayed an outcome.
    Replayed,
    /// The runtime produced an observation of this shape.
    Observed(&'static str),
    /// History returned this many items.
    HistoryItems(usize),
    /// The controller is this attachment (or none).
    Controller(Option<String>),
}

/// The fixture a scenario runs against.
pub struct Fixture {
    server: ProtocolServer,
    delivery: SessionDelivery,
    attachments: AttachmentSet,
    admission: AdmissionPipeline,
    runtime: Runtime,
    last_execution: Option<raep_ports::ExecutionId>,
    observation_cursor: u64,
    last_reservation: Option<raep_core::Reservation>,
    observed: Option<ExecutionObservation>,
    history_items: usize,
    last_decision: Option<DecisionMarker>,
    retried_frame: Envelope<serde_json::Value>,
}

/// The reference runtime behind the protocol.
pub struct Runtime {
    inner: ReferenceRuntime,
}

impl Fixture {
    /// Creates a fixture with fresh protocol state.
    ///
    /// # Errors
    ///
    /// Returns an error when a configured bound is invalid.
    pub fn new() -> Result<Self, String> {
        Ok(Self {
            server: ProtocolServer::new(ServerConfig::default()).map_err(|e| e.to_string())?,
            delivery: SessionDelivery::new(64, 8, 0).map_err(|e| e.to_string())?,
            attachments: AttachmentSet::new(4),
            admission: AdmissionPipeline::new(64).map_err(|e| e.to_string())?,
            runtime: Runtime {
                inner: ReferenceRuntime::new(),
            },
            last_execution: None,
            observation_cursor: 0,
            last_reservation: None,
            observed: None,
            history_items: 0,
            last_decision: None,
            retried_frame: Envelope::new(
                FrameType::Standard(StandardFrameType::UserInput),
                json!({"prompt": "same content"}),
                0,
            ),
        })
    }

    /// Returns the advertised capabilities.
    pub fn capabilities(&self) -> &[String] {
        self.server.capabilities()
    }
}

/// Runs one scenario.
///
/// # Errors
///
/// Returns an error when the fixture cannot be built.
pub fn run(scenario: &Scenario) -> Result<ScenarioResult, String> {
    let mut fixture = Fixture::new()?;
    if let Some(required) = &scenario.requires {
        if !fixture.capabilities().iter().any(|name| name == required) {
            return Ok(ScenarioResult::Skip {
                requires: required.clone(),
            });
        }
    }
    let mut last_replay = 0usize;
    for step in &scenario.steps {
        match step {
            Step::RegisterConsumer(name) => fixture
                .delivery
                .register_consumer(name)
                .map_err(|error| error.to_string())?,
            Step::Publish(kind) => {
                fixture
                    .delivery
                    .emit("session-1", kind.clone(), json!({}), 0)
                    .map_err(|error| error.to_string())?;
            }
            Step::Acknowledge(name, sequence) => fixture
                .delivery
                .acknowledge(name, *sequence)
                .map_err(|error| error.to_string())?,
            Step::Replay(after) => {
                last_replay = fixture
                    .delivery
                    .replay_after(*after)
                    .map_err(|error| error.to_string())?
                    .len();
            }
            Step::ReserveController(name) => {
                let id = AttachmentId::new(name.clone()).map_err(|error| error.to_string())?;
                let mut reservation = fixture
                    .attachments
                    .reserve_controller(id, "principal", true)
                    .map_err(|error| error.to_string())?;
                // The reservation alone changes nothing: the previous
                // controller keeps control until the grant commits.
                if fixture.attachments.controller().map(|c| c.id().as_str()) == Some(name.as_str())
                {
                    return Ok(ScenarioResult::Fail {
                        reason: format!("{name}: a reservation granted control before commit"),
                    });
                }
                fixture
                    .attachments
                    .grant(&mut reservation)
                    .map_err(|error| error.to_string())?;
            }
            Step::CancelControllerReservation(name) => {
                let id = AttachmentId::new(name.clone()).map_err(|error| error.to_string())?;
                let reservation = fixture
                    .attachments
                    .reserve_controller(id, "principal", true)
                    .map_err(|error| error.to_string())?;
                fixture.attachments.cancel(reservation);
            }
            Step::Admit(principal) => {
                // A retry resends the same operation: same id, same content.
                let mut frame = fixture.retried_frame.clone();
                frame.session_id = "session-1".to_owned();
                let decision = fixture
                    .admission
                    .admit(&frame, principal, "session-1")
                    .map_err(|error| error.to_string())?;
                fixture.last_decision = Some(match decision {
                    Decision::Execute(_, reservation) => {
                        fixture.last_reservation = Some(reservation);
                        DecisionMarker::Execute
                    }
                    Decision::Duplicate => DecisionMarker::Duplicate,
                    Decision::Replay { .. } => DecisionMarker::Replay,
                    Decision::Indeterminate { .. } => DecisionMarker::Indeterminate,
                });
            }
            Step::Settle => {
                let reservation = fixture
                    .last_reservation
                    .take()
                    .ok_or_else(|| "nothing to settle".to_owned())?;
                fixture
                    .admission
                    .settle(&reservation, json!({"accepted": true}), true, 1)
                    .map_err(|error| error.to_string())?;
            }
            Step::Submit(prompt) => {
                let session = futures_lite_block_on(fixture.runtime.inner.create(
                    "reference",
                    "scenario-create",
                    "scenario-create-fingerprint",
                ))
                .map_err(|error| error.to_string())?;
                let execution = futures_lite_block_on(
                    fixture
                        .runtime
                        .inner
                        .submit(&session, UserInput::prompt(prompt.clone()).unwrap()),
                )
                .map_err(|error| error.to_string())?;
                fixture.last_execution = Some(execution);
                fixture.observation_cursor = 0;
            }
            Step::Observe => {
                let execution = fixture
                    .last_execution
                    .clone()
                    .ok_or_else(|| "no execution".to_owned())?;
                match futures_lite_block_on(
                    fixture
                        .runtime
                        .inner
                        .next(&execution, fixture.observation_cursor),
                )
                .map_err(|error| error.to_string())?
                {
                    Some((cursor, observation)) => {
                        fixture.observation_cursor = cursor;
                        fixture.observed = Some(observation);
                    }
                    None => fixture.observed = None,
                }
            }
            Step::AdmitExtension(name) => {
                let mut frame = fixture.retried_frame.clone();
                frame.kind = FrameType::Extension(name.clone());
                frame.session_id = "session-1".to_owned();
                let decision = fixture
                    .admission
                    .admit(&frame, "principal-a", "session-1")
                    .map_err(|error| error.to_string())?;
                fixture.last_decision = Some(match decision {
                    Decision::Execute(_, reservation) => {
                        fixture.last_reservation = Some(reservation);
                        DecisionMarker::Execute
                    }
                    Decision::Duplicate => DecisionMarker::Duplicate,
                    Decision::Replay { .. } => DecisionMarker::Replay,
                    Decision::Indeterminate { .. } => DecisionMarker::Indeterminate,
                });
            }
            Step::HistoryPage => {
                let session = raep_domain::EntityId::new("session-1").map_err(|e| e.to_string())?;
                fixture.history_items = match futures_lite_block_on(fixture.runtime.inner.page(
                    &session,
                    &raep_types::HistoryPageRequest {
                        cursor: None,
                        limit: 10,
                        max_bytes: None,
                        order: None,
                        include_rewound: false,
                    },
                )) {
                    Ok(raep_types::HistoryPageOutcome::Page { items, .. }) => items.len(),
                    Ok(_) => 0,
                    Err(error) => return Err(error.to_string()),
                };
            }
            Step::Expect(id, expectation) => {
                let holds = match expectation {
                    Expectation::ReplayLen(expected) => last_replay == *expected,
                    Expectation::FirstRetained(expected) => {
                        fixture.delivery.oldest_retained() == *expected
                    }
                    Expectation::Duplicate => {
                        fixture.last_decision == Some(DecisionMarker::Duplicate)
                    }
                    Expectation::Replayed => fixture.last_decision == Some(DecisionMarker::Replay),
                    Expectation::Observed(shape) => matches!(
                        (&fixture.observed, shape),
                        (Some(ExecutionObservation::Lifecycle(_)), &"state")
                            | (Some(ExecutionObservation::Notice { .. }), &"tool")
                            | (Some(ExecutionObservation::Delta { .. }), &"delta")
                            | (Some(ExecutionObservation::Settled { .. }), &"settled")
                    ),
                    Expectation::HistoryItems(expected) => fixture.history_items == *expected,
                    Expectation::Controller(expected) => {
                        fixture
                            .attachments
                            .controller()
                            .map(|c| c.id().as_str().to_owned())
                            == *expected
                    }
                };
                if !holds {
                    return Ok(ScenarioResult::Fail {
                        reason: format!("{}: expectation {expectation:?} did not hold", id),
                    });
                }
            }
        }
    }
    Ok(ScenarioResult::Pass)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DecisionMarker {
    Execute,
    Duplicate,
    Replay,
    Indeterminate,
}

fn futures_lite_block_on<T>(future: raep_ports::BoxFuture<'_, T>) -> T {
    futures_lite::future::block_on(future)
}
