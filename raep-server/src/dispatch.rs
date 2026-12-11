#![warn(missing_docs)]

//! The one authoritative operation path.
//!
//! Every carrier hands a decoded envelope to the protocol server and gets one
//! outcome back. The path establishes, in the RFC's order:
//!
//! 1. decode and envelope validation (done by the carrier codec),
//! 2. wire version,
//! 3. authenticated principal (supplied by the carrier, never the frame),
//! 4. addressed resource,
//! 5. supported operation,
//! 6. authorization,
//! 7. attachment authority,
//! 8. idempotency admission,
//! 9. runtime execution,
//! 10. outcome settlement and publication.
//!
//! A carrier never decides any of these. No frame reaches a runtime without
//! passing the same checks, and an unsupported operation is rejected
//! explicitly instead of being silently accepted.
//!
//! # Locking
//!
//! The session lock is held only while protocol state changes. It is released
//! before any runtime call, so no lock is held across an await and a slow
//! runtime on one session cannot block another.

use crate::admission::Decision;
use crate::attachments::{AttachmentError, AttachmentId};
use crate::runtime::RuntimeCapabilities;
use crate::{ServerError, SessionHandle};
use raep_ports::{
    Configuration, ExecutionControl, ExecutionObservationPort, HistoryAccess, JobControl,
    SessionAccess,
};
use raep_types::{AttachMode, Envelope, FrameType, StandardFrameType};
use serde_json::{json, Value};

/// A principal proven by the carrier.
#[derive(Clone, Debug, PartialEq)]
pub struct Authenticated {
    /// The verified principal.
    pub principal: raep_ports::Principal,
    /// Credential expiry in Unix milliseconds, if known.
    pub expires_at_millis: Option<i64>,
}

impl Authenticated {
    /// Returns the stable subject key used by admission.
    ///
    /// The encoding is owned by [`raep_ports::Principal::subject_key`]; this
    /// method never re-derives it.
    pub fn subject_key(&self) -> String {
        self.principal.subject_key()
    }
}

/// What one dispatched operation produced.
#[derive(Clone, Debug, PartialEq)]
pub enum Outcome {
    /// The operation was executed and settled; the outcome is its receipt.
    Executed {
        /// Recorded outcome returned to the caller.
        outcome: Value,
    },
    /// The operation was admitted; the receipt carries the sequence.
    Accepted {
        /// Admission receipt with the operation's sequence.
        last_seq: u64,
    },
    /// The operation was a duplicate still running: do not execute again.
    InFlight,
    /// The operation settled earlier; the recorded outcome is replayed.
    Replayed {
        /// Recorded outcome.
        outcome: Option<Value>,
    },
    /// The operation was admitted earlier and its outcome is indeterminate.
    Indeterminate,
}

/// A dispatch request: one frame, one principal, one role.
pub struct Request<'a> {
    /// The decoded envelope.
    pub frame: &'a Envelope<Value>,
    /// The principal the carrier proved.
    pub caller: &'a Authenticated,
    /// Attachment identity of this connection, if it is attached.
    pub attachment: Option<&'a AttachmentId>,
    /// What this connection may do on the session.
    pub mode: Option<AttachMode>,
    /// Current time in Unix milliseconds.
    pub now_millis: i64,
}

/// The standard operations this server dispatches.
///
/// Everything else is an explicit [`ServerError::UnsupportedOperation`] until a
/// handler exists; an extension is accepted only when the runtime registers it.
pub fn is_supported_operation(kind: &FrameType, operations: &raep_types::OperationCatalog) -> bool {
    matches!(
        kind,
        FrameType::Standard(
            StandardFrameType::SessionAttach
                | StandardFrameType::SessionDetach
                | StandardFrameType::Ack
                | StandardFrameType::UserInput
                | StandardFrameType::CancelTurn
                | StandardFrameType::HistoryGet
                | StandardFrameType::JobGet
                | StandardFrameType::JobList
                | StandardFrameType::CancelJob
                | StandardFrameType::SessionConfigure
        )
    ) || match kind {
        // An extension is supported only when it is registered: discovery and
        // invocation agree because both read the same catalogue.
        FrameType::Extension(name) => operations.latest(name).is_some(),
        FrameType::Standard(_) => false,
    }
}

/// The runtime capabilities a dispatch may use.
pub struct Runtime<'a, S, E, O, H, C, J>
where
    S: SessionAccess,
    E: ExecutionControl,
    O: ExecutionObservationPort,
    H: HistoryAccess,
    C: Configuration,
    J: JobControl,
{
    capabilities: &'a mut RuntimeCapabilities<S, E, O, H, C, J>,
}

impl<'a, S, E, O, H, C, J> Runtime<'a, S, E, O, H, C, J>
where
    S: SessionAccess,
    E: ExecutionControl,
    O: ExecutionObservationPort,
    H: HistoryAccess,
    C: Configuration,
    J: JobControl,
{
    /// Wraps the deployment's runtime capabilities for one dispatch.
    pub fn new(capabilities: &'a mut RuntimeCapabilities<S, E, O, H, C, J>) -> Self {
        Self { capabilities }
    }
}

impl SessionHandle {
    /// Dispatches one frame for this session, running the runtime execution
    /// when the deployment exposes it.
    ///
    /// # Errors
    ///
    /// Returns a typed [`ServerError`]; nothing is executed unless the whole
    /// path succeeds.
    #[allow(clippy::too_many_arguments)]
    pub async fn dispatch<S, E, O, H, C, J>(
        &mut self,
        operations: &raep_types::OperationCatalog,
        request: Request<'_>,
        runtime: Option<Runtime<'_, S, E, O, H, C, J>>,
    ) -> Result<Outcome, ServerError>
    where
        S: SessionAccess,
        E: ExecutionControl,
        O: ExecutionObservationPort,
        H: HistoryAccess,
        C: Configuration,
        J: JobControl,
    {
        let Request {
            frame,
            caller,
            attachment,
            mode,
            now_millis,
        } = request;
        if let Some(expires) = caller.expires_at_millis {
            if now_millis >= expires {
                return Err(ServerError::Expired);
            }
        }
        if let FrameType::Extension(name) = &frame.kind {
            // The registered descriptor is the contract: an unregistered
            // extension is unsupported, and a registered one has its declared
            // input requirements checked before anything executes.
            let descriptor = operations
                .latest(name)
                .ok_or_else(|| ServerError::UnsupportedOperation(operation_name(&frame.kind)))?;
            raep_types::check_required_properties(descriptor, &frame.payload)
                .map_err(|error| ServerError::InvalidFrame(format!("{error:?}")))?;
        }
        if !is_supported_operation(&frame.kind, operations) {
            return Err(ServerError::UnsupportedOperation(operation_name(
                &frame.kind,
            )));
        }
        let resource = frame.session_id.clone();
        if resource.is_empty() {
            return Err(ServerError::InvalidFrame(
                "the frame addresses no session".to_owned(),
            ));
        }
        match &frame.kind {
            FrameType::Standard(StandardFrameType::SessionAttach) => {
                self.dispatch_attach(frame, caller, attachment, mode, &resource)
            }
            FrameType::Standard(StandardFrameType::SessionDetach) => {
                self.dispatch_detach(attachment, &resource)
            }
            FrameType::Standard(StandardFrameType::Ack) => self.dispatch_ack(frame, &resource),
            FrameType::Standard(StandardFrameType::UserInput) => {
                self.dispatch_controller(
                    frame, caller, attachment, mode, &resource, now_millis, runtime,
                )
                .await
            }
            FrameType::Standard(StandardFrameType::CancelTurn) => {
                self.dispatch_governed(
                    frame, caller, attachment, mode, &resource, now_millis, runtime,
                )
                .await
            }
            _ => Err(ServerError::UnsupportedOperation(operation_name(
                &frame.kind,
            ))),
        }
    }

    fn dispatch_attach(
        &mut self,
        frame: &Envelope<Value>,
        caller: &Authenticated,
        attachment: Option<&AttachmentId>,
        mode: Option<AttachMode>,
        _resource: &str,
    ) -> Result<Outcome, ServerError> {
        let subject = caller.subject_key();
        let mut session = self.lock();
        let requested_mode = frame
            .payload
            .get("mode")
            .and_then(Value::as_str)
            .map(|mode| match mode {
                "observer" => AttachMode::Observer,
                _ => AttachMode::Controller,
            })
            .or(mode)
            .unwrap_or(AttachMode::Controller);
        let takeover = frame
            .payload
            .get("takeover")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let id = match attachment {
            Some(id) => id.clone(),
            None => AttachmentId::new(frame.id.as_str())
                .map_err(|_| ServerError::InvalidFrame("invalid attachment id".to_owned()))?,
        };
        let result = match requested_mode {
            AttachMode::Observer => session.attachments_mut().attach_observer(id, subject),
            AttachMode::Controller => session
                .attachments_mut()
                .reserve_controller(id, subject, takeover)
                .and_then(|mut reservation| {
                    session
                        .attachments_mut()
                        .grant(&mut reservation)
                        .map(|_| ())
                }),
        };
        result.map_err(attachment_error)?;
        let last_seq = session.delivery().high_water();
        Ok(Outcome::Accepted { last_seq })
    }

    fn dispatch_detach(
        &mut self,
        attachment: Option<&AttachmentId>,
        _resource: &str,
    ) -> Result<Outcome, ServerError> {
        let Some(attachment) = attachment else {
            return Err(ServerError::NotAuthorizedAttachment);
        };
        let mut session = self.lock();
        session.attachments_mut().detach(attachment);
        Ok(Outcome::Executed {
            outcome: json!({"detached": true}),
        })
    }

    fn dispatch_ack(
        &mut self,
        frame: &Envelope<Value>,
        _resource: &str,
    ) -> Result<Outcome, ServerError> {
        let sequence = frame
            .payload
            .get("last_seq")
            .and_then(Value::as_u64)
            .ok_or_else(|| ServerError::InvalidFrame("ACK requires last_seq".to_owned()))?;
        let mut session = self.lock();
        let consumer = frame.id.as_str().to_owned();
        session.delivery_mut().register_consumer(&consumer)?;
        session.delivery_mut().acknowledge(&consumer, sequence)?;
        Ok(Outcome::Executed {
            outcome: json!({"acknowledged": sequence}),
        })
    }

    /// Runs one controller command through admission, the runtime and
    /// settlement.
    ///
    /// Every mutating controller command takes this path, so a retry of any of
    /// them is deduplicated by operation identity instead of repeating its
    /// effect.
    #[allow(clippy::too_many_arguments)]
    async fn dispatch_governed<S, E, O, H, C, J>(
        &mut self,
        frame: &Envelope<Value>,
        caller: &Authenticated,
        attachment: Option<&AttachmentId>,
        mode: Option<AttachMode>,
        resource: &str,
        now_millis: i64,
        runtime: Option<Runtime<'_, S, E, O, H, C, J>>,
    ) -> Result<Outcome, ServerError>
    where
        S: SessionAccess,
        E: ExecutionControl,
        O: ExecutionObservationPort,
        H: HistoryAccess,
        C: Configuration,
        J: JobControl,
    {
        if mode != Some(AttachMode::Controller) {
            return Err(ServerError::NotAuthorizedAttachment);
        }
        let subject = caller.subject_key();
        let decision = {
            let mut session = self.lock();
            let Some(attachment) = attachment
                .cloned()
                .or_else(|| session.attachments().controller_for(&subject).cloned())
            else {
                return Err(ServerError::NotAuthorizedAttachment);
            };
            if !session.attachments().holds_control(&attachment) {
                return Err(ServerError::NotAuthorizedAttachment);
            }
            session.admission_mut().admit(frame, &subject, resource)?
        };
        match decision {
            Decision::Execute(_, reservation) => {
                let runtime_outcome = match runtime {
                    Some(runtime) => {
                        let execution_id = frame
                            .turn_id
                            .as_ref()
                            .map(|turn| raep_ports::ExecutionId::new(turn.as_str()))
                            .transpose()
                            .map_err(|_| ServerError::InvalidFrame("invalid turn id".to_owned()))?;
                        match (runtime.capabilities.execution.as_mut(), execution_id) {
                            (Some(execution), Some(execution_id)) => Some(
                                ExecutionControl::cancel(
                                    execution,
                                    &execution_id,
                                    cancel_request(frame),
                                )
                                .await,
                            ),
                            _ => None,
                        }
                    }
                    None => None,
                };
                let mut session = self.lock();
                let (accepted, payload) = match runtime_outcome {
                    Some(Ok(())) => (true, json!({"accepted": true, "cancelled": true})),
                    Some(Err(error)) => (
                        false,
                        json!({
                            "accepted": false,
                            "error": error.to_string(),
                            "retryable": false,
                        }),
                    ),
                    None => (true, json!({"accepted": true})),
                };
                let outcome = json!({
                    "accepted": accepted,
                    "frame": frame.id.as_str(),
                    "at": now_millis,
                    "result": payload,
                });
                session.admission_mut().settle(
                    &reservation,
                    outcome.clone(),
                    accepted,
                    now_millis,
                )?;
                if accepted {
                    Ok(Outcome::Executed { outcome })
                } else {
                    Err(ServerError::Runtime(
                        outcome["result"]["error"]
                            .as_str()
                            .unwrap_or("the runtime failed the command")
                            .to_owned(),
                    ))
                }
            }
            Decision::Duplicate => Ok(Outcome::InFlight),
            Decision::Replay { outcome, .. } => Ok(Outcome::Replayed { outcome }),
            Decision::Indeterminate { .. } => Ok(Outcome::Indeterminate),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn dispatch_controller<S, E, O, H, C, J>(
        &mut self,
        frame: &Envelope<Value>,
        caller: &Authenticated,
        attachment: Option<&AttachmentId>,
        mode: Option<AttachMode>,
        resource: &str,
        now_millis: i64,
        runtime: Option<Runtime<'_, S, E, O, H, C, J>>,
    ) -> Result<Outcome, ServerError>
    where
        S: SessionAccess,
        E: ExecutionControl,
        O: ExecutionObservationPort,
        H: HistoryAccess,
        C: Configuration,
        J: JobControl,
    {
        if mode != Some(AttachMode::Controller) {
            return Err(ServerError::NotAuthorizedAttachment);
        }
        let subject = caller.subject_key();
        let decision = {
            let mut session = self.lock();
            let Some(attachment) = attachment
                .cloned()
                .or_else(|| session.attachments().controller_for(&subject).cloned())
            else {
                return Err(ServerError::NotAuthorizedAttachment);
            };
            if !session.attachments().holds_control(&attachment) {
                return Err(ServerError::NotAuthorizedAttachment);
            }
            session.admission_mut().admit(frame, &subject, resource)?
        };
        match decision {
            Decision::Execute(_, reservation) => {
                // The operation is admitted and reserved. The lock is gone
                // before the runtime call: no lock survives an await.
                let runtime_outcome = match runtime {
                    Some(runtime) => match runtime.capabilities.execution.as_mut() {
                        Some(execution) => Some(
                            ExecutionControl::submit(
                                execution,
                                &entity_id(resource)?,
                                user_input(frame),
                            )
                            .await,
                        ),
                        None => None,
                    },
                    None => None,
                };
                let mut session = self.lock();
                let (accepted, payload) = match runtime_outcome {
                    Some(Ok(execution)) => (
                        true,
                        json!({"accepted": true, "execution": execution.as_str()}),
                    ),
                    Some(Err(error)) => (
                        false,
                        json!({
                            "accepted": false,
                            "error": error.to_string(),
                            "retryable": false,
                        }),
                    ),
                    None => (true, json!({"accepted": true, "frame": frame.id.as_str()})),
                };
                let event = session.delivery_mut().emit(
                    resource,
                    StandardFrameType::UserInputAccepted,
                    payload.clone(),
                    now_millis,
                )?;
                let outcome = json!({
                    "accepted": accepted,
                    "frame": frame.id.as_str(),
                    "seq": event.seq,
                    "at": now_millis,
                    "result": payload,
                });
                session.admission_mut().settle(
                    &reservation,
                    outcome.clone(),
                    accepted,
                    now_millis,
                )?;
                if accepted {
                    Ok(Outcome::Executed { outcome })
                } else {
                    Err(ServerError::Runtime(
                        outcome["result"]["error"]
                            .as_str()
                            .unwrap_or("the runtime failed the execution")
                            .to_owned(),
                    ))
                }
            }
            Decision::Duplicate => Ok(Outcome::InFlight),
            Decision::Replay { outcome, .. } => Ok(Outcome::Replayed { outcome }),
            Decision::Indeterminate { .. } => Ok(Outcome::Indeterminate),
        }
    }
}

/// Projects the wire cancellation payload onto the runtime contract.
fn cancel_request(frame: &Envelope<Value>) -> raep_types::CancelTurn {
    serde_json::from_value(frame.payload.clone()).unwrap_or_default()
}

/// Converts a session resource name into the runtime's identifier.
fn entity_id(resource: &str) -> Result<raep_domain::EntityId, ServerError> {
    raep_domain::EntityId::new(resource)
        .map_err(|_| ServerError::InvalidFrame("invalid session identifier".to_owned()))
}

/// Projects the wire input payload onto the runtime input contract.
fn user_input(frame: &Envelope<Value>) -> raep_types::UserInput {
    serde_json::from_value(frame.payload.clone()).unwrap_or_else(|_| {
        let prompt = frame
            .payload
            .get("prompt")
            .and_then(Value::as_str)
            .unwrap_or_default();
        raep_types::UserInput::prompt(prompt.to_owned()).unwrap_or_default()
    })
}

fn operation_name(kind: &FrameType) -> String {
    match kind {
        FrameType::Standard(kind) => format!("{kind:?}"),
        FrameType::Extension(name) => name.clone(),
    }
}

fn attachment_error(error: AttachmentError) -> ServerError {
    match error {
        AttachmentError::LimitReached { .. } | AttachmentError::TakeoverInProgress => {
            ServerError::OperationInFlight
        }
        AttachmentError::SessionClosed => ServerError::InvalidState("session closed".to_owned()),
        other => ServerError::InvalidFrame(other.to_string()),
    }
}
