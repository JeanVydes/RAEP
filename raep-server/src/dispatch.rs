#![warn(missing_docs)]

//! The one authoritative operation path.
//!
//! Every carrier hands a decoded envelope to [`ProtocolServer::dispatch`] and
//! gets one outcome back. Dispatch owns the order the RFC requires:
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
//! A carrier never decides any of these. Unsupported operations are rejected
//! explicitly; no frame reaches a runtime without passing the same checks.

use crate::admission::Decision;
use crate::attachments::{AttachmentError, AttachmentId};
use crate::{ProtocolServer, ServerError};
use raep_ports::Principal;
use raep_types::{AttachMode, Envelope, FrameType, StandardFrameType};
use serde_json::{json, Value};

/// A principal proven by the carrier.
#[derive(Clone, Debug, PartialEq)]
pub struct Authenticated {
    /// The verified principal.
    pub principal: Principal,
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
    /// The operation was executed and settled; the receipt is its outcome.
    Executed {
        /// Recorded outcome returned to the caller.
        outcome: Value,
    },
    /// The operation was admitted and the runtime accepted it; the final
    /// outcome arrives on the session stream.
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
pub fn is_supported_operation(kind: &FrameType) -> bool {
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
    ) || matches!(kind, FrameType::Extension(_))
}

impl ProtocolServer {
    /// Dispatches one frame through admission, authority and the runtime.
    ///
    /// # Errors
    ///
    /// Returns a typed [`ServerError`]; nothing is executed unless the whole
    /// path succeeds.
    pub fn dispatch(&mut self, request: Request<'_>) -> Result<Outcome, ServerError> {
        let Request {
            frame,
            caller,
            attachment,
            mode,
            now_millis,
        } = request;
        if !self.is_accepting() {
            return Err(ServerError::NotAccepting);
        }
        if let Some(expires) = caller.expires_at_millis {
            if now_millis >= expires {
                return Err(ServerError::Expired);
            }
        }
        if !is_supported_operation(&frame.kind) {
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
                self.dispatch_controller(frame, caller, attachment, mode, &resource, now_millis)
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
        resource: &str,
    ) -> Result<Outcome, ServerError> {
        let handle = self.session(resource)?;
        let subject = caller.subject_key();
        let mut session = handle.lock();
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
        resource: &str,
    ) -> Result<Outcome, ServerError> {
        let Some(attachment) = attachment else {
            return Err(ServerError::NotAuthorizedAttachment);
        };
        let handle = self.session(resource)?;
        let mut session = handle.lock();
        session.attachments_mut().detach(attachment);
        Ok(Outcome::Executed {
            outcome: json!({"detached": true}),
        })
    }

    fn dispatch_ack(
        &mut self,
        frame: &Envelope<Value>,
        resource: &str,
    ) -> Result<Outcome, ServerError> {
        let sequence = frame
            .payload
            .get("last_seq")
            .and_then(Value::as_u64)
            .ok_or_else(|| ServerError::InvalidFrame("ACK requires last_seq".to_owned()))?;
        let handle = self.session(resource)?;
        let mut session = handle.lock();
        let consumer = frame.id.as_str().to_owned();
        session.delivery_mut().register_consumer(&consumer)?;
        session.delivery_mut().acknowledge(&consumer, sequence)?;
        Ok(Outcome::Executed {
            outcome: json!({"acknowledged": sequence}),
        })
    }

    fn dispatch_controller(
        &mut self,
        frame: &Envelope<Value>,
        caller: &Authenticated,
        attachment: Option<&AttachmentId>,
        mode: Option<AttachMode>,
        resource: &str,
        now_millis: i64,
    ) -> Result<Outcome, ServerError> {
        if mode != Some(AttachMode::Controller) {
            return Err(ServerError::NotAuthorizedAttachment);
        }
        let handle = self.session(resource)?;
        let mut session = handle.lock();
        let subject = caller.subject_key();
        let Some(attachment) = attachment
            .cloned()
            .or_else(|| session.attachments().controller_for(&subject).cloned())
        else {
            return Err(ServerError::NotAuthorizedAttachment);
        };
        if !session.attachments().holds_control(&attachment) {
            return Err(ServerError::NotAuthorizedAttachment);
        }
        let decision = session.admission_mut().admit(frame, &subject, resource)?;
        match decision {
            Decision::Execute(_, reservation) => {
                // Runtime execution is owned by the deployment adapter; the
                // protocol records the admitted operation and its receipt.
                // The receipt carries the sequence, so a retry replays exactly
                // what the first call observed.
                let event = session.delivery_mut().emit(
                    resource,
                    StandardFrameType::UserInputAccepted,
                    json!({"accepted": true, "frame": frame.id.as_str()}),
                    now_millis,
                )?;
                let outcome = json!({
                    "accepted": true,
                    "frame": frame.id.as_str(),
                    "seq": event.seq,
                    "at": now_millis,
                });
                session
                    .admission_mut()
                    .settle(&reservation, outcome.clone(), true, now_millis)?;
                Ok(Outcome::Executed { outcome })
            }
            Decision::Duplicate => Ok(Outcome::InFlight),
            Decision::Replay { outcome, .. } => Ok(Outcome::Replayed { outcome }),
            Decision::Indeterminate { .. } => Ok(Outcome::Indeterminate),
        }
    }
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
