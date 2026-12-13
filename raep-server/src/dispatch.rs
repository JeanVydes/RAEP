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
use raep_types::OperationResult;
use raep_types::{AttachMode, Envelope, FrameType, StandardFrameType, WIRE_VERSION};
use serde_json::{json, Value};
use std::sync::atomic::Ordering;

/// A principal proven by the carrier.
#[derive(Clone, Debug, PartialEq)]
pub struct Authenticated {
    /// The verified principal.
    pub principal: raep_ports::Principal,
    /// Credential expiry in Unix milliseconds, if known.
    pub expires_at_millis: Option<i64>,
}

/// One terminal or milestone event committed with its operation outcome.
pub(crate) struct OperationEventCommit<'a> {
    pub(crate) session_id: &'a str,
    pub(crate) kind: StandardFrameType,
    pub(crate) payload: Value,
    pub(crate) turn_id: Option<raep_types::TurnId>,
    pub(crate) job_id: Option<raep_types::JobId>,
    pub(crate) receipt: &'a crate::admission::OperationReceipt,
    pub(crate) reservation: &'a raep_core::Reservation,
    pub(crate) outcome: OperationResult,
    pub(crate) timestamp: i64,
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
        /// Typed, correlated operation result.
        outcome: OperationResult,
    },
    /// A session attachment was established.
    Attached {
        /// Canonical session identity selected by the runtime.
        session_id: String,
        /// Attachment authority bound to the authenticated principal.
        attachment_id: AttachmentId,
        /// Effective attachment role.
        mode: AttachMode,
        /// Authority generation owned by this connection.
        generation: u64,
        /// Whether this operation created the runtime session.
        created: bool,
        /// Current session event high-water mark.
        last_seq: u64,
    },
    /// The operation was a duplicate still running: do not execute again.
    InFlight,
    /// The operation settled earlier; the recorded outcome is replayed.
    Replayed {
        /// Recorded outcome.
        outcome: Option<OperationResult>,
    },
    /// A bounded, operation-specific response frame such as `JOB_STATE`.
    Response {
        /// Response frame kind.
        kind: StandardFrameType,
        /// Response payload.
        payload: Value,
    },
    /// A sequenced correlated event was published and is the operation answer.
    EventPublished {
        /// Published terminal event type.
        kind: StandardFrameType,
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
    /// Authority generation observed when the connection attached.
    pub attachment_generation: Option<u64>,
    /// What this connection may do on the session.
    pub mode: Option<AttachMode>,
    /// Current time in Unix milliseconds.
    pub now_millis: i64,
}

/// Releases a carrier's in-order admission queue after this request has
/// reserved its canonical server admission position.
///
/// The callback runs as soon as admission is recorded, before a runtime call
/// can remain pending. Dropping the barrier also releases the queue so a
/// rejected or cancelled request cannot strand later commands.
pub struct AdmissionBarrier {
    release: Option<Box<dyn FnOnce() + Send + 'static>>,
}

impl AdmissionBarrier {
    /// Creates an admission barrier from a one-shot release callback.
    pub fn new(release: impl FnOnce() + Send + 'static) -> Self {
        Self {
            release: Some(Box::new(release)),
        }
    }

    fn release(&mut self) {
        if let Some(release) = self.release.take() {
            release();
        }
    }
}

impl Drop for AdmissionBarrier {
    fn drop(&mut self) {
        self.release();
    }
}

/// The standard operations this server dispatches.
///
/// Everything else is an explicit [`ServerError::UnsupportedOperation`] until a
/// handler exists; an extension is accepted only when the runtime registers it.
pub fn is_supported_operation(
    kind: &FrameType,
    operations: &raep_types::OperationCatalog,
    has_invocation_port: bool,
    has_jobs_support: bool,
) -> bool {
    matches!(
        kind,
        FrameType::Standard(
            StandardFrameType::SessionAttach
                | StandardFrameType::SessionDetach
                | StandardFrameType::Ack
                | StandardFrameType::UserInput
                | StandardFrameType::CancelTurn
        )
    ) || (has_jobs_support
        && matches!(
            kind,
            FrameType::Standard(
                StandardFrameType::JobGet
                    | StandardFrameType::JobList
                    | StandardFrameType::CancelJob
            )
        ))
        || matches!(kind, FrameType::Standard(StandardFrameType::SessionClose))
        || match kind {
            // A descriptor is executable only when the host has installed its
            // invocation port as well.
            FrameType::Extension(name) => has_invocation_port && operations.latest(name).is_some(),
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
    operation_access: Option<&'a dyn raep_ports::RuntimeOperationAccess>,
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
        Self {
            capabilities,
            operation_access: None,
        }
    }

    /// Adds the host operation port to this dispatch.
    pub fn with_operation_access(
        mut self,
        operation_access: Option<&'a dyn raep_ports::RuntimeOperationAccess>,
    ) -> Self {
        self.operation_access = operation_access;
        self
    }
}

impl SessionHandle {
    async fn reconcile_durable_decision(
        &self,
        decision: Decision,
        retry_with_stable_key: bool,
    ) -> Result<Decision, ServerError> {
        self.reconcile_durable_operation(decision, None, retry_with_stable_key)
            .await
    }

    async fn reconcile_durable_submission_decision(
        &self,
        decision: Decision,
        turn_id: &str,
        input: &raep_types::UserInput,
    ) -> Result<Decision, ServerError> {
        self.reconcile_durable_operation(decision, Some((turn_id, input)), false)
            .await
    }

    async fn reconcile_durable_operation(
        &self,
        decision: Decision,
        submission: Option<(&str, &raep_types::UserInput)>,
        retry_with_stable_key: bool,
    ) -> Result<Decision, ServerError> {
        let Some(journal) = self.journal.as_ref() else {
            return match decision {
                Decision::Indeterminate { receipt } if retry_with_stable_key => {
                    self.lock().admission_mut().retry_indeterminate(receipt)
                }
                other => Ok(other),
            };
        };
        let (receipt, reservation) = match decision {
            Decision::Execute(receipt, reservation) => (receipt, Some(reservation)),
            Decision::Indeterminate { receipt } => (receipt, None),
            other => return Ok(other),
        };
        let fingerprint =
            raep_core::Fingerprint::new(receipt.fingerprint.clone()).map_err(|_| {
                ServerError::InvalidState("the admitted fingerprint is invalid".to_owned())
            })?;
        let intent = match submission {
            Some((turn_id, input)) => raep_ports::OperationIntent::Submission {
                turn_id: turn_id.to_owned(),
                input: Box::new(input.clone()),
            },
            None => raep_ports::OperationIntent::Command,
        };
        let durable_reservation = raep_ports::OperationReservation {
            key: receipt.key.clone(),
            fingerprint,
            now_millis: super::current_timestamp_millis(),
            retention_millis: self.idempotency_retention_millis,
            intent,
            retry_with_stable_key,
        };
        let durable = match self.storage_fence(receipt.key.resource()).await {
            Ok(fence) => journal.reserve_operation(&durable_reservation, fence).await,
            Err(error) => Err(raep_ports::DurableStorageError::Backend(error.to_string())),
        };
        match durable {
            Ok(raep_ports::DurableAdmission::Reserved) => match reservation {
                Some(reservation) => Ok(Decision::Execute(receipt, reservation)),
                None if retry_with_stable_key => {
                    self.lock().admission_mut().retry_indeterminate(receipt)
                }
                None => Ok(Decision::Indeterminate { receipt }),
            },
            Ok(raep_ports::DurableAdmission::InFlight) => {
                if let Some(reservation) = reservation {
                    self.lock().admission_mut().abandon(reservation);
                    Ok(Decision::Duplicate)
                } else {
                    Ok(Decision::Indeterminate { receipt })
                }
            }
            Ok(raep_ports::DurableAdmission::Replayed { outcome }) => {
                if let Some(reservation) = reservation {
                    self.lock().admission_mut().abandon(reservation);
                }
                Ok(Decision::Replay {
                    receipt,
                    outcome: Some(outcome),
                })
            }
            Ok(raep_ports::DurableAdmission::Indeterminate) => {
                if let Some(reservation) = reservation {
                    self.lock().admission_mut().abandon(reservation);
                }
                Ok(Decision::Indeterminate { receipt })
            }
            Ok(raep_ports::DurableAdmission::Conflict) => {
                if let Some(reservation) = reservation {
                    self.lock().admission_mut().abandon(reservation);
                }
                Err(ServerError::IdempotencyConflict)
            }
            Err(error) => {
                if let Some(reservation) = reservation {
                    self.lock().admission_mut().abandon(reservation);
                }
                self.journal_failed.store(true, Ordering::Release);
                Err(ServerError::Journal(error.to_string()))
            }
        }
    }

    async fn settle_operation(
        &self,
        receipt: &crate::admission::OperationReceipt,
        reservation: &raep_core::Reservation,
        outcome: Value,
        accepted: bool,
        recorded_at: i64,
    ) -> Result<(), ServerError> {
        if let Some(journal) = self.journal.as_ref() {
            let fingerprint =
                raep_core::Fingerprint::new(receipt.fingerprint.clone()).map_err(|_| {
                    ServerError::InvalidState("the admitted fingerprint is invalid".to_owned())
                })?;
            let fence = self.storage_fence(receipt.key.resource()).await?;
            if let Err(error) = journal
                .settle_operation(&receipt.key, &fingerprint, &outcome, recorded_at, fence)
                .await
            {
                self.lock().admission_mut().abandon(reservation.clone());
                self.journal_failed.store(true, Ordering::Release);
                return Err(ServerError::Journal(error.to_string()));
            }
        }
        self.lock()
            .admission_mut()
            .settle(reservation, outcome, accepted, recorded_at)
    }

    async fn settle_result(
        &self,
        receipt: &crate::admission::OperationReceipt,
        reservation: &raep_core::Reservation,
        outcome: raep_types::OperationResult,
        accepted: bool,
        recorded_at: i64,
    ) -> Result<Outcome, ServerError> {
        let value = serde_json::to_value(&outcome)
            .map_err(|error| ServerError::InvalidFrame(error.to_string()))?;
        match self
            .settle_operation(receipt, reservation, value, accepted, recorded_at)
            .await
        {
            Ok(()) => Ok(Outcome::Executed { outcome }),
            Err(ServerError::Journal(_)) => Ok(Outcome::Indeterminate),
            Err(error) => Err(error),
        }
    }

    async fn abandon_operation(
        &self,
        receipt: &crate::admission::OperationReceipt,
        reservation: raep_core::Reservation,
    ) -> Result<(), ServerError> {
        let persisted = if let Some(journal) = self.journal.as_ref() {
            let fingerprint =
                raep_core::Fingerprint::new(receipt.fingerprint.clone()).map_err(|_| {
                    ServerError::InvalidState("the admitted fingerprint is invalid".to_owned())
                })?;
            let fence = self.storage_fence(receipt.key.resource()).await?;
            journal
                .mark_operation_indeterminate(&receipt.key, &fingerprint, fence)
                .await
        } else {
            Ok(())
        };
        self.lock().admission_mut().abandon(reservation);
        if let Err(error) = persisted {
            self.journal_failed.store(true, Ordering::Release);
            return Err(ServerError::Journal(error.to_string()));
        }
        Ok(())
    }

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
        self.dispatch_ordered(operations, request, runtime, None)
            .await
    }

    /// Dispatches a request and releases an optional carrier admission
    /// barrier immediately after canonical server admission is recorded.
    #[allow(clippy::too_many_arguments)]
    pub async fn dispatch_ordered<S, E, O, H, C, J>(
        &mut self,
        operations: &raep_types::OperationCatalog,
        request: Request<'_>,
        runtime: Option<Runtime<'_, S, E, O, H, C, J>>,
        mut admission_barrier: Option<AdmissionBarrier>,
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
            attachment_generation,
            mut mode,
            now_millis,
        } = request;
        if frame.version != WIRE_VERSION {
            return Err(ServerError::UnsupportedVersion(frame.version.clone()));
        }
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
        let has_invocation_port = runtime
            .as_ref()
            .is_some_and(|runtime| runtime.operation_access.is_some());
        let has_jobs_support = runtime
            .as_ref()
            .is_some_and(|runtime| runtime.capabilities.supports_jobs());
        if !is_supported_operation(
            &frame.kind,
            operations,
            has_invocation_port,
            has_jobs_support,
        ) {
            if let Some(capability) = missing_capability_for_operation(&frame.kind) {
                return Err(ServerError::CapabilityRequired(capability.to_owned()));
            }
            if matches!(frame.kind, FrameType::Standard(_)) {
                return Err(ServerError::InvalidFrame(
                    "the standard frame is not a client operation".to_owned(),
                ));
            }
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
        let is_attach = matches!(
            frame.kind,
            FrameType::Standard(StandardFrameType::SessionAttach)
        );
        if let Some(id) = attachment {
            let session = self.lock();
            if let Some(generation) = attachment_generation {
                let Some(authoritative_mode) = session.attachments().mode_for_generation(
                    id,
                    &caller.subject_key(),
                    generation,
                ) else {
                    return Err(ServerError::NotAuthorizedAttachment);
                };
                if is_attach {
                    if let Some(requested) = frame
                        .payload
                        .get("mode")
                        .and_then(Value::as_str)
                        .and_then(|value| serde_json::from_value::<AttachMode>(json!(value)).ok())
                    {
                        if requested != authoritative_mode {
                            return Err(ServerError::NotAuthorizedAttachment);
                        }
                    }
                }
                mode = Some(authoritative_mode);
            } else if !is_attach || session.attachments().contains(id) {
                return Err(ServerError::NotAuthorizedAttachment);
            }
        } else if !is_attach {
            return Err(ServerError::NotAuthorizedAttachment);
        }
        if self.lock().attachments().is_closed()
            && !matches!(
                frame.kind,
                FrameType::Standard(StandardFrameType::SessionClose)
            )
        {
            return Err(ServerError::SessionClosed);
        }
        match &frame.kind {
            FrameType::Standard(StandardFrameType::SessionAttach) => {
                let order = std::sync::Arc::clone(&self.admission_order);
                let _order_guard = order.lock().await;
                let result = self.dispatch_attach(frame, caller, attachment, mode, &resource);
                if let Some(barrier) = admission_barrier.as_mut() {
                    barrier.release();
                }
                result
            }
            FrameType::Standard(StandardFrameType::SessionDetach) => {
                let order = std::sync::Arc::clone(&self.admission_order);
                let _order_guard = order.lock().await;
                let result = self.dispatch_detach(attachment, &resource);
                if let Some(barrier) = admission_barrier.as_mut() {
                    barrier.release();
                }
                result
            }
            FrameType::Standard(StandardFrameType::Ack) => {
                let order = std::sync::Arc::clone(&self.admission_order);
                let _order_guard = order.lock().await;
                let result = self.dispatch_ack(frame, caller, attachment, &resource);
                if let Some(barrier) = admission_barrier.as_mut() {
                    barrier.release();
                }
                result
            }
            FrameType::Standard(StandardFrameType::UserInput) => {
                self.dispatch_controller(
                    frame,
                    caller,
                    attachment,
                    mode,
                    &resource,
                    now_millis,
                    &mut admission_barrier,
                    runtime,
                )
                .await
            }
            FrameType::Standard(StandardFrameType::CancelTurn) => {
                self.dispatch_governed(
                    frame,
                    caller,
                    attachment,
                    mode,
                    &resource,
                    now_millis,
                    &mut admission_barrier,
                    runtime,
                )
                .await
            }
            FrameType::Standard(StandardFrameType::SessionConfigure) => {
                self.dispatch_configuration(
                    frame,
                    caller,
                    attachment,
                    mode,
                    &resource,
                    now_millis,
                    &mut admission_barrier,
                    runtime,
                )
                .await
            }
            FrameType::Standard(StandardFrameType::SessionClose) => {
                self.dispatch_close_session(
                    frame,
                    caller,
                    attachment,
                    mode,
                    &resource,
                    now_millis,
                    &mut admission_barrier,
                    runtime,
                )
                .await
            }
            FrameType::Standard(StandardFrameType::JobGet | StandardFrameType::JobList) => {
                self.dispatch_job_read(frame, &resource, runtime).await
            }
            FrameType::Standard(StandardFrameType::CancelJob) => {
                self.dispatch_cancel_job(
                    frame,
                    caller,
                    attachment,
                    mode,
                    &resource,
                    now_millis,
                    &mut admission_barrier,
                    runtime,
                )
                .await
            }
            FrameType::Extension(_) => {
                self.dispatch_extension(
                    operations,
                    frame,
                    caller,
                    attachment,
                    mode,
                    &resource,
                    now_millis,
                    &mut admission_barrier,
                    runtime,
                )
                .await
            }
            _ => Err(ServerError::UnsupportedOperation(operation_name(
                &frame.kind,
            ))),
        }
    }

    async fn dispatch_job_read<S, E, O, H, C, J>(
        &self,
        frame: &Envelope<Value>,
        resource: &str,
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
        let runtime = runtime.ok_or_else(|| ServerError::CapabilityRequired("jobs".to_owned()))?;
        let jobs = runtime
            .capabilities
            .jobs
            .as_ref()
            .ok_or_else(|| ServerError::CapabilityRequired("jobs".to_owned()))?;
        let resource_id = entity_id(resource)?;
        match &frame.kind {
            FrameType::Standard(StandardFrameType::JobGet) => {
                #[derive(serde::Deserialize)]
                struct RequestPayload {
                    job_id: String,
                    #[serde(default)]
                    from_index: u64,
                }
                let request: RequestPayload = serde_json::from_value(frame.payload.clone())
                    .map_err(|error| {
                        ServerError::InvalidFrame(format!("invalid JOB_GET payload: {error}"))
                    })?;
                let job_id = entity_id(&request.job_id)?;
                let Some(status) = jobs
                    .state(&resource_id, &job_id)
                    .await
                    .map_err(|error| job_read_error::<J>(error))?
                else {
                    return Err(ServerError::JobNotFound);
                };
                const MAX_OUTPUT_CHUNKS: usize = 128;
                const MAX_OUTPUT_BYTES: usize = 64 * 1024;
                let chunks = jobs
                    .output(&resource_id, &job_id, request.from_index, MAX_OUTPUT_CHUNKS)
                    .await
                    .map_err(|error| job_read_error::<J>(error))?;
                let chunks = match chunks {
                    raep_ports::JobOutput::Available(chunks) => chunks,
                    raep_ports::JobOutput::Expired => return Err(ServerError::JobOutputExpired),
                };
                if chunks.len() > MAX_OUTPUT_CHUNKS
                    || chunks.windows(2).any(|pair| pair[0].index >= pair[1].index)
                    || chunks.iter().any(|chunk| chunk.index < request.from_index)
                    || chunks
                        .iter()
                        .any(|chunk| chunk.data.len() > MAX_OUTPUT_BYTES)
                {
                    return Err(ServerError::InvalidState(
                        "the job adapter violated its bounded ordered output contract".to_owned(),
                    ));
                }
                let mut output = String::new();
                let mut next_index = request.from_index;
                for chunk in chunks {
                    let next_len = output.len().checked_add(chunk.data.len()).ok_or_else(|| {
                        ServerError::InvalidFrame("job output size overflow".to_owned())
                    })?;
                    if next_len > MAX_OUTPUT_BYTES {
                        break;
                    }
                    output.push_str(&chunk.data);
                    next_index = chunk.index.checked_add(1).ok_or_else(|| {
                        ServerError::InvalidState("job output index overflow".to_owned())
                    })?;
                }
                Ok(Outcome::Response {
                    kind: StandardFrameType::JobState,
                    payload: json!({
                        "job_id": job_id.as_str(),
                        "status": serde_json::to_value(status).map_err(|error| ServerError::InvalidFrame(error.to_string()))?,
                        "output": output,
                        "next_index": next_index,
                    }),
                })
            }
            FrameType::Standard(StandardFrameType::JobList) => {
                #[derive(serde::Deserialize)]
                struct RequestPayload {
                    #[serde(default)]
                    status: Vec<raep_types::JobState>,
                    #[serde(default = "default_limit")]
                    limit: u64,
                }
                fn default_limit() -> u64 {
                    100
                }
                let request: RequestPayload = serde_json::from_value(frame.payload.clone())
                    .map_err(|error| {
                        ServerError::InvalidFrame(format!("invalid JOB_LIST payload: {error}"))
                    })?;
                if request.limit == 0 || request.limit > 100 {
                    return Err(ServerError::InvalidFrame(
                        "JOB_LIST limit must be between 1 and 100".to_owned(),
                    ));
                }
                let status = request
                    .status
                    .iter()
                    .map(|status| {
                        serde_json::to_value(status)
                            .ok()
                            .and_then(|value| value.as_str().map(str::to_owned))
                            .ok_or_else(|| {
                                ServerError::InvalidFrame("invalid job state".to_owned())
                            })
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let listed = jobs
                    .list(&raep_ports::JobQuery {
                        resource: resource_id,
                        status: (!status.is_empty()).then_some(status),
                        limit: Some(request.limit),
                    })
                    .await
                    .map_err(|error| job_read_error::<J>(error))?;
                if listed.len() > usize::try_from(request.limit).unwrap_or(usize::MAX) {
                    return Err(ServerError::InvalidState(
                        "the job adapter exceeded the requested list bound".to_owned(),
                    ));
                }
                let jobs = listed
                    .into_iter()
                    .map(|job| {
                        json!({
                            "job_id": job.id.as_str(),
                            "status": serde_json::to_value(job.state).unwrap_or(Value::Null),
                        })
                    })
                    .collect::<Vec<_>>();
                Ok(Outcome::Response {
                    kind: StandardFrameType::JobListResult,
                    payload: json!({ "jobs": jobs }),
                })
            }
            _ => Err(ServerError::UnsupportedOperation(operation_name(
                &frame.kind,
            ))),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn dispatch_cancel_job<S, E, O, H, C, J>(
        &mut self,
        frame: &Envelope<Value>,
        caller: &Authenticated,
        attachment: Option<&AttachmentId>,
        mode: Option<AttachMode>,
        resource: &str,
        now_millis: i64,
        admission_barrier: &mut Option<AdmissionBarrier>,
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
        let request: raep_types::CancelJob = serde_json::from_value(frame.payload.clone())
            .map_err(|error| {
                ServerError::InvalidFrame(format!("invalid CANCEL_JOB payload: {error}"))
            })?;
        if request
            .reason
            .as_ref()
            .is_some_and(|reason| reason.chars().count() > 256)
        {
            return Err(ServerError::InvalidFrame(
                "CANCEL_JOB reason exceeds 256 characters".to_owned(),
            ));
        }
        let job_id = entity_id(&request.job_id)?;
        let wire_job_id = raep_types::JobId::new(request.job_id.clone())
            .map_err(|error| ServerError::InvalidFrame(error.to_string()))?;
        let grace_millis = request.grace_ms.unwrap_or(5_000);
        let subject = caller.subject_key();
        let order = std::sync::Arc::clone(&self.admission_order);
        let order_guard = order.lock_owned().await;
        let decision = {
            let mut session = self.lock();
            let Some(attachment) = attachment.cloned() else {
                return Err(ServerError::NotAuthorizedAttachment);
            };
            if !session.attachments().holds_control(&attachment) {
                return Err(ServerError::NotAuthorizedAttachment);
            }
            session.admission_mut().admit(frame, &subject, resource)?
        };
        drop(order_guard);
        let decision = self.reconcile_durable_decision(decision, true).await?;
        if let Some(barrier) = admission_barrier.as_mut() {
            barrier.release();
        }
        match decision {
            Decision::Execute(receipt, reservation) => {
                let fingerprint = raep_core::Fingerprint::new(receipt.fingerprint.clone())
                    .map_err(|_| {
                        ServerError::InvalidState("the admitted fingerprint is invalid".to_owned())
                    })?;
                let runtime_result = match runtime {
                    Some(runtime) => match runtime.capabilities.jobs.as_ref() {
                        Some(jobs) if runtime.capabilities.supports_jobs() => Some(
                            jobs.cancel(
                                &entity_id(resource)?,
                                &job_id,
                                request.reason.as_deref(),
                                grace_millis,
                                &receipt.key,
                                &fingerprint,
                            )
                            .await,
                        ),
                        _ => None,
                    },
                    None => None,
                };
                match runtime_result {
                    Some(Ok(result)) if result.status != raep_types::JobState::Running => {
                        let payload = serde_json::to_value(&result)
                            .map_err(|error| ServerError::InvalidFrame(error.to_string()))?;
                        let outcome = OperationResult::JobCancellation {
                            job_id: job_id.as_str().to_owned(),
                            result,
                        };
                        self.publish_operation_event(OperationEventCommit {
                            session_id: resource,
                            kind: StandardFrameType::JobFinished,
                            payload,
                            turn_id: None,
                            job_id: Some(wire_job_id),
                            receipt: &receipt,
                            reservation: &reservation,
                            outcome,
                            timestamp: now_millis,
                        })
                        .await
                    }
                    Some(Ok(_)) => {
                        let _ = self.abandon_operation(&receipt, reservation).await;
                        Ok(Outcome::Indeterminate)
                    }
                    Some(Err(error)) => match J::classify_error(&error) {
                        raep_ports::JobControlFailure::Reconcile => {
                            let _ = self.abandon_operation(&receipt, reservation).await;
                            Ok(Outcome::Indeterminate)
                        }
                        raep_ports::JobControlFailure::NotFound => {
                            let outcome = job_rejection("JOB_NOT_FOUND", error.to_string(), false);
                            self.settle_result(&receipt, &reservation, outcome, false, now_millis)
                                .await
                        }
                        raep_ports::JobControlFailure::NotRunning => {
                            let outcome =
                                job_rejection("JOB_NOT_RUNNING", error.to_string(), false);
                            self.settle_result(&receipt, &reservation, outcome, false, now_millis)
                                .await
                        }
                        raep_ports::JobControlFailure::Denied => {
                            let outcome = job_rejection("FORBIDDEN", error.to_string(), false);
                            self.settle_result(&receipt, &reservation, outcome, false, now_millis)
                                .await
                        }
                        raep_ports::JobControlFailure::Retryable => {
                            let outcome = job_rejection("UNAVAILABLE", error.to_string(), true);
                            self.settle_result(&receipt, &reservation, outcome, false, now_millis)
                                .await
                        }
                        raep_ports::JobControlFailure::Rejected => {
                            let outcome = job_rejection("INTERNAL", error.to_string(), false);
                            self.settle_result(&receipt, &reservation, outcome, false, now_millis)
                                .await
                        }
                    },
                    None => {
                        let outcome = job_rejection(
                            "CAPABILITY_REQUIRED",
                            "runtime.jobs is not installed".to_owned(),
                            false,
                        );
                        self.settle_result(&receipt, &reservation, outcome, false, now_millis)
                            .await
                    }
                }
            }
            Decision::Duplicate => Ok(Outcome::InFlight),
            Decision::Replay { outcome, .. } => Ok(Outcome::Replayed {
                outcome: decode_operation_result(outcome)?,
            }),
            Decision::Indeterminate { .. } => Ok(Outcome::Indeterminate),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn dispatch_close_session<S, E, O, H, C, J>(
        &mut self,
        frame: &Envelope<Value>,
        caller: &Authenticated,
        attachment: Option<&AttachmentId>,
        mode: Option<AttachMode>,
        resource: &str,
        now_millis: i64,
        admission_barrier: &mut Option<AdmissionBarrier>,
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
        let request: raep_types::SessionClose = serde_json::from_value(frame.payload.clone())
            .map_err(|error| {
                ServerError::InvalidFrame(format!("invalid SESSION_CLOSE payload: {error}"))
            })?;
        if request
            .reason
            .as_ref()
            .is_some_and(|reason| reason.chars().count() > 256)
        {
            return Err(ServerError::InvalidFrame(
                "SESSION_CLOSE reason exceeds 256 characters".to_owned(),
            ));
        }
        let purge = request.purge.unwrap_or(false);
        let subject = caller.subject_key();
        let order = std::sync::Arc::clone(&self.admission_order);
        let order_guard = order.lock_owned().await;
        let decision = {
            let mut session = self.lock();
            let Some(attachment) = attachment.cloned() else {
                return Err(ServerError::NotAuthorizedAttachment);
            };
            if !session.attachments().holds_control(&attachment) {
                return Err(ServerError::NotAuthorizedAttachment);
            }
            session.admission_mut().admit(frame, &subject, resource)?
        };
        drop(order_guard);
        let decision = self.reconcile_durable_decision(decision, true).await?;
        if let Some(barrier) = admission_barrier.as_mut() {
            barrier.release();
        }
        match decision {
            Decision::Execute(receipt, reservation) => {
                if !self.lock().attachments_mut().begin_close() {
                    let outcome = job_rejection(
                        "SESSION_CLOSED",
                        "the session is already closing or closed".to_owned(),
                        false,
                    );
                    return self
                        .settle_result(&receipt, &reservation, outcome, false, now_millis)
                        .await;
                }
                let fingerprint = raep_core::Fingerprint::new(receipt.fingerprint.clone())
                    .map_err(|_| {
                        ServerError::InvalidState("the admitted fingerprint is invalid".to_owned())
                    })?;
                let close_result = match runtime {
                    Some(runtime) => match runtime.capabilities.sessions.as_ref() {
                        Some(sessions) => Some(
                            sessions
                                .close(&entity_id(resource)?, purge, &receipt.key, &fingerprint)
                                .await,
                        ),
                        None => Some(Ok(())),
                    },
                    None => Some(Ok(())),
                };
                match close_result.unwrap_or(Ok(())) {
                    Ok(()) => {
                        let reason = raep_types::SessionCloseReason::Client;
                        let outcome = OperationResult::SessionClose {
                            reason,
                            purged: purge,
                        };
                        let published = self
                            .publish_operation_event(OperationEventCommit {
                                session_id: resource,
                                kind: StandardFrameType::SessionClosed,
                                payload: json!({ "reason": reason }),
                                turn_id: None,
                                job_id: None,
                                receipt: &receipt,
                                reservation: &reservation,
                                outcome,
                                timestamp: now_millis,
                            })
                            .await;
                        if matches!(published, Ok(Outcome::EventPublished { .. })) {
                            self.lock().attachments_mut().close();
                        }
                        published
                    }
                    Err(error) => {
                        if let Some(outcome) = runtime_rejection(&error) {
                            self.lock().attachments_mut().cancel_close();
                            self.settle_result(&receipt, &reservation, outcome, false, now_millis)
                                .await
                        } else {
                            let _ = self.abandon_operation(&receipt, reservation).await;
                            Ok(Outcome::Indeterminate)
                        }
                    }
                }
            }
            Decision::Duplicate => Ok(Outcome::InFlight),
            Decision::Replay { outcome, .. } => Ok(Outcome::Replayed {
                outcome: decode_operation_result(outcome)?,
            }),
            Decision::Indeterminate { .. } => Ok(Outcome::Indeterminate),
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
        let attach = session_attach_payload(frame)?;
        let subject = caller.subject_key();
        let mut session = self.lock();
        let requested_mode = attach.mode.or(mode).unwrap_or(AttachMode::Controller);
        let takeover = attach.takeover.unwrap_or(false);
        let resume_from_seq = attach.resume_from_seq.unwrap_or(0);
        let id = match attachment {
            Some(id) => id.clone(),
            None => AttachmentId::new(frame.id.as_str())
                .map_err(|_| ServerError::InvalidFrame("invalid attachment id".to_owned()))?,
        };
        let consumer = id.as_str().to_owned();
        let response_mode = requested_mode.clone();
        let reconnecting_same_binding = session
            .attachments()
            .generation_for(&id, &subject, &response_mode)
            .is_some();
        let result = match requested_mode {
            AttachMode::Observer => {
                if reconnecting_same_binding {
                    if let Some(generation) =
                        session
                            .attachments()
                            .generation_for(&id, &subject, &AttachMode::Observer)
                    {
                        session.attachments_mut().detach_generation(&id, generation);
                    }
                }
                session
                    .attachments_mut()
                    .attach_observer(id.clone(), subject.clone())
            }
            AttachMode::Controller => session
                .attachments_mut()
                .reserve_controller(
                    id.clone(),
                    subject.clone(),
                    takeover || reconnecting_same_binding,
                )
                .and_then(|mut reservation| {
                    session
                        .attachments_mut()
                        .grant(&mut reservation)
                        .map(|_| ())
                }),
        };
        result.map_err(attachment_error)?;
        if let Err(error) = session
            .delivery_mut()
            .register_consumer_at(&consumer, resume_from_seq)
        {
            session
                .attachments_mut()
                .detach(&AttachmentId::new(consumer).map_err(attachment_error)?);
            return Err(error.into());
        }
        let last_seq = session.delivery().high_water();
        let generation = session
            .attachments()
            .generation_for(&id, &subject, &response_mode)
            .ok_or(ServerError::NotAuthorizedAttachment)?;
        Ok(Outcome::Attached {
            session_id: resource.to_owned(),
            attachment_id: id,
            mode: response_mode,
            generation,
            created: false,
            last_seq,
        })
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
        session
            .delivery_mut()
            .unregister_consumer(attachment.as_str());
        Ok(Outcome::Executed {
            outcome: OperationResult::SessionDetached { detached: true },
        })
    }

    fn dispatch_ack(
        &mut self,
        frame: &Envelope<Value>,
        caller: &Authenticated,
        attachment: Option<&AttachmentId>,
        _resource: &str,
    ) -> Result<Outcome, ServerError> {
        let attachment = attachment
            .cloned()
            .ok_or(ServerError::NotAuthorizedAttachment)?;
        if frame
            .payload
            .get("consumer_id")
            .and_then(Value::as_str)
            .is_some_and(|consumer| consumer != attachment.as_str())
        {
            return Err(ServerError::InvalidFrame(
                "ACK consumer_id does not match the active attachment".to_owned(),
            ));
        }
        let sequence = frame
            .payload
            .get("last_seq")
            .and_then(Value::as_u64)
            .ok_or_else(|| ServerError::InvalidFrame("ACK requires last_seq".to_owned()))?;
        let mut session = self.lock();
        if !session
            .attachments()
            .belongs_to(&attachment, &caller.subject_key())
        {
            return Err(ServerError::NotAuthorizedAttachment);
        }
        session
            .delivery_mut()
            .acknowledge(attachment.as_str(), sequence)?;
        Ok(Outcome::Executed {
            outcome: OperationResult::Acknowledged { last_seq: sequence },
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
        admission_barrier: &mut Option<AdmissionBarrier>,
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
        let cancel = cancel_request(frame)?;
        let subject = caller.subject_key();
        let admission_order = std::sync::Arc::clone(&self.admission_order);
        let order_guard = admission_order.lock_owned().await;
        let (decision, turn_id) = {
            let mut session = self.lock();
            let Some(attachment) = attachment.cloned() else {
                return Err(ServerError::NotAuthorizedAttachment);
            };
            if !session.attachments().holds_control(&attachment) {
                return Err(ServerError::NotAuthorizedAttachment);
            }
            let turn_id = frame.turn_id.as_ref().ok_or_else(|| {
                ServerError::InvalidFrame("CANCEL_TURN requires turn_id".to_owned())
            })?;
            let turn_id = turn_id.as_str().to_owned();
            let decision = session.admission_mut().admit(frame, &subject, resource)?;
            (decision, turn_id)
        };
        drop(order_guard);
        let decision = self.reconcile_durable_decision(decision, false).await?;
        if let Some(barrier) = admission_barrier.as_mut() {
            barrier.release();
        }
        match decision {
            Decision::Execute(receipt, reservation) => {
                let execution = { self.lock().execution_for(&turn_id, &subject) };
                let execution_id = match execution {
                    Ok(execution_id) => execution_id,
                    Err(_) => {
                        let outcome = OperationResult::Rejected {
                            code: "TURN_NOT_FOUND".to_owned(),
                            message: "the turn is not known to this session".to_owned(),
                            retryable: false,
                        };
                        return self
                            .settle_result(&receipt, &reservation, outcome, false, now_millis)
                            .await;
                    }
                };
                let runtime_outcome = match runtime {
                    Some(runtime) => match runtime.capabilities.execution.as_ref() {
                        Some(execution) => Some(
                            ExecutionControl::cancel(execution.as_ref(), &execution_id, cancel)
                                .await,
                        ),
                        _ => None,
                    },
                    None => None,
                };
                let session = self.lock();
                match runtime_outcome {
                    Some(Ok(())) => {
                        let outcome = OperationResult::CancellationRequested {
                            turn_id,
                            execution_id: execution_id.as_str().to_owned(),
                        };
                        drop(session);
                        self.settle_result(&receipt, &reservation, outcome, true, now_millis)
                            .await
                    }
                    Some(Err(error)) => {
                        if let Some(outcome) = runtime_cancel_rejection(&error) {
                            drop(session);
                            self.settle_result(&receipt, &reservation, outcome, false, now_millis)
                                .await
                        } else {
                            drop(session);
                            let _ = self.abandon_operation(&receipt, reservation).await;
                            Ok(Outcome::Indeterminate)
                        }
                    }
                    None => {
                        let outcome = OperationResult::Rejected {
                            code: "CAPABILITY_REQUIRED".to_owned(),
                            message: "runtime.execution is not installed".to_owned(),
                            retryable: false,
                        };
                        drop(session);
                        self.settle_result(&receipt, &reservation, outcome, false, now_millis)
                            .await
                    }
                }
            }
            Decision::Duplicate => Ok(Outcome::InFlight),
            Decision::Replay { outcome, .. } => Ok(Outcome::Replayed {
                outcome: decode_operation_result(outcome)?,
            }),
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
        admission_barrier: &mut Option<AdmissionBarrier>,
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
        let input = user_input(frame)?;
        let turn_id = frame
            .turn_id
            .as_ref()
            .ok_or_else(|| ServerError::InvalidFrame("USER_INPUT requires turn_id".to_owned()))?
            .as_str()
            .to_owned();
        let subject = caller.subject_key();
        let admission_order = std::sync::Arc::clone(&self.admission_order);
        let order_guard = admission_order.lock_owned().await;
        let decision = {
            let mut session = self.lock();
            let Some(attachment) = attachment.cloned() else {
                return Err(ServerError::NotAuthorizedAttachment);
            };
            if !session.attachments().holds_control(&attachment) {
                return Err(ServerError::NotAuthorizedAttachment);
            }
            session.admission_mut().admit(frame, &subject, resource)?
        };
        drop(order_guard);
        let decision = self
            .reconcile_durable_submission_decision(decision, &turn_id, &input)
            .await?;
        if let Some(barrier) = admission_barrier.as_mut() {
            barrier.release();
        }
        match decision {
            Decision::Execute(receipt, reservation) => {
                if self.lock().has_execution_turn(&turn_id, &subject) {
                    let outcome = OperationResult::Rejected {
                        code: "DUPLICATE_TURN".to_owned(),
                        message: "the turn identifier is already in use".to_owned(),
                        retryable: false,
                    };
                    return self
                        .settle_result(&receipt, &reservation, outcome, false, now_millis)
                        .await;
                }
                if input.queue_policy == Some(raep_types::QueuePolicy::Steer) {
                    let active = self.lock().active_execution_for(&subject)?;
                    if let Some((active_turn, execution_id)) = active {
                        let fingerprint = raep_core::Fingerprint::new(receipt.fingerprint.clone())
                            .map_err(|_| {
                                ServerError::InvalidState(
                                    "the admitted fingerprint is invalid".to_owned(),
                                )
                            })?;
                        let steering = match runtime.as_ref() {
                            Some(runtime) if runtime.capabilities.supports_steering() => {
                                match runtime.capabilities.execution.as_ref() {
                                    Some(execution) => Some(
                                        ExecutionControl::steer(
                                            execution.as_ref(),
                                            &execution_id,
                                            input.clone(),
                                            &receipt.key,
                                            &fingerprint,
                                        )
                                        .await,
                                    ),
                                    None => None,
                                }
                            }
                            _ => None,
                        };
                        match steering {
                            Some(Ok(state)) => {
                                let active_turn =
                                    raep_types::TurnId::new(active_turn).map_err(|error| {
                                        ServerError::InvalidFrame(error.to_string())
                                    })?;
                                let update = raep_types::SteeringUpdate {
                                    operation_id: receipt.key.operation().to_owned(),
                                    execution_id: execution_id.as_str().to_owned(),
                                    mode: raep_types::SteeringMode::Steer,
                                    state,
                                    reason: None,
                                };
                                let outcome = OperationResult::SteeringResult {
                                    turn_id: active_turn.as_str().to_owned(),
                                    execution_id: execution_id.as_str().to_owned(),
                                    state,
                                };
                                let payload = serde_json::to_value(update).map_err(|error| {
                                    ServerError::InvalidFrame(error.to_string())
                                })?;
                                return self
                                    .publish_operation_event(OperationEventCommit {
                                        session_id: resource,
                                        kind: StandardFrameType::SteeringUpdate,
                                        payload,
                                        turn_id: Some(active_turn),
                                        job_id: None,
                                        receipt: &receipt,
                                        reservation: &reservation,
                                        outcome,
                                        timestamp: now_millis,
                                    })
                                    .await;
                            }
                            Some(Err(error)) => {
                                if let Some(outcome) = runtime_rejection(&error) {
                                    return self
                                        .settle_result(
                                            &receipt,
                                            &reservation,
                                            outcome,
                                            false,
                                            now_millis,
                                        )
                                        .await;
                                }
                                let _ = self.abandon_operation(&receipt, reservation).await;
                                return Ok(Outcome::Indeterminate);
                            }
                            None => {
                                let outcome = OperationResult::Rejected {
                                    code: "CAPABILITY_REQUIRED".to_owned(),
                                    message:
                                        "runtime.steering is not installed for the active execution"
                                            .to_owned(),
                                    retryable: false,
                                };
                                return self
                                    .settle_result(
                                        &receipt,
                                        &reservation,
                                        outcome,
                                        false,
                                        now_millis,
                                    )
                                    .await;
                            }
                        }
                    }
                }
                // The operation is admitted and reserved. The lock is gone
                // before the runtime call: no lock survives an await.
                let runtime_outcome = match runtime {
                    Some(runtime) => match runtime.capabilities.execution.as_ref() {
                        Some(execution) => {
                            let fingerprint = raep_core::Fingerprint::new(
                                receipt.fingerprint.clone(),
                            )
                            .map_err(|_| {
                                ServerError::InvalidState(
                                    "the admitted fingerprint is invalid".to_owned(),
                                )
                            })?;
                            Some(
                                ExecutionControl::submit_idempotent(
                                    execution.as_ref(),
                                    &entity_id(resource)?,
                                    input.clone(),
                                    &receipt.key,
                                    &fingerprint,
                                )
                                .await,
                            )
                        }
                        None => None,
                    },
                    None => None,
                };
                match runtime_outcome {
                    Some(Ok(execution)) => {
                        if self
                            .lock()
                            .bind_execution(&turn_id, execution.clone(), &subject)
                            .is_err()
                        {
                            let _ = self.abandon_operation(&receipt, reservation).await;
                            return Ok(Outcome::Indeterminate);
                        }
                        let (_, outcome) = match self
                            .publish_accepted_submission(
                                resource, &turn_id, &execution, &input, &receipt, now_millis,
                            )
                            .await
                        {
                            Ok(published) => published,
                            Err(_) => {
                                let _ = self.abandon_operation(&receipt, reservation).await;
                                return Ok(Outcome::Indeterminate);
                            }
                        };
                        self.settle_accepted_submission(&reservation, outcome, now_millis)
                    }
                    Some(Err(error)) => {
                        if let Some(outcome) = runtime_rejection(&error) {
                            self.settle_result(&receipt, &reservation, outcome, false, now_millis)
                                .await
                        } else {
                            let _ = self.abandon_operation(&receipt, reservation).await;
                            Ok(Outcome::Indeterminate)
                        }
                    }
                    None => {
                        let outcome = OperationResult::Rejected {
                            code: "CAPABILITY_REQUIRED".to_owned(),
                            message: "runtime.execution is not installed".to_owned(),
                            retryable: false,
                        };
                        self.settle_result(&receipt, &reservation, outcome, false, now_millis)
                            .await
                    }
                }
            }
            Decision::Duplicate => Ok(Outcome::InFlight),
            Decision::Replay { outcome, .. } => Ok(Outcome::Replayed {
                outcome: decode_operation_result(outcome)?,
            }),
            Decision::Indeterminate { .. } => Ok(Outcome::Indeterminate),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn dispatch_configuration<S, E, O, H, C, J>(
        &mut self,
        frame: &Envelope<Value>,
        caller: &Authenticated,
        attachment: Option<&AttachmentId>,
        mode: Option<AttachMode>,
        resource: &str,
        now_millis: i64,
        admission_barrier: &mut Option<AdmissionBarrier>,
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
        let request: raep_types::SessionConfigure = serde_json::from_value(frame.payload.clone())
            .map_err(|error| {
            ServerError::InvalidFrame(format!("invalid SESSION_CONFIGURE payload: {error}"))
        })?;
        let subject = caller.subject_key();
        let admission_order = std::sync::Arc::clone(&self.admission_order);
        let order_guard = admission_order.lock_owned().await;
        let decision = {
            let mut session = self.lock();
            let Some(attachment) = attachment.cloned() else {
                return Err(ServerError::NotAuthorizedAttachment);
            };
            if !session.attachments().belongs_to(&attachment, &subject)
                || !session.attachments().holds_control(&attachment)
            {
                return Err(ServerError::NotAuthorizedAttachment);
            }
            session.admission_mut().admit(frame, &subject, resource)?
        };
        drop(order_guard);
        let decision = self.reconcile_durable_decision(decision, false).await?;
        if let Some(barrier) = admission_barrier.as_mut() {
            barrier.release();
        }
        match decision {
            Decision::Execute(receipt, reservation) => {
                let runtime_result = match runtime {
                    Some(runtime) => match runtime.capabilities.configuration.as_ref() {
                        Some(configuration) => Some(
                            raep_ports::Configuration::apply(
                                configuration.as_ref(),
                                &entity_id(resource)?,
                                raep_ports::ConfigurationChange {
                                    expected_revision: Some(request.expected_revision),
                                    override_value: request.override_value,
                                    apply_now: request.apply == raep_types::ConfigurationApply::Now,
                                },
                            )
                            .await,
                        ),
                        None => None,
                    },
                    None => None,
                };
                let result = match runtime_result {
                    Some(Ok(raep_ports::ConfigurationOutcome::Applied { revision })) => {
                        raep_types::SessionConfigurationResult::Applied { revision }
                    }
                    Some(Ok(raep_ports::ConfigurationOutcome::Deferred { revision })) => {
                        raep_types::SessionConfigurationResult::Deferred { revision }
                    }
                    Some(Ok(raep_ports::ConfigurationOutcome::Conflict { current })) => {
                        raep_types::SessionConfigurationResult::Conflict { current }
                    }
                    Some(Ok(raep_ports::ConfigurationOutcome::Unsupported { fields })) => {
                        raep_types::SessionConfigurationResult::Unsupported { fields }
                    }
                    Some(Ok(raep_ports::ConfigurationOutcome::Unauthorized { fields })) => {
                        raep_types::SessionConfigurationResult::Unauthorized { fields }
                    }
                    Some(Err(error)) => {
                        let Some(outcome) = runtime_rejection(&error) else {
                            let _ = self.abandon_operation(&receipt, reservation).await;
                            return Ok(Outcome::Indeterminate);
                        };
                        return self
                            .settle_result(&receipt, &reservation, outcome, false, now_millis)
                            .await;
                    }
                    None => {
                        let rejected = OperationResult::Rejected {
                            code: "CAPABILITY_REQUIRED".to_owned(),
                            message: "runtime.configuration is not installed".to_owned(),
                            retryable: false,
                        };
                        return self
                            .settle_result(&receipt, &reservation, rejected, false, now_millis)
                            .await;
                    }
                };
                let accepted = matches!(
                    result,
                    raep_types::SessionConfigurationResult::Applied { .. }
                        | raep_types::SessionConfigurationResult::Deferred { .. }
                );
                let outcome = OperationResult::SessionConfiguration { result };
                self.settle_result(&receipt, &reservation, outcome, accepted, now_millis)
                    .await
            }
            Decision::Duplicate => Ok(Outcome::InFlight),
            Decision::Replay { outcome, .. } => Ok(Outcome::Replayed {
                outcome: decode_operation_result(outcome)?,
            }),
            Decision::Indeterminate { .. } => Ok(Outcome::Indeterminate),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn dispatch_extension<S, E, O, H, C, J>(
        &mut self,
        operations: &raep_types::OperationCatalog,
        frame: &Envelope<Value>,
        caller: &Authenticated,
        attachment: Option<&AttachmentId>,
        mode: Option<AttachMode>,
        resource: &str,
        now_millis: i64,
        admission_barrier: &mut Option<AdmissionBarrier>,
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
        let FrameType::Extension(operation) = &frame.kind else {
            return Err(ServerError::UnsupportedOperation(operation_name(
                &frame.kind,
            )));
        };
        let descriptor = operations
            .latest(operation)
            .cloned()
            .ok_or_else(|| ServerError::UnsupportedOperation(operation.clone()))?;
        let Some(runtime) = runtime else {
            return Err(ServerError::CapabilityRequired("operations".to_owned()));
        };
        let Some(invoker) = runtime.operation_access else {
            return Err(ServerError::CapabilityRequired("operations".to_owned()));
        };
        let subject = caller.subject_key();
        let order = std::sync::Arc::clone(&self.admission_order);
        let order_guard = order.lock_owned().await;
        let decision = {
            let mut session = self.lock();
            let Some(attachment) = attachment.cloned() else {
                return Err(ServerError::NotAuthorizedAttachment);
            };
            if !session.attachments().holds_control(&attachment) {
                return Err(ServerError::NotAuthorizedAttachment);
            }
            session.admission_mut().admit(frame, &subject, resource)?
        };
        drop(order_guard);
        let decision = self.reconcile_durable_decision(decision, true).await?;
        if let Some(barrier) = admission_barrier.as_mut() {
            barrier.release();
        }
        match decision {
            Decision::Execute(receipt, reservation) => {
                let fingerprint = raep_core::Fingerprint::new(receipt.fingerprint.clone())
                    .map_err(|_| {
                        ServerError::InvalidState("the admitted fingerprint is invalid".to_owned())
                    })?;
                let addressed = entity_id(resource)?;
                match invoker
                    .invoke(
                        &descriptor,
                        &addressed,
                        frame.payload.clone(),
                        &receipt.key,
                        &fingerprint,
                    )
                    .await
                {
                    Ok(result) => {
                        let outcome = OperationResult::ExtensionOperation {
                            operation: descriptor.id,
                            version: descriptor.version,
                            result,
                        };
                        self.settle_result(&receipt, &reservation, outcome, true, now_millis)
                            .await
                    }
                    Err(error) => {
                        if let Some(outcome) = runtime_rejection(&error) {
                            self.settle_result(&receipt, &reservation, outcome, false, now_millis)
                                .await
                        } else {
                            let _ = self.abandon_operation(&receipt, reservation).await;
                            Ok(Outcome::Indeterminate)
                        }
                    }
                }
            }
            Decision::Duplicate => Ok(Outcome::InFlight),
            Decision::Replay { outcome, .. } => Ok(Outcome::Replayed {
                outcome: decode_operation_result(outcome)?,
            }),
            Decision::Indeterminate { .. } => Ok(Outcome::Indeterminate),
        }
    }
}

/// Decodes and validates the fields required before a runtime session may be
/// created or attached.
pub fn session_attach_payload(
    frame: &Envelope<Value>,
) -> Result<raep_types::SessionAttach, ServerError> {
    let attach: raep_types::SessionAttach =
        serde_json::from_value(frame.payload.clone()).map_err(|error| {
            ServerError::InvalidFrame(format!("invalid SESSION_ATTACH payload: {error}"))
        })?;
    if attach.agent_id.trim().is_empty() {
        return Err(ServerError::InvalidFrame(
            "SESSION_ATTACH agent_id must not be empty".to_owned(),
        ));
    }
    if attach.agent_override.is_some() || attach.options.is_some() {
        return Err(ServerError::CapabilityRequired(
            "runtime.sessions.configuration".to_owned(),
        ));
    }
    Ok(attach)
}

/// Projects the wire cancellation payload onto the runtime contract.
fn cancel_request(frame: &Envelope<Value>) -> Result<raep_types::CancelTurn, ServerError> {
    serde_json::from_value(frame.payload.clone())
        .map_err(|error| ServerError::InvalidFrame(format!("invalid CANCEL_TURN payload: {error}")))
}

/// Converts a session resource name into the runtime's identifier.
fn entity_id(resource: &str) -> Result<raep_domain::EntityId, ServerError> {
    raep_domain::EntityId::new(resource)
        .map_err(|_| ServerError::InvalidFrame("invalid session identifier".to_owned()))
}

/// Projects the wire input payload onto the runtime input contract.
fn user_input(frame: &Envelope<Value>) -> Result<raep_types::UserInput, ServerError> {
    let input: raep_types::UserInput =
        serde_json::from_value(frame.payload.clone()).map_err(|error| {
            ServerError::InvalidFrame(format!("invalid USER_INPUT payload: {error}"))
        })?;
    input.validate().map_err(|error| {
        ServerError::InvalidFrame(format!("invalid USER_INPUT payload: {error}"))
    })?;
    Ok(input)
}

pub(crate) fn user_input_accepted_payload(
    turn_id: &str,
    execution_id: &str,
    input: &raep_types::UserInput,
) -> Value {
    let content = match (&input.prompt, &input.content) {
        (Some(prompt), None) => json!([{"type": "text", "text": prompt}]),
        (None, Some(content)) => json!(content),
        _ => Value::Null,
    };
    json!({
        "turn_id": turn_id,
        "execution_id": execution_id,
        "origin": {"kind": "user"},
        "content": content,
        "position": 0,
    })
}

fn decode_operation_result(outcome: Option<Value>) -> Result<Option<OperationResult>, ServerError> {
    outcome
        .map(|value| serde_json::from_value(value).map_err(|_| ServerError::OutcomeNotRetained))
        .transpose()
}

/// Converts only definite runtime failures into replayable rejections.
///
/// An opaque adapter error is classified as requiring reconciliation by the
/// port contract; it must never be presented as a rejection that invites a
/// caller to repeat an effect that may already have happened.
pub(crate) fn runtime_rejection(error: &impl raep_ports::AdapterError) -> Option<OperationResult> {
    let (code, retryable) = match error.recovery() {
        raep_ports::Recovery::Reconcile => return None,
        raep_ports::Recovery::Retry => ("UNAVAILABLE", true),
        raep_ports::Recovery::DoNotRetry => ("INTERNAL", false),
    };
    let message = error.to_string().chars().take(512).collect();
    Some(OperationResult::Rejected {
        code: code.to_owned(),
        message,
        retryable,
    })
}

fn runtime_cancel_rejection(error: &impl raep_ports::AdapterError) -> Option<OperationResult> {
    let recovery = error.recovery();
    let message = error.to_string();
    let dyn_error: &dyn std::error::Error = error;
    if let Some(runtime) = dyn_error.downcast_ref::<raep_ports::RuntimeError>() {
        return match runtime {
            raep_ports::RuntimeError::NotFound => {
                Some(job_rejection("TURN_NOT_FOUND", message, false))
            }
            raep_ports::RuntimeError::Conflict { .. } => {
                Some(job_rejection("TURN_NOT_ACTIVE", message, false))
            }
            raep_ports::RuntimeError::Denied { .. } => {
                Some(job_rejection("FORBIDDEN", message, false))
            }
            raep_ports::RuntimeError::Failed {
                retryable: true, ..
            } => Some(job_rejection("UNAVAILABLE", message, true)),
            raep_ports::RuntimeError::Failed {
                retryable: false, ..
            }
            | raep_ports::RuntimeError::Unsupported
            | raep_ports::RuntimeError::InvalidIdentifier => {
                Some(job_rejection("INTERNAL", message, false))
            }
            raep_ports::RuntimeError::OutcomeUnknown { .. } => None,
        };
    }
    let (code, retryable) = match recovery {
        raep_ports::Recovery::Reconcile => return None,
        raep_ports::Recovery::Retry => ("UNAVAILABLE", true),
        raep_ports::Recovery::DoNotRetry => ("INTERNAL", false),
    };
    Some(job_rejection(code, message, retryable))
}

fn operation_name(kind: &FrameType) -> String {
    match kind {
        FrameType::Standard(kind) => format!("{kind:?}"),
        FrameType::Extension(name) => name.clone(),
    }
}

/// Returns the RFC capability that gates a recognized optional operation.
/// The dispatcher uses this to report `CAPABILITY_REQUIRED` when a profile is
/// absent, rather than misclassifying the known operation as an unknown type.
fn missing_capability_for_operation(kind: &FrameType) -> Option<&'static str> {
    let FrameType::Standard(kind) = kind else {
        return None;
    };
    match kind {
        StandardFrameType::SessionConfigure => Some("reconfigure"),
        StandardFrameType::SessionExport => Some("export"),
        StandardFrameType::SessionImport | StandardFrameType::ImportCommitRequest => Some("import"),
        StandardFrameType::SessionFork => Some("fork"),
        StandardFrameType::SessionRewind => Some("rewind"),
        StandardFrameType::SessionCompact | StandardFrameType::ContextPin => Some("compaction"),
        StandardFrameType::InputStreamStart
        | StandardFrameType::InputStreamData
        | StandardFrameType::InputStreamEnd => Some("input.stream"),
        StandardFrameType::CancelJob | StandardFrameType::JobGet | StandardFrameType::JobList => {
            Some("jobs")
        }
        StandardFrameType::ToolApprovalResponse => Some("approvals"),
        StandardFrameType::ClientToolResult => Some("client_tools"),
        StandardFrameType::HistoryGet => Some("history"),
        StandardFrameType::PresenceUpdate => Some("collaboration"),
        StandardFrameType::DelegatorControl | StandardFrameType::Handoff => Some("delegation"),
        _ => None,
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

fn job_adapter_error(error: impl raep_ports::AdapterError) -> ServerError {
    ServerError::Runtime(format!("job adapter failure: {error}"))
}

fn job_read_error<J: JobControl>(error: J::Error) -> ServerError {
    match J::classify_error(&error) {
        raep_ports::JobControlFailure::NotFound => ServerError::JobNotFound,
        raep_ports::JobControlFailure::Denied => ServerError::Forbidden(error.to_string()),
        raep_ports::JobControlFailure::NotRunning
        | raep_ports::JobControlFailure::Retryable
        | raep_ports::JobControlFailure::Reconcile
        | raep_ports::JobControlFailure::Rejected => job_adapter_error(error),
    }
}

fn job_rejection(code: &str, message: String, retryable: bool) -> OperationResult {
    OperationResult::Rejected {
        code: code.to_owned(),
        message: message.chars().take(512).collect(),
        retryable,
    }
}

#[cfg(test)]
mod tests {
    use super::{is_supported_operation, missing_capability_for_operation};
    use raep_types::{FrameType, OperationCatalog, StandardFrameType};

    #[test]
    fn only_operations_with_dispatch_handlers_are_reported_as_supported() {
        let catalog = OperationCatalog::new(1);
        for kind in [
            StandardFrameType::SessionAttach,
            StandardFrameType::SessionDetach,
            StandardFrameType::Ack,
            StandardFrameType::UserInput,
            StandardFrameType::CancelTurn,
            StandardFrameType::SessionClose,
        ] {
            assert!(is_supported_operation(
                &FrameType::Standard(kind),
                &catalog,
                false,
                false,
            ));
        }
        for kind in [
            StandardFrameType::HistoryGet,
            StandardFrameType::JobGet,
            StandardFrameType::JobList,
            StandardFrameType::CancelJob,
            StandardFrameType::SessionConfigure,
        ] {
            assert!(!is_supported_operation(
                &FrameType::Standard(kind),
                &catalog,
                false,
                false,
            ));
        }
        for kind in [
            StandardFrameType::JobGet,
            StandardFrameType::JobList,
            StandardFrameType::CancelJob,
        ] {
            assert!(is_supported_operation(
                &FrameType::Standard(kind),
                &catalog,
                false,
                true,
            ));
        }
        assert!(is_supported_operation(
            &FrameType::Standard(StandardFrameType::SessionClose),
            &catalog,
            false,
            false,
        ));
        assert_eq!(
            missing_capability_for_operation(&FrameType::Standard(StandardFrameType::CancelJob)),
            Some("jobs")
        );
        assert_eq!(
            missing_capability_for_operation(&FrameType::Standard(StandardFrameType::SessionFork)),
            Some("fork")
        );
    }
}
