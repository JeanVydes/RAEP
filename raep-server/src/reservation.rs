//! One reservation over a volatile or fenced durable session. The store is
//! the receipt authority for a durable session; the local registry is then
//! never consulted for operation admission.
use std::sync::Arc;

mod controller;
pub(crate) use controller::ControllerWindow;
mod settlement;
mod submission;
pub(crate) use submission::SubmissionPath;

use raep_core::Reservation;
use raep_ports::{
    DurableAdmission, DurableSessionJournal, InteractionDenial, OperationIntent,
    OperationReservation,
};
use raep_types::{AttachMode, AttachmentId, Domain, InteractionId, Response, StandardErrorCode};

use crate::{
    admission::{Decision, OperationReceipt},
    connection::ConnectionContext,
    effects::protocol_error,
    server::ProtocolServer,
    session::Session,
    ServerError,
};

/// An exact attachment verified at the ordered admission boundary, or
/// a prepared submission restored from the authenticated durable journal.
pub(crate) enum AdmissionAuthority<'a> {
    Current {
        connection: &'a ConnectionContext,
        attachment: &'a AttachmentId,
        generation: u64,
        controller_required: bool,
    },
    RecoveredSubmission,
}

pub(crate) struct AdmissionPlan<'a, D: Domain> {
    pub(crate) receipt: OperationReceipt<D>,
    pub(crate) intent: OperationIntent<D>,
    pub(crate) now_millis: i64,
    pub(crate) retry: bool,
    pub(crate) starts_execution: bool,
    pub(crate) close: bool,
    pub(crate) authority: AdmissionAuthority<'a>,
}

pub(crate) enum AdmissionResult<D: Domain> {
    Execute(Box<AdmittedOperation<D>>),
    Replay(Response<D>),
    Reconcile(OperationReceipt<D>),
}

enum ReservationOwner<D: Domain> {
    Volatile(Option<Reservation<D::Resource>>),
    Durable {
        journal: Arc<dyn DurableSessionJournal<D>>,
        fencing_token: u64,
    },
}

pub(crate) struct AdmittedOperation<D: Domain> {
    pub(crate) receipt: OperationReceipt<D>,
    pub(crate) submission_path: SubmissionPath,
    session: Arc<Session<D>>,
    observer: Option<Box<crate::observations::ObservationReservation<D>>>,
    owner: ReservationOwner<D>,
    interaction: Option<InteractionId>,
    submission: Option<Box<raep_types::CapabilitySet>>,
    starts_execution: bool,
    close: bool,
    epoch: u64,
}

impl<D: Domain> ProtocolServer<D> {
    pub(crate) async fn reserve_effect(
        &self,
        session: Arc<Session<D>>,
        plan: AdmissionPlan<'_, D>,
    ) -> Result<AdmissionResult<D>, ServerError> {
        let AdmissionPlan {
            receipt,
            intent,
            now_millis,
            retry: retry_with_stable_key,
            starts_execution,
            close,
            authority,
        } = plan;
        if self.journal.is_some() {
            self.prepare_session(&session).await?;
        }
        // Controller replacement takes this same permit. Authority is granted
        // here before persisting an intent that can later trigger recovery.
        let _lane = session
            .delivery_permit()
            .await
            .map_err(|_| ServerError::SessionClosed)?;
        let now_millis = now_millis.max(crate::control::wall_millis()?);
        let accepts_effects = match authority {
            AdmissionAuthority::Current {
                connection,
                attachment,
                generation,
                controller_required,
            } => {
                self.validate_connection(connection, now_millis)?;
                let state = session.state();
                let mode = state
                    .attachments
                    .mode_for_generation(attachment, connection.principal(), generation)
                    .ok_or(ServerError::NotAuthorizedAttachment)?;
                if controller_required && mode != AttachMode::Controller {
                    return Err(ServerError::NotAuthorizedAttachment);
                }
                state.attachments.accepts_effects()
            }
            AdmissionAuthority::RecoveredSubmission if self.journal.is_some() => {
                let state = session.state();
                // A concurrent worker may have settled this snapshot before
                // we reached the permit. Never resurrect an expired receipt.
                if !state
                    .submissions
                    .iter()
                    .any(|p| p.key == receipt.key && p.fingerprint == receipt.fingerprint)
                {
                    return Err(ServerError::OperationInFlight);
                }
                state.attachments.accepts_effects()
            }
            AdmissionAuthority::RecoveredSubmission => {
                return Err(ServerError::InvalidDurableBinding)
            }
        };
        let epoch = session.state().epoch;
        // Saturation disables new effects, never the lookup of an existing
        // receipt. No slot is needed to settle an interaction or cancel.
        let observer = if starts_execution && accepts_effects {
            self.reserve_observer(epoch, Self::fence(&session)?)
                .ok()
                .map(Box::new)
        } else {
            None
        };
        let allow_effect = accepts_effects
            && (!starts_execution || observer.is_some())
            && (!starts_execution || {
                let state = session.state();
                state.pending.len().saturating_add(state.starting)
                    < self.config().admission.executions_per_session.get()
            });
        let effect_limit = || {
            if accepts_effects {
                ServerError::TaskLimit
            } else {
                ServerError::SessionClosed
            }
        };
        let interaction = match &intent {
            OperationIntent::RespondInteraction { interaction, .. } => Some(interaction.clone()),
            _ => None,
        };
        if let Some(journal) = &self.journal {
            let fencing_token = Self::fence(&session)?.ok_or(ServerError::InvalidDurableBinding)?;
            let reservation = OperationReservation {
                session: session.id().clone(),
                key: receipt.key.clone(),
                fingerprint: receipt.fingerprint.clone(),
                now_millis,
                retention_millis: self.retention_millis,
                intent,
                retry_with_stable_key,
                allow_effect,
            };
            let result = journal
                .reserve_operation(&reservation, fencing_token)
                .await?;
            return match result {
                DurableAdmission::Fresh | DurableAdmission::Reclaimed => {
                    let submission_path =
                        submission::path(&session, &result, &receipt, &reservation.intent)?;
                    begin(&session, starts_execution, close);
                    Ok(AdmissionResult::Execute(Box::new(AdmittedOperation {
                        submission_path,
                        observer,
                        submission: submission::bind(&session, &receipt, &reservation.intent)?,
                        receipt,
                        session: session.clone(),
                        interaction,
                        starts_execution,
                        close,
                        epoch,
                        owner: ReservationOwner::Durable {
                            journal: journal.clone(),
                            fencing_token,
                        },
                    })))
                }
                DurableAdmission::InteractionDenied(denial) => Err(denied(denial)),
                DurableAdmission::EffectLimit => Err(effect_limit()),
                DurableAdmission::Replayed { outcome } => Ok(AdmissionResult::Replay(*outcome)),
                DurableAdmission::InFlight => Err(ServerError::OperationInFlight),
                DurableAdmission::Indeterminate => Err(ServerError::Indeterminate),
                DurableAdmission::Conflict => Err(ServerError::IdempotencyConflict),
            };
        }
        let decision = {
            let mut state = session.state();
            let expire_before = now_millis
                .checked_sub(self.retention_millis)
                .ok_or(ServerError::InvalidDurableBinding)?;
            let state = &mut *state;
            state.admission.expire(expire_before, &state.pending);
            if allow_effect {
                match state.admission.admit(receipt)? {
                    Decision::Indeterminate { receipt } if retry_with_stable_key => {
                        state.admission.retry_indeterminate(receipt)?
                    }
                    other => other,
                }
            } else {
                match state.admission.inspect(receipt).map_err(|error| {
                    if matches!(error, ServerError::TaskLimit) {
                        effect_limit()
                    } else {
                        error
                    }
                })? {
                    Decision::Indeterminate { .. } if retry_with_stable_key => {
                        return Err(effect_limit())
                    }
                    other => other,
                }
            }
        };
        match decision {
            Decision::Execute(receipt, reservation) => {
                if let OperationIntent::RespondInteraction {
                    interaction,
                    answer,
                } = &intent
                {
                    let mut state = session.state();
                    if let Err(denial) =
                        state
                            .interactions
                            .claim(&receipt.key, interaction, answer, now_millis)
                    {
                        state.admission.discard_unstarted(reservation);
                        return Err(denied(denial));
                    }
                }
                begin(&session, starts_execution, close);
                Ok(AdmissionResult::Execute(Box::new(AdmittedOperation {
                    observer,
                    submission: submission::bind(&session, &receipt, &intent)?,
                    receipt,
                    session: session.clone(),
                    submission_path: SubmissionPath::Dispatch,
                    owner: ReservationOwner::Volatile(Some(reservation)),
                    interaction,
                    starts_execution,
                    close,
                    epoch,
                })))
            }
            Decision::Replay { outcome, .. } => Ok(AdmissionResult::Replay(*outcome)),
            Decision::Reconcile(receipt) => Ok(AdmissionResult::Reconcile(receipt)),
            Decision::Duplicate => Err(ServerError::OperationInFlight),
            Decision::Indeterminate { .. } => Err(ServerError::Indeterminate),
        }
    }
}

fn begin<D: Domain>(session: &Session<D>, starts_execution: bool, close: bool) {
    let mut state = session.state();
    if starts_execution {
        state.starting = state.starting.saturating_add(1);
    }
    if close {
        state.attachments.begin_close();
    }
}

fn denied(denial: InteractionDenial) -> ServerError {
    let (code, detail) = match denial {
        InteractionDenial::NotFound => (StandardErrorCode::NotFound, "interaction is not pending"),
        InteractionDenial::InvalidPrecondition => (
            StandardErrorCode::InvalidPrecondition,
            "interaction answer is incompatible or expired",
        ),
        InteractionDenial::Conflict => (
            StandardErrorCode::Conflict,
            "an interaction answer is already admitted",
        ),
    };
    ServerError::Wire(protocol_error(code, detail))
}
