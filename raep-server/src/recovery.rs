//! Restarts observation and reconciles persisted submissions on attach.
//! Reconciliation uses the retained identity and fingerprint, never a
//! resubmission constructed from new peer data.

use std::sync::Arc;

use raep_ports::{InvocationContext, OperationIntent};
use raep_types::{ExecutionAccepted, ResourceRef, Response};

use crate::{
    admission::OperationReceipt,
    bounds::ReplyLimit,
    connection::ConnectionContext,
    effects::EffectFailure,
    reservation::{AdmissionAuthority, AdmissionPlan, AdmissionResult},
    server::ProtocolServer,
    session::Session,
    ServerError,
};

impl ProtocolServer {
    pub(crate) async fn resume_session(
        &self,
        session: &Arc<Session>,
        _connection: &ConnectionContext,
        now_millis: i64,
    ) -> Result<(), ServerError> {
        let prepared = session.state().submissions.clone();
        for pending in prepared {
            if pending.key.resource() != &ResourceRef::Session(session.id().clone()) {
                return Err(ServerError::InvalidDurableBinding);
            }
            let receipt = OperationReceipt {
                key: pending.key.clone(),
                fingerprint: pending.fingerprint,
            };
            let reserved = self
                .reserve_effect(
                    session.clone(),
                    AdmissionPlan {
                        receipt,
                        intent: OperationIntent::Submission {
                            input: Box::new(pending.input.clone()),
                            negotiated: pending.negotiated.clone(),
                        },
                        now_millis,
                        retry: true,
                        starts_execution: true,
                        close: false,
                        authority: AdmissionAuthority::RecoveredSubmission,
                    },
                )
                .await;
            let response = match reserved {
                Ok(AdmissionResult::Replay(response)) => response,
                Err(ServerError::OperationInFlight) => continue,
                Err(error) => return Err(error),
                Ok(AdmissionResult::Execute(operation)) => {
                    // Restoring a submission must never widen its original
                    // optional negotiation. Runtime stable-key reconciliation
                    // uses the durably retained identity, not the new peer.
                    let context = InvocationContext::new(
                        pending.key.clone(),
                        operation.receipt.fingerprint.clone(),
                        pending.negotiated,
                    );
                    let outcome = self
                        .runtime
                        .execution()
                        .submit(&context, session.id(), pending.input)
                        .await
                        .map(|execution| Response::Accepted(ExecutionAccepted { execution }))
                        .map_err(EffectFailure::from);
                    operation
                        .settle(
                            None,
                            outcome,
                            crate::control::wall_millis()?,
                            &ReplyLimit {
                                request: raep_types::FrameId::generate(),
                                bytes: usize::try_from(self.config().connection.frame_bytes.get())
                                    .unwrap_or(usize::MAX),
                            },
                        )
                        .await?
                }
            };
            if !matches!(&response, Response::Rejected(error)
                if error.code == raep_types::ErrorCode::Standard(raep_types::StandardErrorCode::Indeterminate))
            {
                session
                    .state()
                    .submissions
                    .retain(|queued| queued.key != pending.key);
            }
        }
        self.watch_pending(session)
    }
}
