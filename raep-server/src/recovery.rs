//! Reconcile a persisted submission under the same bounded supervisor as
//! ordinary admission. Dropping Attach only drops the wait, not a journal
//! reservation or the task responsible for its settlement.
use raep_ports::OperationIntent;
use raep_types::{ExecutionAccepted, ResourceRef, Response};
use std::sync::Arc;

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
        // Recover executions already accepted by the host before attempting
        // effects that would compete for their observation slots.
        self.watch_pending(session)?;
        if self.journal.is_none() {
            return Ok(());
        }
        let prepared = session.state().submissions.clone();
        for pending in prepared {
            if pending.key.resource() != &ResourceRef::Session(session.id().clone()) {
                return Err(ServerError::InvalidDurableBinding);
            }
            let Ok(slot) = self.tasks.reserve() else {
                // Keep the prepared records. Another attach or explicit
                // stable-key retry can reconcile them without blocking Cancel.
                break;
            };
            let server = self.shared_for_task();
            let session = session.clone();
            let worker = self.tasks.spawn(slot, async move {
                let receipt = OperationReceipt {
                    key: pending.key,
                    fingerprint: pending.fingerprint,
                };
                let reserved = server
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
                let operation = match reserved {
                    Ok(AdmissionResult::Replay(_))
                    | Err(ServerError::OperationInFlight | ServerError::TaskLimit) => return Ok(()),
                    Err(error) => return Err(error),
                    Ok(AdmissionResult::Execute(operation)) => operation,
                };
                let runtime = server.runtime.clone();
                let reply = ReplyLimit {
                    request: raep_types::FrameId::generate(),
                    bytes: usize::try_from(server.config().connection.frame_bytes.get())
                        .unwrap_or(usize::MAX),
                };
                drop(server);
                let context = operation.context(&pending.negotiated);
                let outcome = runtime
                    .execution()
                    .submit(&context, session.id(), pending.input)
                    .await
                    .map(|execution| Response::Accepted(ExecutionAccepted { execution }))
                    .map_err(EffectFailure::from);
                operation
                    .settle(None, outcome, crate::control::wall_millis()?, &reply)
                    .await?;
                Ok(())
            })?;
            worker.await.map_err(|_| ServerError::Indeterminate)??;
        }
        Ok(())
    }
}
