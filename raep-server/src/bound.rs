//! Admission and runtime execution for an authorized session binding.
use crate::{
    admission::OperationReceipt,
    connection::ConnectionContext,
    dispatch::{release, AdmissionBarrier, RequestClock},
    effects::{self, protocol_error, EffectFailure},
    request_policy,
    reservation::AdmissionResult,
    server::ProtocolServer,
    session::Session,
    ServerError,
};
use raep_core::OperationKey;
use raep_ports::{Authorizer, InvocationContext, OperationIntent, ScopeCheck};
use raep_types::{
    AttachMode, ContentPart, Idempotency, InvocationOutcome, Request, Response, Scope, SessionId,
    StandardErrorCode, StandardScope,
};
use std::sync::Arc;

impl ProtocolServer {
    pub(crate) async fn dispatch_bound(
        &self,
        connection: &ConnectionContext,
        session: Arc<Session>,
        generation: u64,
        request: Request,
        clock: &RequestClock,
        mut barrier: Option<AdmissionBarrier>,
    ) -> Result<Response, ServerError> {
        let descriptor = match &request {
            Request::Invoke(input) => self.runtime.operations().get(&input.contract),
            _ => None,
        };
        let requirement = request_policy::authority(&request, Some(session.id()), descriptor)
            .map_err(|_| ServerError::ResourceUnavailable)?;
        let attachment = requirement
            .attachment
            .ok_or(ServerError::NotAuthorizedAttachment)?
            .clone();
        let invocation = requirement
            .invocation
            .ok_or(ServerError::NotAuthorizedAttachment)?
            .clone();
        let controller_required = requirement.controller_required;
        let key = OperationKey::new(
            connection.principal().clone(),
            requirement.check.resource,
            invocation,
        );
        let receipt = OperationReceipt::new(&request, key)?;
        let context = InvocationContext::new(
            receipt.key.clone(),
            receipt.fingerprint.clone(),
            connection.capabilities().clone(),
        );
        let contract = descriptor.map(|operation| operation.id.clone());
        let retry = matches!(&request, Request::Submit(_))
            || descriptor.is_some_and(|d| {
                matches!(d.idempotency, Idempotency::RequestId | Idempotency::Natural)
            });
        let intent = match &request {
            Request::Submit(input) => OperationIntent::Submission {
                input: Box::new(input.message.clone()),
                negotiated: connection.capabilities().clone(),
            },
            Request::Invoke(input) => OperationIntent::Invocation {
                contract: input.contract.clone(),
            },
            _ => OperationIntent::Command,
        };
        let task_slot = self.tasks.reserve()?;
        let admitted = match self
            .reserve_effect(session.clone(), receipt, intent, clock.now()?, retry)
            .await?
        {
            AdmissionResult::Replay(response) => {
                release(&mut barrier);
                drop(task_slot);
                let _ = self.watch_pending(&session);
                return Ok(response);
            }
            AdmissionResult::Execute(admitted) => admitted,
        };
        let runtime = self.runtime.clone();
        let connection = connection.clone();
        let work_session = session.clone();
        let worker = self.tasks.spawn(task_slot, async move {
            let start = crate::control::wall_millis()?;
            let permitted = connection.check_live(start).is_ok() && {
                let state = work_session.state();
                state
                    .attachments
                    .mode_for_generation(&attachment, connection.principal(), generation)
                    .is_some_and(|mode| !controller_required || mode == AttachMode::Controller)
            };
            if !permitted {
                return admitted
                    .settle(
                        contract,
                        Err(EffectFailure::Rejected(protocol_error(
                            StandardErrorCode::Forbidden,
                            "attachment authority changed before execution",
                        ))),
                        start,
                    )
                    .await;
            }
            let close = matches!(&request, Request::Close(_));
            let mut claimed = None;
            let mut closed_for_request = false;
            let check = if close {
                closed_for_request = work_session.state().attachments.begin_close();
                if closed_for_request {
                    Ok(())
                } else {
                    Err(protocol_error(
                        StandardErrorCode::InvalidPrecondition,
                        "session is already closing",
                    ))
                }
            } else if let Request::RespondInteraction(answer) = &request {
                work_session.claim_interaction(answer, start).map(|()| {
                    claimed = Some(answer.interaction.clone());
                })
            } else {
                Ok(())
            };
            let result = match check {
                Ok(()) => {
                    effects::execute_admitted(&runtime, &context, work_session.id(), request).await
                }
                Err(error) => Err(EffectFailure::Rejected(error)),
            };
            if matches!(&result, Err(EffectFailure::Rejected(_))) {
                if let Some(id) = claimed {
                    work_session.release_interaction(&id);
                }
                if closed_for_request {
                    work_session.state().attachments.cancel_close();
                }
            }
            let response = admitted
                .settle(contract, result, crate::control::wall_millis()?)
                .await?;
            if matches!(response, Response::Closed(_)) {
                work_session.state().attachments.close();
                work_session.wake();
            }
            Ok::<Response, ServerError>(response)
        })?;
        release(&mut barrier);
        let response = worker.await.map_err(|_| ServerError::Indeterminate)??;
        if let Response::Accepted(_) | Response::Invoked(InvocationOutcome::Started(_)) = &response
        {
            let _ = self.watch_pending(&session);
        }
        Ok(response)
    }

    pub(crate) async fn require_content_binding<A: Authorizer + Sync>(
        &self,
        connection: &ConnectionContext,
        session: &SessionId,
        part: &ContentPart,
        authorizer: &A,
    ) -> Result<(), ServerError> {
        let resource = match part {
            ContentPart::File(resource) => resource,
            ContentPart::Image(media) | ContentPart::Audio(media) | ContentPart::Video(media) => {
                &media.resource
            }
            ContentPart::Text(_) | ContentPart::Structured(_) | ContentPart::Extension(_) => {
                return Ok(())
            }
        };
        self.require_bound_resource(connection, session, resource)
            .await?;
        self.authorize(
            authorizer,
            connection,
            &ScopeCheck {
                scope: Scope::Standard(StandardScope::Observe),
                resource: resource.clone(),
                operation: None,
            },
        )
        .await
    }
}
