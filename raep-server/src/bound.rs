//! Admission and runtime execution for an authorized session binding.
use crate::{
    admission::OperationReceipt,
    bounds::ReplyLimit,
    connection::ConnectionContext,
    dispatch::{release, AdmissionBarrier, DispatchTiming},
    effects, request_policy,
    reservation::{AdmissionAuthority, AdmissionPlan, AdmissionResult, SubmissionPath},
    server::ProtocolServer,
    session::Session,
    ServerError,
};
use raep_core::OperationKey;
use raep_ports::{Authorizer, OperationIntent, ScopeCheck};
use raep_types::{
    ContentPart, Idempotency, InvocationMode, InvocationOutcome, Request, Response, Scope,
    SessionId, StandardScope,
};
use std::sync::Arc;

impl ProtocolServer {
    pub(crate) async fn dispatch_bound(
        &self,
        connection: &ConnectionContext,
        session: Arc<Session>,
        generation: u64,
        request: Request,
        timing: DispatchTiming<'_>,
        mut barrier: Option<AdmissionBarrier>,
    ) -> Result<Response, ServerError> {
        let DispatchTiming { clock, reply } = timing;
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
        let contract = descriptor.map(|operation| operation.id.clone());
        let reconcile = contract
            .as_ref()
            .is_some_and(|id| self.runtime.operations().reconciles(id));
        if reconcile && self.journal.is_some() {
            return Err(ServerError::Runtime(raep_ports::RuntimeError::Unsupported));
        }
        let retry = matches!(&request, Request::Submit(_))
            || descriptor.is_some_and(|d| {
                matches!(d.idempotency, Idempotency::RequestId | Idempotency::Natural)
            });
        let starts_execution = matches!(&request, Request::Submit(_))
            || descriptor.is_some_and(|d| d.mode == InvocationMode::Asynchronous);
        let close = matches!(&request, Request::Close(_));
        let intent = match &request {
            Request::Submit(input) => OperationIntent::Submission {
                input: Box::new(input.message.clone()),
                negotiated: connection.capabilities().clone(),
            },
            Request::RespondInteraction(input) => OperationIntent::RespondInteraction {
                interaction: input.interaction.clone(),
                answer: Box::new(input.answer.clone()),
            },
            Request::Invoke(input) => OperationIntent::Invocation {
                contract: input.contract.clone(),
            },
            Request::Close(_) => OperationIntent::Close,
            _ => OperationIntent::Command,
        };
        let task_slot = self.tasks.reserve()?;
        let runtime = self.runtime.clone();
        let watch = session.clone();
        let server = self.shared_for_task();
        let clock = *clock;
        let connection = connection.clone();
        let reply = ReplyLimit {
            request: reply.request.clone(),
            bytes: reply.bytes,
        };
        let worker = self.tasks.spawn(task_slot, async move {
            let admitted = match server
                .reserve_effect(
                    session.clone(),
                    AdmissionPlan {
                        receipt,
                        intent,
                        now_millis: clock.now()?,
                        retry,
                        starts_execution,
                        close,
                        authority: AdmissionAuthority::Current {
                            connection: &connection,
                            attachment: &attachment,
                            generation,
                            controller_required,
                        },
                    },
                )
                .await?
            {
                AdmissionResult::Replay(response) => {
                    release(&mut barrier);
                    return Ok(response);
                }
                AdmissionResult::Reconcile(receipt) => {
                    release(&mut barrier);
                    let Request::Invoke(input) = request else {
                        return Err(ServerError::Indeterminate);
                    };
                    let context = raep_ports::InvocationContext::new(
                        receipt.key,
                        receipt.fingerprint,
                        connection.capabilities().clone(),
                    );
                    return Ok(effects::reconcile_invocation(&runtime, &context, &input).await);
                }
                AdmissionResult::Execute(admitted) => admitted,
            };
            release(&mut barrier);
            let context = admitted.context(connection.capabilities());
            drop(server);
            let result = match admitted.submission_path {
                SubmissionPath::Reconcile => {
                    effects::reconcile_submission(&runtime, &context, session.id()).await
                }
                SubmissionPath::Dispatch => {
                    effects::execute_admitted(&runtime, &context, session.id(), request, || {
                        admitted.controller(connection, attachment, generation, clock)
                    })
                    .await
                }
            };
            let response = admitted
                .settle(
                    contract,
                    reconcile,
                    result,
                    crate::control::wall_millis()?,
                    &reply,
                )
                .await?;
            Ok::<Response, ServerError>(response)
        })?;
        let response = worker.await.map_err(|_| ServerError::Indeterminate)??;
        if let Response::Accepted(_) | Response::Invoked(InvocationOutcome::Started(_)) = &response
        {
            let _ = self.watch_pending(&watch);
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
