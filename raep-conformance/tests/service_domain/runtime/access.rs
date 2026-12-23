//! Interaction and resource access for the service-domain host.
use super::*;

impl InteractionAccess<ServiceDomain> for ServiceHost {
    fn respond<'a>(
        &'a self,
        _ctx: &'a InvocationContext<ServiceResource>,
        session: &'a SessionId,
        interaction: &'a InteractionId,
        answer: ServiceDecision,
    ) -> RuntimeFuture<'a, ()> {
        Box::pin(async move {
            if self.fail_requested() {
                return Err(RuntimeError::Failed {
                    message: "injected definitive failure".into(),
                    retryable: false,
                });
            }
            if self.uncertainty_requested() {
                return Err(RuntimeError::OutcomeUnknown {
                    message: "injected uncertain outcome".into(),
                });
            }
            let mut state = self.lock();
            let (execution, run) = state
                .runs
                .iter_mut()
                .find(|(_, run)| &run.session == session && &run.challenge == interaction)
                .ok_or(RuntimeError::NotFound)?;
            if !run.request.accepts(&answer) {
                return Err(RuntimeError::Denied {
                    reason: "decision addresses another action".into(),
                });
            }
            let execution = execution.clone();
            run.events.push(Event::Interaction(Observed {
                execution: execution.clone(),
                value: InteractionEvent::Resolved(interaction.clone()),
            }));
            run.events.push(phase(
                &execution,
                ExecutionLifecycle::Settled {
                    outcome: if answer.accept {
                        ExecutionOutcome::Completed { stop_reason: None }
                    } else {
                        ExecutionOutcome::Cancelled
                    },
                },
            ));
            state.answers = state.answers.saturating_add(1);
            Ok(())
        })
    }
}

impl ResourceAccess<ServiceDomain> for ServiceHost {
    fn belongs_to<'a>(
        &'a self,
        _principal: &'a Principal,
        session: &'a SessionId,
        resource: &'a ResourceRef<ServiceResource>,
    ) -> RuntimeFuture<'a, bool> {
        Box::pin(async move {
            let state = self.lock();
            if state.closed || state.session.as_ref() != Some(session) {
                return Ok(false);
            }
            Ok(match resource {
                ResourceRef::Session(id) => id == session,
                ResourceRef::Domain(ServiceResource::Service(name)) => name == "diagnostics",
                ResourceRef::Domain(ServiceResource::Ticket(_)) => false,
                ResourceRef::Execution(id) => state
                    .runs
                    .get(id)
                    .is_some_and(|run| &run.session == session),
                ResourceRef::Server | ResourceRef::Extension(_) => false,
            })
        })
    }

    fn resolve<'a>(
        &'a self,
        _principal: &'a Principal,
        resource: &'a ResourceRef<ServiceResource>,
    ) -> RuntimeFuture<'a, ResourceResult<ServiceDomain>> {
        Box::pin(async move {
            let ResourceRef::Session(session) = resource else {
                return Err(RuntimeError::NotFound);
            };
            let state = self.lock();
            if state.closed || state.session.as_ref() != Some(session) {
                return Err(RuntimeError::NotFound);
            }
            Ok(ResourceResult {
                resource: resource.clone(),
                content: ServiceDocument {
                    fragments: vec![ServiceFragment {
                        text: "diagnostics online".into(),
                        reference: None,
                    }],
                },
            })
        })
    }
}
