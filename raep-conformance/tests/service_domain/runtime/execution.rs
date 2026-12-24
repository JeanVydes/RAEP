//! Execution admission and observation for the service-domain host.
use super::*;

impl ExecutionControl<ServiceDomain> for ServiceHost {
    fn submit<'a>(
        &'a self,
        ctx: &'a InvocationContext<ServiceResource>,
        session: &'a SessionId,
        message: ServiceMessage,
    ) -> RuntimeFuture<'a, ExecutionId> {
        Box::pin(async move {
            let mut state = self.lock();
            if state.closed || state.session.as_ref() != Some(session) {
                return Err(RuntimeError::NotFound);
            }
            if let Some(id) = state.submissions.get(ctx.key()) {
                return Ok(id.clone());
            }
            let execution = ExecutionId::generate();
            let challenge = InteractionId::generate();
            let request = ServiceChallenge {
                action: "confirm".into(),
                detail: message.id,
                client_tools: false,
            };
            let opened = InteractionOpened {
                id: challenge.clone(),
                expires_at_ms: now_millis().saturating_add(60_000),
                request: request.clone(),
            };
            let events = vec![
                phase(&execution, ExecutionLifecycle::Admitted),
                phase(&execution, ExecutionLifecycle::Active),
                Event::Execution(ExecutionObservationPayload {
                    execution_id: execution.clone(),
                    observation: ExecutionObservation::Activities(ActivitySet {
                        active: vec![ServiceActivity {
                            label: "awaiting-decision".into(),
                        }],
                    }),
                }),
                Event::Message(Observed {
                    execution: execution.clone(),
                    value: ServiceProgress {
                        label: "service-started".into(),
                        percent: 25,
                    },
                }),
                Event::Interaction(Observed {
                    execution: execution.clone(),
                    value: InteractionEvent::Opened(opened),
                }),
            ];
            state
                .submissions
                .insert(ctx.key().clone(), execution.clone());
            state.runs.insert(
                execution.clone(),
                Run {
                    session: session.clone(),
                    challenge,
                    request,
                    events,
                },
            );
            Ok(execution)
        })
    }

    fn cancel<'a>(
        &'a self,
        _ctx: &'a InvocationContext<ServiceResource>,
        execution: &'a ExecutionId,
    ) -> RuntimeFuture<'a, ()> {
        Box::pin(async move {
            let mut state = self.lock();
            let run = state
                .runs
                .get_mut(execution)
                .ok_or(RuntimeError::NotFound)?;
            run.events
                .push(phase(execution, ExecutionLifecycle::Cancelling));
            run.events.push(phase(
                execution,
                ExecutionLifecycle::Settled {
                    outcome: ExecutionOutcome::Cancelled,
                },
            ));
            Ok(())
        })
    }
}

impl ExecutionObservationPort<ServiceDomain> for ServiceHost {
    fn next<'a>(
        &'a self,
        id: &'a ExecutionId,
        after: Option<&'a ObservationCursor>,
    ) -> RuntimeFuture<'a, Option<(ObservationCursor, Event<ServiceDomain>)>> {
        Box::pin(async move {
            let state = self.lock();
            let run = state.runs.get(id).ok_or(RuntimeError::NotFound)?;
            let index = match after {
                None => 0,
                Some(cursor) => cursor
                    .as_str()
                    .parse::<usize>()
                    .ok()
                    .filter(|i| *i > 0 && *i <= run.events.len())
                    .ok_or(RuntimeError::InvalidIdentifier)?,
            };
            let Some(event) = run.events.get(index) else {
                return Ok(None);
            };
            let next = index
                .checked_add(1)
                .ok_or(RuntimeError::InvalidIdentifier)?;
            Ok(Some((
                ObservationCursor::new(next.to_string())?,
                event.clone(),
            )))
        })
    }
}
