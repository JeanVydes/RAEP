//! Both authority paths commit at most one matching answer.
use super::*;
impl InteractionAccess<ReferenceDomain> for ReferenceRuntime {
    fn respond<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        session: &'a SessionId,
        requested: &'a InteractionId,
        answer: InteractionAnswer,
    ) -> RuntimeFuture<'a, ()> {
        Box::pin(async move {
            if matches!(answer, InteractionAnswer::ClientTool(_)) {
                return Err(RuntimeError::Unsupported);
            }
            self.resolve_interaction(ctx, session, requested, answer)
        })
    }
}
impl raep_ports::ClientTools<ReferenceDomain> for ReferenceRuntime {
    fn settle<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        session: &'a SessionId,
        requested: &'a InteractionId,
        result: InteractionAnswer,
    ) -> RuntimeFuture<'a, ()> {
        Box::pin(async move {
            if !matches!(self.profile, Profile::ClientTools)
                || !ctx.negotiated().contains(StandardCapability::ClientTools)
            {
                return Err(RuntimeError::Unsupported);
            }
            self.resolve_interaction(ctx, session, requested, result)
        })
    }
}
impl ReferenceRuntime {
    fn resolve_interaction(
        &self,
        ctx: &InvocationContext<ReferenceResource>,
        session: &SessionId,
        requested: &InteractionId,
        answer: InteractionAnswer,
    ) -> Result<(), RuntimeError> {
        let mut state = self.state();
        for (id, run) in &mut state.runs {
            if run.submit.owner != *ctx.principal() || &run.session != session {
                continue;
            }
            if let Some(receipt) = &run.settlement {
                if receipt.matches(ctx)? {
                    return Ok(());
                }
            }
            let Some(opened) = run
                .interaction
                .as_ref()
                .filter(|opened| opened.id == *requested)
            else {
                continue;
            };
            if !opened.request.accepts(&answer) {
                return Err(conflict("incompatible answer"));
            }
            run.interaction = None;
            run.events.push(interaction(
                id,
                InteractionEvent::Resolved(requested.clone()),
            ));
            match answer {
                InteractionAnswer::Approval(ApprovalDecision::Approve) => run.answer(id, 1),
                InteractionAnswer::ClientTool(result) => {
                    run.events.push(Event::Tool(Observed {
                        execution: id.clone(),
                        value: ToolObservation::Settled {
                            id: result.id,
                            result: result.result,
                        },
                    }));
                    run.answer(id, 1);
                }
                _ => run.finish(id, ExecutionOutcome::Cancelled),
            }
            run.settlement = Some(Receipt::new(ctx));
            return Ok(());
        }
        Err(RuntimeError::NotFound)
    }
}
