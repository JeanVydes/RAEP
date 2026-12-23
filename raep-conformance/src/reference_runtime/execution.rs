//! Scripted observations and single-settlement host behavior.
use super::*;
fn phase(id: &ExecutionId, state: ExecutionLifecycle) -> Event {
    Event::Execution(ExecutionObservationPayload {
        execution_id: id.clone(),
        observation: ExecutionObservation::Lifecycle(state),
    })
}

pub(super) fn interaction(id: &ExecutionId, value: InteractionEvent) -> Event {
    Event::Interaction(Observed {
        execution: id.clone(),
        value,
    })
}

impl Run {
    pub(super) fn finish(&mut self, id: &ExecutionId, outcome: ExecutionOutcome) {
        if let (ExecutionOutcome::Completed { .. }, Some(value)) =
            (&outcome, self.operation_output.take())
        {
            self.events.push(Event::OperationResult(Observed {
                execution: id.clone(),
                value,
            }));
        }
        self.events
            .push(phase(id, ExecutionLifecycle::Settled { outcome }));
    }
    fn answer(&mut self, id: &ExecutionId, deltas: u16) {
        let message = MessageId::generate();
        for value in [
            MessageEvent::Opened(message.clone()),
            MessageEvent::PartAdded(PartAdded {
                message: message.clone(),
                index: 0,
                part: ContentPart::Text("café".into()),
            }),
        ] {
            self.output(id, value);
        }
        for i in 0..deltas {
            self.output(
                id,
                MessageEvent::PartDelta(PartDelta {
                    message: message.clone(),
                    index: 0,
                    offset: u64::from(i).saturating_add(5),
                    text: "!".into(),
                }),
            );
        }
        self.output(id, MessageEvent::Closed(message));
        self.finish(id, ExecutionOutcome::Completed { stop_reason: None });
    }

    fn output(&mut self, id: &ExecutionId, value: MessageEvent) {
        self.events.push(Event::Message(Observed {
            execution: id.clone(),
            value,
        }))
    }
    fn ask(&mut self, id: &ExecutionId, now_ms: i64) -> Result<(), RuntimeError> {
        let call = self.request_tool(id)?;
        let result = Content::new(vec![ContentPart::Text("found".into())])
            .map_err(|_| RuntimeError::InvalidIdentifier)?;
        for value in [
            ToolObservation::Started(call.id.clone()),
            ToolObservation::Settled {
                id: call.id,
                result: ToolResult::Success(result),
            },
        ] {
            self.events.push(Event::Tool(Observed {
                execution: id.clone(),
                value,
            }));
        }
        self.open(
            id,
            now_ms,
            InteractionRequest::Approval("Show result?".into()),
        )
    }

    fn request_tool(&mut self, id: &ExecutionId) -> Result<ToolCall, RuntimeError> {
        let call = ToolCall {
            id: ToolCallId::generate(),
            name: ToolName::new("lookup").map_err(|_| RuntimeError::InvalidIdentifier)?,
            arguments: serde_json::json!({"term":"café"}),
        };
        self.events.push(Event::Tool(Observed {
            execution: id.clone(),
            value: ToolObservation::Requested(call.clone()),
        }));
        Ok(call)
    }

    fn open(
        &mut self,
        id: &ExecutionId,
        now_ms: i64,
        request: InteractionRequest,
    ) -> Result<(), RuntimeError> {
        let expires_at_ms = now_ms
            .checked_add(60_000)
            .ok_or_else(|| conflict("clock exhausted"))?;
        let opened = InteractionOpened {
            id: InteractionId::generate(),
            expires_at_ms,
            request,
        };
        self.events
            .push(interaction(id, InteractionEvent::Opened(opened.clone())));
        self.interaction = Some(opened);
        Ok(())
    }
}

impl ReferenceRuntime {
    pub(super) fn begin(
        &self,
        ctx: &InvocationContext<ReferenceResource>,
        session: &SessionId,
        input: Message,
        operation_output: Option<OperationOutput>,
    ) -> Result<ExecutionId, RuntimeError> {
        let mut state = self.state();
        state
            .sessions
            .get(session)
            .filter(|s| s.create.owner == *ctx.principal() && s.closed.is_none())
            .ok_or(RuntimeError::NotFound)?;
        for (id, run) in &state.runs {
            if run.submit.matches(ctx)? {
                if run.session != *session || run.input != input {
                    return Err(conflict("different submission"));
                }
                return Ok(id.clone());
            }
        }
        if state.runs.len() >= CAPACITY {
            return Err(conflict("execution capacity"));
        }
        let id = ExecutionId::generate();
        let mut run = Run {
            submit: Receipt::new(ctx),
            session: session.clone(),
            input,
            operation_output,
            events: vec![
                phase(&id, ExecutionLifecycle::Admitted),
                phase(&id, ExecutionLifecycle::Active),
            ],
            interaction: None,
            settlement: None,
        };
        match self.profile {
            Profile::ClientTools => {
                if !ctx.negotiated().contains(StandardCapability::ClientTools) {
                    return Err(RuntimeError::Unsupported);
                }
                let call = run.request_tool(&id)?;
                run.open(&id, state.now_ms, InteractionRequest::ClientTool(call))?;
            }
            Profile::Conversation => run.answer(&id, 1),
            Profile::Streaming => run.answer(&id, 4_994),
            Profile::Interactive => run.ask(&id, state.now_ms)?,
        }
        state.runs.insert(id.clone(), run);
        Ok(id)
    }
}
impl ExecutionControl<ReferenceDomain> for ReferenceRuntime {
    fn submit<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        session: &'a SessionId,
        input: Message,
    ) -> RuntimeFuture<'a, ExecutionId> {
        Box::pin(async move { self.begin(ctx, session, input, None) })
    }
    fn reconcile_submission<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        session: &'a SessionId,
    ) -> RuntimeFuture<'a, ExecutionId> {
        Box::pin(async move {
            let state = self.state();
            for (id, run) in &state.runs {
                if run.session == *session && run.submit.matches(ctx)? {
                    return Ok(id.clone());
                }
            }
            Err(RuntimeError::NotFound)
        })
    }
    fn cancel<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        id: &'a ExecutionId,
    ) -> RuntimeFuture<'a, ()> {
        Box::pin(async move {
            let mut state = self.state();
            let run = state
                .runs
                .get_mut(id)
                .filter(|run| run.submit.owner == *ctx.principal())
                .ok_or(RuntimeError::NotFound)?;
            if let Some(receipt) = &run.settlement {
                if receipt.matches(ctx)? {
                    return Ok(());
                }
            }
            let opened = run
                .interaction
                .take()
                .ok_or_else(|| conflict("execution already settled"))?;
            run.events.push(phase(id, ExecutionLifecycle::Cancelling));
            run.events
                .push(interaction(id, InteractionEvent::Cancelled(opened.id)));
            run.finish(id, ExecutionOutcome::Cancelled);
            run.settlement = Some(Receipt::new(ctx));
            Ok(())
        })
    }
}

impl ExecutionObservationPort<ReferenceDomain> for ReferenceRuntime {
    fn next<'a>(
        &'a self,
        id: &'a ExecutionId,
        after: Option<&'a ObservationCursor>,
    ) -> RuntimeFuture<'a, Option<(ObservationCursor, Event)>> {
        Box::pin(async move {
            let state = self.state();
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

mod replies;
