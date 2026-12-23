//! Assertions over observations captured from real peers. No simulated dispatcher,
//! synthetic controller, or alternative runtime belongs in this suite.
use raep_reference::{
    Envelope, Event, ExecutionId, ExecutionLifecycle, ExecutionObservation,
    ExecutionObservationPayload, ExecutionOutcome, InteractionEvent, InteractionId,
    InteractionRequest, Observed, ToolObservation, ToolSettlement,
};

/// Contract obligation violated by a recorded, already deduplicated peer trace.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum TraceError {
    /// The interaction was missing or did not reference the client tool call.
    #[error("wrong or missing client-tool challenge")]
    Challenge,
    /// Exactly one matching resolution was required.
    #[error("missing or repeated interaction resolution")]
    Resolution,
    /// A tool result did not match the value returned by the consumer.
    #[error("missing, repeated or inconsistent client-tool result")]
    Result,
    /// A terminal observation was missing, repeated, or preceded required evidence.
    #[error("incorrect execution completion")]
    Completion,
    /// A replay omitted, replaced, reordered or added a public event.
    #[error("replay differs from the requested suffix")]
    Replay,
}

fn once(seen: &mut Option<usize>, index: usize, duplicate: TraceError) -> Result<(), TraceError> {
    if seen.replace(index).is_some() {
        Err(duplicate)
    } else {
        Ok(())
    }
}

/// Verify a successful client-tool exchange on a single execution. Supply the
/// actual captured execution observations in order, after suppressing replay
/// duplicates. Unrelated executions and tools can interleave.
///
/// # Errors
/// Fails when the host only reports a tool observation, when the actual
/// challenge is not resolved once or when a different result is published.
pub fn check_client_tool<'a>(
    events: impl IntoIterator<Item = &'a Event>,
    execution: &ExecutionId,
    interaction: &InteractionId,
    reply: &ToolSettlement,
) -> Result<(), TraceError> {
    let (mut opened, mut resolved, mut result, mut finished) = (None, None, None, None);
    for (i, event) in events
        .into_iter()
        .filter(|event| event.execution() == Some(execution))
        .enumerate()
    {
        match event {
            Event::Interaction(Observed {
                value: InteractionEvent::Opened(open),
                ..
            }) if &open.id == interaction => match &open.request {
                InteractionRequest::ClientTool(call) if call.id == reply.id => {
                    once(&mut opened, i, TraceError::Challenge)?
                }
                _ => return Err(TraceError::Challenge),
            },
            Event::Interaction(Observed {
                value: InteractionEvent::Resolved(id),
                ..
            }) if id == interaction => once(&mut resolved, i, TraceError::Resolution)?,
            Event::Interaction(Observed {
                value: InteractionEvent::Expired(id) | InteractionEvent::Cancelled(id),
                ..
            }) if id == interaction => return Err(TraceError::Resolution),
            Event::Tool(Observed {
                value: ToolObservation::Settled { id, result: value },
                ..
            }) if id == &reply.id && value == &reply.result => {
                once(&mut result, i, TraceError::Result)?
            }
            Event::Tool(Observed {
                value: ToolObservation::Settled { id, .. },
                ..
            }) if id == &reply.id => return Err(TraceError::Result),
            Event::Execution(ExecutionObservationPayload {
                observation:
                    ExecutionObservation::Lifecycle(ExecutionLifecycle::Settled {
                        outcome: ExecutionOutcome::Completed { .. },
                    }),
                ..
            }) => once(&mut finished, i, TraceError::Completion)?,
            _ if event.is_terminal() => return Err(TraceError::Completion),
            _ => {}
        }
    }
    let start = opened.ok_or(TraceError::Challenge)?;
    let end = finished.ok_or(TraceError::Completion)?;
    for (position, err) in [
        (resolved, TraceError::Resolution),
        (result, TraceError::Result),
    ] {
        if !position.is_some_and(|i| start < i && i < end) {
            return Err(err);
        }
    }
    Ok(())
}

/// Compare a captured suffix with a fresh consumer's replay. Frame identity
/// and send time are transport details; the ordered public facts, session
/// positions and originating request identities must agree.
///
/// # Errors
/// Returns [TraceError::Replay] on the first divergence or length mismatch.
pub fn check_replay<'a>(
    expected: impl IntoIterator<Item = &'a Envelope<Event>>,
    observed: impl IntoIterator<Item = &'a Envelope<Event>>,
) -> Result<(), TraceError> {
    let project = |frame: &'a Envelope<Event>| (&frame.header.metadata, &frame.message);
    if expected
        .into_iter()
        .map(project)
        .eq(observed.into_iter().map(project))
    {
        Ok(())
    } else {
        Err(TraceError::Replay)
    }
}
