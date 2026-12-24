//! A line of text, one question and its resulting public observations.
use super::editor::{conflict, retry};
use raep_ports::{InvocationContext, RuntimeError};
use raep_reference::*;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn now() -> Result<i64, RuntimeError> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_millis()).ok())
        .ok_or_else(conflict)
}

pub(super) struct Draft {
    pub submit: InvocationContext<ReferenceResource>,
    pub question: InteractionId,
    pub events: Vec<Event>,
    line: String,
    deadline: i64,
    receipt: Option<InvocationContext<ReferenceResource>>,
}

fn phase(id: &ExecutionId, phase: ExecutionLifecycle) -> Event {
    Event::Execution(ExecutionObservationPayload {
        execution_id: id.clone(),
        observation: ExecutionObservation::Lifecycle(phase),
    })
}
fn interaction(id: &ExecutionId, value: InteractionEvent) -> Event {
    Event::Interaction(Observed {
        execution: id.clone(),
        value,
    })
}
impl Draft {
    pub fn open(
        id: &ExecutionId,
        ctx: &InvocationContext<ReferenceResource>,
        message: Message,
    ) -> Result<Self, RuntimeError> {
        let [ContentPart::Text(line)] = message.content.as_slice() else {
            return Err(RuntimeError::Unsupported);
        };
        if line.is_empty() || line.len() > 1024 {
            return Err(RuntimeError::Unsupported);
        }
        let question = InteractionId::generate();
        let deadline = now()?.checked_add(60_000).ok_or_else(conflict)?;
        let opened = InteractionOpened {
            id: question.clone(),
            expires_at_ms: deadline,
            request: InteractionRequest::Approval("Convert this line to uppercase?".into()),
        };
        Ok(Self {
            submit: ctx.clone(),
            question,
            deadline,
            line: line.clone(),
            receipt: None,
            events: vec![
                phase(id, ExecutionLifecycle::Admitted),
                phase(id, ExecutionLifecycle::Active),
                interaction(id, InteractionEvent::Opened(opened)),
            ],
        })
    }
    pub fn pending(&self) -> bool {
        !self.events.last().is_some_and(Event::is_terminal)
    }
    pub fn remaining(&mut self, id: &ExecutionId) -> Result<Option<Duration>, RuntimeError> {
        let ms = self.deadline.checked_sub(now()?).ok_or_else(conflict)?;
        if ms > 0 {
            return Ok(Some(Duration::from_millis(
                u64::try_from(ms).map_err(|_| conflict())?,
            )));
        }
        self.events.push(interaction(
            id,
            InteractionEvent::Expired(self.question.clone()),
        ));
        self.events.push(phase(
            id,
            ExecutionLifecycle::Settled {
                outcome: ExecutionOutcome::Cancelled,
            },
        ));
        Ok(None)
    }
    pub fn finish(
        &mut self,
        id: &ExecutionId,
        ctx: &InvocationContext<ReferenceResource>,
        decision: Option<ApprovalDecision>,
    ) -> Result<(), RuntimeError> {
        if let Some(previous) = &self.receipt {
            return retry(previous, ctx)?.then_some(()).ok_or_else(conflict);
        }
        if !self.pending() || self.deadline <= now()? {
            return Err(conflict());
        }
        let resolution = if decision.is_some() {
            InteractionEvent::Resolved(self.question.clone())
        } else {
            InteractionEvent::Cancelled(self.question.clone())
        };
        self.events.push(interaction(id, resolution));
        let outcome = if decision == Some(ApprovalDecision::Approve) {
            self.write(id);
            ExecutionOutcome::Completed { stop_reason: None }
        } else {
            ExecutionOutcome::Cancelled
        };
        self.events
            .push(phase(id, ExecutionLifecycle::Settled { outcome }));
        self.receipt = Some(ctx.clone());
        Ok(())
    }
    fn write(&mut self, id: &ExecutionId) {
        let message = MessageId::generate();
        for value in [
            MessageEvent::Opened(message.clone()),
            MessageEvent::PartAdded(PartAdded {
                message: message.clone(),
                index: 0,
                part: ContentPart::Text("→ ".into()),
            }),
            MessageEvent::PartDelta(PartDelta {
                message: message.clone(),
                index: 0,
                offset: 4,
                text: self.line.to_uppercase(),
            }),
            MessageEvent::Closed(message),
        ] {
            self.events.push(Event::Message(Observed {
                execution: id.clone(),
                value,
            }));
        }
    }
}
