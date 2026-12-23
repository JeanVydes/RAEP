//! A replayable local log: a host checkpoint is not a transport sequence.
use super::Editor;
use raep_ports::{ExecutionObservationPort, ObservationCursor, RuntimeError, RuntimeFuture};
use raep_reference::{Event, ExecutionId, ReferenceDomain};

impl ExecutionObservationPort<ReferenceDomain> for Editor {
    fn next<'a>(
        &'a self,
        id: &'a ExecutionId,
        after: Option<&'a ObservationCursor>,
    ) -> RuntimeFuture<'a, Option<(ObservationCursor, Event)>> {
        Box::pin(async move {
            let index = after.map_or(Ok(0), |c| {
                c.as_str()
                    .parse::<usize>()
                    .map_err(|_| RuntimeError::InvalidIdentifier)
            })?;
            loop {
                // Register before reading. A concurrent answer cannot be lost
                // between checking the log and sleeping. No lock crosses a wait.
                let changed = self.changed.notified();
                tokio::pin!(changed);
                changed.as_mut().enable();
                let remaining = {
                    let mut state = self.book.lock().await;
                    let draft = state
                        .as_mut()
                        .and_then(|b| b.drafts.get_mut(id))
                        .ok_or(RuntimeError::NotFound)?;
                    if let Some(event) = draft.events.get(index) {
                        let next = index
                            .checked_add(1)
                            .ok_or(RuntimeError::InvalidIdentifier)?;
                        return Ok(Some((
                            ObservationCursor::new(next.to_string())?,
                            event.clone(),
                        )));
                    }
                    if index != draft.events.len() {
                        return Err(RuntimeError::InvalidIdentifier);
                    }
                    if !draft.pending() {
                        return Ok(None);
                    }
                    draft.remaining(id)?
                };
                if let Some(duration) = remaining {
                    let _ = tokio::time::timeout(duration, changed).await;
                }
            }
        })
    }
}
