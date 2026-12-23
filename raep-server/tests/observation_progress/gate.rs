//! Blocking observation fixture for capacity tests.
use raep_ports::*;
use raep_reference::*;
use tokio::sync::Notify;

#[derive(Default)]
pub(super) struct Gate(pub(super) Notify);

impl ExecutionObservationPort<ReferenceDomain> for Gate {
    fn next<'a>(
        &'a self,
        id: &'a ExecutionId,
        after: Option<&'a ObservationCursor>,
    ) -> RuntimeFuture<'a, Option<(ObservationCursor, Event)>> {
        Box::pin(async move {
            assert!(after.is_none());
            self.0.notified().await;
            Ok(Some((
                ObservationCursor::new("done".into())?,
                Event::Execution(ExecutionObservationPayload {
                    execution_id: id.clone(),
                    observation: ExecutionObservation::Lifecycle(ExecutionLifecycle::Settled {
                        outcome: ExecutionOutcome::Completed { stop_reason: None },
                    }),
                }),
            )))
        })
    }
}
