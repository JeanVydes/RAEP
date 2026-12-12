#![warn(missing_docs)]

//! Bounded ownership for runtime observation tasks.
//!
//! Each accepted execution gets at most one task. The server owns every task,
//! limits concurrency, aborts tasks when it drops, and retains a bounded report
//! of each task's terminal result for deployment monitoring.

use futures_util::FutureExt;
use std::collections::{BTreeMap, VecDeque};
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, PoisonError};
use tokio::task::JoinHandle;

/// Final result of following one runtime execution stream.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ObservationTaskOutcome {
    /// The runtime supplied a terminal lifecycle or settlement.
    Settled,
    /// The stream ended or failed without a terminal observation.
    Indeterminate,
    /// A protocol delivery invariant prevented publication.
    DeliveryFailed,
}

/// A bounded completion record for an observation task.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ObservationTaskReport {
    /// Session whose event stream was followed.
    pub session_id: String,
    /// Runtime execution identity.
    pub execution_id: String,
    /// Client turn identity associated with this execution.
    pub turn_id: String,
    /// Resource generation this task belongs to.
    pub resource_generation: u64,
    /// Final task result.
    pub outcome: ObservationTaskOutcome,
}

/// Rejection when the server cannot start another observation task.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ObservationTaskStartError {
    /// No async runtime is currently active.
    RuntimeUnavailable,
    /// The configured task limit is reached.
    Capacity,
    /// Another task already follows this execution.
    AlreadyRunning,
}

type TaskKey = (String, u64, String, String);

/// Owns active observation tasks and a bounded window of their outcomes.
pub struct ExecutionObservationTasks {
    max_active: usize,
    active: Mutex<BTreeMap<TaskKey, JoinHandle<()>>>,
    completed: Mutex<VecDeque<ObservationTaskReport>>,
}

impl std::fmt::Debug for ExecutionObservationTasks {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ExecutionObservationTasks")
            .field("max_active", &self.max_active)
            .field("active", &self.active_count())
            .finish_non_exhaustive()
    }
}

impl ExecutionObservationTasks {
    /// Creates a task owner with a fixed concurrency and report bound.
    pub fn new(max_active: usize) -> Self {
        Self {
            max_active,
            active: Mutex::new(BTreeMap::new()),
            completed: Mutex::new(VecDeque::new()),
        }
    }

    /// Starts following one execution and records its terminal task outcome.
    pub fn start(
        owner: &Arc<Self>,
        session_id: String,
        resource_generation: u64,
        execution_id: String,
        turn_id: String,
        future: impl std::future::Future<Output = ObservationTaskOutcome> + Send + 'static,
    ) -> Result<(), ObservationTaskStartError> {
        let runtime = tokio::runtime::Handle::try_current()
            .map_err(|_| ObservationTaskStartError::RuntimeUnavailable)?;
        let key = (
            session_id.clone(),
            resource_generation,
            execution_id.clone(),
            turn_id.clone(),
        );
        let mut active = owner.active.lock().unwrap_or_else(PoisonError::into_inner);
        active.retain(|_, task| !task.is_finished());
        if active.contains_key(&key) {
            return Err(ObservationTaskStartError::AlreadyRunning);
        }
        if active.len() >= owner.max_active {
            return Err(ObservationTaskStartError::Capacity);
        }
        let weak_owner = Arc::downgrade(owner);
        let handle = runtime.spawn(async move {
            let outcome = AssertUnwindSafe(future)
                .catch_unwind()
                .await
                .unwrap_or(ObservationTaskOutcome::Indeterminate);
            if let Some(owner) = weak_owner.upgrade() {
                owner.finish(ObservationTaskReport {
                    session_id,
                    execution_id,
                    turn_id,
                    resource_generation,
                    outcome,
                });
            }
        });
        active.insert(key, handle);
        Ok(())
    }

    /// Returns the number of active tasks.
    pub fn active_count(&self) -> usize {
        self.active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    /// Drains completion reports retained since the previous call.
    pub fn take_reports(&self) -> Vec<ObservationTaskReport> {
        self.completed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .drain(..)
            .collect()
    }

    fn finish(&self, report: ObservationTaskReport) {
        self.active
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&(
                report.session_id.clone(),
                report.resource_generation,
                report.execution_id.clone(),
                report.turn_id.clone(),
            ));
        let mut completed = self
            .completed
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        while completed.len() >= self.max_active.max(1) {
            completed.pop_front();
        }
        completed.push_back(report);
    }
}

impl Drop for ExecutionObservationTasks {
    fn drop(&mut self) {
        let active = self
            .active
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        for task in active.values() {
            task.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_panicked_observation_task_is_reported_and_releases_capacity() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime builds");
        runtime.block_on(async {
            let owner = Arc::new(ExecutionObservationTasks::new(1));
            ExecutionObservationTasks::start(
                &owner,
                "session-1".to_owned(),
                1,
                "execution-1".to_owned(),
                "turn-1".to_owned(),
                async { panic!("scripted observer panic") },
            )
            .expect("task is admitted");
            for _ in 0..100 {
                if owner.active_count() == 0 {
                    break;
                }
                tokio::task::yield_now().await;
            }
            assert_eq!(owner.active_count(), 0);
            assert_eq!(
                owner.take_reports(),
                vec![ObservationTaskReport {
                    session_id: "session-1".to_owned(),
                    execution_id: "execution-1".to_owned(),
                    turn_id: "turn-1".to_owned(),
                    resource_generation: 1,
                    outcome: ObservationTaskOutcome::Indeterminate,
                }]
            );
            assert!(ExecutionObservationTasks::start(
                &owner,
                "session-1".to_owned(),
                1,
                "execution-1".to_owned(),
                "turn-1".to_owned(),
                async { ObservationTaskOutcome::Settled },
            )
            .is_ok());
        });
    }
}
