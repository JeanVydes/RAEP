//! Bounded protocol IO tasks. This owns only reply delivery and observation,
//! never the host's agent executions.

use std::{
    future::Future,
    num::NonZeroUsize,
    sync::{Arc, Mutex, PoisonError},
};

use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    task::{AbortHandle, JoinHandle},
};

use crate::ServerError;

pub(crate) struct ProtocolTasks {
    slots: Arc<Semaphore>,
    active: Mutex<Vec<AbortHandle>>,
}

impl ProtocolTasks {
    pub(crate) fn new(limit: NonZeroUsize) -> Self {
        Self {
            slots: Arc::new(Semaphore::new(limit.get())),
            active: Mutex::new(Vec::new()),
        }
    }

    pub(crate) fn reserve(&self) -> Result<OwnedSemaphorePermit, ServerError> {
        self.slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| ServerError::TaskLimit)
    }

    pub(crate) fn spawn<F>(
        &self,
        permit: OwnedSemaphorePermit,
        future: F,
    ) -> Result<JoinHandle<F::Output>, ServerError>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let runtime =
            tokio::runtime::Handle::try_current().map_err(|_| ServerError::ExecutionUnavailable)?;
        let task = runtime.spawn(async move {
            let _permit = permit;
            future.await
        });
        let mut active = self.active.lock().unwrap_or_else(PoisonError::into_inner);
        active.retain(|task| !task.is_finished());
        active.push(task.abort_handle());
        Ok(task)
    }
}

impl Drop for ProtocolTasks {
    fn drop(&mut self) {
        let active = self
            .active
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        for task in active {
            task.abort();
        }
    }
}
