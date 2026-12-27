//! Dedicated OS worker thread isolating blocking journal I/O from async executors.

use std::{
    future::Future,
    pin::Pin,
    sync::{
        mpsc::{self, SyncSender, TrySendError},
        Arc, Mutex,
    },
    task::{Context, Poll, Waker},
    thread::{self, JoinHandle},
};

use raep_ports::DurableStorageError;
use raep_types::Domain;

use super::Inner;

const QUEUE_CAPACITY: usize = 64;

type Job<D> = Box<dyn FnOnce(&mut Inner<D>) + Send + 'static>;
type Task<D, T> = Box<dyn FnOnce(&mut Inner<D>) -> Result<T, DurableStorageError> + Send + 'static>;

pub(super) struct Worker<D: Domain> {
    tx: Mutex<Option<SyncSender<Job<D>>>>,
    thread: Mutex<Option<JoinHandle<()>>>,
}

impl<D: Domain> Worker<D> {
    pub(super) fn spawn(mut inner: Inner<D>) -> Result<Arc<Self>, DurableStorageError> {
        let (tx, rx) = mpsc::sync_channel::<Job<D>>(QUEUE_CAPACITY);
        let handle = thread::Builder::new()
            .name("raep-journal-io".to_owned())
            .spawn(move || {
                while let Ok(job) = rx.recv() {
                    job(&mut inner);
                }
            })
            .map_err(|error| DurableStorageError::Backend(error.to_string()))?;
        Ok(Arc::new(Self {
            tx: Mutex::new(Some(tx)),
            thread: Mutex::new(Some(handle)),
        }))
    }

    pub(super) fn shutdown(&self) {
        if let Ok(mut tx) = self.tx.lock() {
            tx.take();
        }
        if let Ok(mut handle) = self.thread.lock() {
            if let Some(join) = handle.take() {
                let _ = join.join();
            }
        }
    }

    fn send(&self, job: Job<D>) -> Result<(), DurableStorageError> {
        let guard = self
            .tx
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(sender) = guard.as_ref() else {
            return Err(DurableStorageError::Backend(
                "persistent journal worker stopped".to_owned(),
            ));
        };
        match sender.try_send(job) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => Err(DurableStorageError::Capacity {
                max: QUEUE_CAPACITY,
            }),
            Err(TrySendError::Disconnected(_)) => Err(DurableStorageError::Backend(
                "persistent journal worker disconnected".to_owned(),
            )),
        }
    }
}

struct Slot<T> {
    value: Option<Result<T, DurableStorageError>>,
    waker: Option<Waker>,
}

pub(super) struct DispatchFuture<D: Domain, T> {
    worker: Arc<Worker<D>>,
    task: Option<Task<D, T>>,
    slot: Arc<Mutex<Slot<T>>>,
}

impl<D: Domain, T: Send + 'static> DispatchFuture<D, T> {
    pub(super) fn new(
        worker: Arc<Worker<D>>,
        task: impl FnOnce(&mut Inner<D>) -> Result<T, DurableStorageError> + Send + 'static,
    ) -> Self {
        Self {
            worker,
            task: Some(Box::new(task)),
            slot: Arc::new(Mutex::new(Slot {
                value: None,
                waker: None,
            })),
        }
    }
}

impl<D: Domain, T: Send + 'static> Unpin for DispatchFuture<D, T> {}

impl<D: Domain, T: Send + 'static> Future for DispatchFuture<D, T> {
    type Output = Result<T, DurableStorageError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if let Some(task) = this.task.take() {
            let slot = Arc::clone(&this.slot);
            {
                let mut guard = slot
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                guard.waker = Some(cx.waker().clone());
            }
            let job: Job<D> = Box::new(move |inner| {
                let result = task(inner);
                let mut guard = slot
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                guard.value = Some(result);
                if let Some(waker) = guard.waker.take() {
                    waker.wake();
                }
            });
            if let Err(error) = this.worker.send(job) {
                return Poll::Ready(Err(error));
            }
        }
        let mut guard = this
            .slot
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(value) = guard.value.take() {
            Poll::Ready(value)
        } else {
            guard.waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}
