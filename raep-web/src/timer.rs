//! Cancellable browser `setTimeout` handle supporting both pages and workers.
use futures_channel::oneshot;
use std::time::Duration;
use wasm_bindgen::{closure::Closure, JsCast};

/// Resolves once after `duration`, clearing the underlying timer on drop.
pub(crate) struct BrowserTimer {
    id: i32,
    rx: oneshot::Receiver<()>,
    _callback: Closure<dyn FnMut()>,
}

impl BrowserTimer {
    pub(crate) fn start(duration: Duration) -> Option<Self> {
        let millis = i32::try_from(duration.as_millis()).ok()?;
        let (tx, rx) = oneshot::channel();
        let mut sender = Some(tx);
        let callback = Closure::<dyn FnMut()>::new(move || {
            if let Some(tx) = sender.take() {
                let _ = tx.send(());
            }
        });
        let func = callback.as_ref().unchecked_ref();
        let id = if let Some(window) = web_sys::window() {
            window.set_timeout_with_callback_and_timeout_and_arguments_0(func, millis)
        } else if let Ok(worker) = js_sys::global().dyn_into::<web_sys::WorkerGlobalScope>() {
            worker.set_timeout_with_callback_and_timeout_and_arguments_0(func, millis)
        } else {
            return None;
        }
        .ok()?;
        Some(Self {
            id,
            rx,
            _callback: callback,
        })
    }

    pub(crate) async fn elapsed(&mut self) {
        let _ = (&mut self.rx).await;
    }
}

impl Drop for BrowserTimer {
    fn drop(&mut self) {
        if let Some(window) = web_sys::window() {
            window.clear_timeout_with_handle(self.id);
        } else if let Ok(worker) = js_sys::global().dyn_into::<web_sys::WorkerGlobalScope>() {
            worker.clear_timeout_with_handle(self.id);
        }
    }
}
