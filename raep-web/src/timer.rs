//! Cancellable `setTimeout` handle supporting browser pages, workers, and Node.js.
use futures_channel::oneshot;
use std::time::Duration;
use wasm_bindgen::{closure::Closure, JsCast, JsValue};

enum TimerHandle {
    Window(i32),
    Worker(i32),
    Global(JsValue),
}

/// Resolves once after `duration`, clearing the underlying timer on drop.
pub(crate) struct BrowserTimer {
    handle: TimerHandle,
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
        let handle = if let Some(window) = web_sys::window() {
            let id = window
                .set_timeout_with_callback_and_timeout_and_arguments_0(func, millis)
                .ok()?;
            TimerHandle::Window(id)
        } else if let Ok(worker) = js_sys::global().dyn_into::<web_sys::WorkerGlobalScope>() {
            let id = worker
                .set_timeout_with_callback_and_timeout_and_arguments_0(func, millis)
                .ok()?;
            TimerHandle::Worker(id)
        } else {
            let global = js_sys::global();
            let set_timeout = js_sys::Reflect::get(&global, &JsValue::from_str("setTimeout"))
                .ok()?
                .dyn_into::<js_sys::Function>()
                .ok()?;
            let id = set_timeout
                .call2(&global, func, &JsValue::from_f64(f64::from(millis)))
                .ok()?;
            TimerHandle::Global(id)
        };
        Some(Self {
            handle,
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
        match &self.handle {
            TimerHandle::Window(id) => {
                if let Some(window) = web_sys::window() {
                    window.clear_timeout_with_handle(*id);
                }
            }
            TimerHandle::Worker(id) => {
                if let Ok(worker) = js_sys::global().dyn_into::<web_sys::WorkerGlobalScope>() {
                    worker.clear_timeout_with_handle(*id);
                }
            }
            TimerHandle::Global(id) => {
                let global = js_sys::global();
                if let Ok(clear_timeout) =
                    js_sys::Reflect::get(&global, &JsValue::from_str("clearTimeout"))
                        .and_then(JsCast::dyn_into::<js_sys::Function>)
                {
                    let _ = clear_timeout.call1(&global, id);
                }
            }
        }
    }
}
