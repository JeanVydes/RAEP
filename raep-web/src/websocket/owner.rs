//! Single `spawn_local` owner task holding the browser `WebSocket`, closures,
//! and terminal-reason latch (first reason wins; never crowded out).
use super::{handshake, map_codec, Limits, SUBPROTOCOL};
use crate::{timer::BrowserTimer, WebError};
use futures_channel::{mpsc, oneshot};
use futures_util::{
    future::{select, Either},
    StreamExt,
};
use raep_transport::WebSocketCodec;
use raep_types::{Domain, Frame};
use std::sync::{Arc, Mutex};
use wasm_bindgen::{closure::Closure, JsCast};
use web_sys::{BinaryType, CloseEvent, ErrorEvent, MessageEvent, WebSocket};

pub(super) enum Command {
    Send {
        text: String,
        ack: oneshot::Sender<Result<(), WebError>>,
    },
    Close {
        ack: oneshot::Sender<Result<(), WebError>>,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum TerminalReason {
    Overflow,
    Protocol,
    TransportError,
    Close { normal: bool },
}

#[derive(Clone, Default)]
pub(super) struct Terminal(Arc<Mutex<Option<TerminalReason>>>);

impl Terminal {
    /// Records the first terminal reason without overwriting an earlier cause.
    fn record(&self, reason: TerminalReason) -> bool {
        let mut slot = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if slot.is_none() {
            *slot = Some(reason);
            true
        } else {
            false
        }
    }

    pub(super) fn to_error(&self) -> Option<WebError> {
        let reason = *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match reason {
            Some(TerminalReason::Overflow) => Some(WebError::Capacity),
            Some(TerminalReason::Protocol) => Some(WebError::Protocol),
            Some(TerminalReason::TransportError) => Some(WebError::Interrupted),
            Some(TerminalReason::Close { normal: false }) => Some(WebError::Interrupted),
            Some(TerminalReason::Close { normal: true }) | None => None,
        }
    }
}

struct Handlers {
    _open: Closure<dyn FnMut()>,
    _message: Closure<dyn FnMut(MessageEvent)>,
    _error: Closure<dyn FnMut(ErrorEvent)>,
    _close: Closure<dyn FnMut(CloseEvent)>,
}

fn detach(socket: &WebSocket) {
    socket.set_onopen(None);
    socket.set_onmessage(None);
    socket.set_onerror(None);
    socket.set_onclose(None);
}

fn signal(terminal: &Terminal, wake: &mut mpsc::Sender<()>, reason: TerminalReason) {
    if terminal.record(reason) {
        let _ = wake.try_send(());
    }
}

pub(super) async fn drive_socket<D: Domain>(
    url: String,
    limits: Limits,
    headers: Vec<(String, String)>,
    mut cmd_rx: mpsc::Receiver<Command>,
    mut inbound_tx: mpsc::Sender<Result<Frame<D>, WebError>>,
    mut ready_tx: oneshot::Sender<Result<(), WebError>>,
    terminal: Terminal,
) {
    let checked = match handshake::validate_headers(&headers) {
        Ok(checked) => checked,
        Err(err) => {
            let _ = ready_tx.send(Err(err));
            return;
        }
    };
    let socket = match handshake::open_websocket(&url, &checked) {
        Ok(socket) => socket,
        Err(err) => {
            let _ = ready_tx.send(Err(err));
            return;
        }
    };
    socket.set_binary_type(BinaryType::Arraybuffer);

    let (open_tx, open_rx) = oneshot::channel::<()>();
    let mut open_slot = Some(open_tx);
    let (wake_tx, mut wake_rx) = mpsc::channel::<()>(1);

    let on_open = Closure::<dyn FnMut()>::new(move || {
        if let Some(tx) = open_slot.take() {
            let _ = tx.send(());
        }
    });
    let err_terminal = terminal.clone();
    let mut err_wake = wake_tx.clone();
    let on_error = Closure::<dyn FnMut(ErrorEvent)>::new(move |_| {
        signal(&err_terminal, &mut err_wake, TerminalReason::TransportError);
    });
    let close_terminal = terminal.clone();
    let mut close_wake = wake_tx.clone();
    let on_close = Closure::<dyn FnMut(CloseEvent)>::new(move |event: CloseEvent| {
        let normal = event.code() == 1000;
        signal(
            &close_terminal,
            &mut close_wake,
            TerminalReason::Close { normal },
        );
    });

    let msg_terminal = terminal.clone();
    let mut msg_wake = wake_tx;
    let mut msg_tx = inbound_tx.clone();
    let max_bytes = limits.max_frame_bytes;
    let on_message = Closure::<dyn FnMut(MessageEvent)>::new(move |event: MessageEvent| {
        let decoded = match event.data().dyn_into::<js_sys::JsString>() {
            Ok(text) => {
                let utf8: String = text.into();
                WebSocketCodec::new(max_bytes)
                    .decode_text::<D>(utf8.as_bytes())
                    .map_err(map_codec)
            }
            Err(_) => Err(WebError::Protocol),
        };
        if let Err(err) = &decoded {
            let reason = match err {
                WebError::Capacity => TerminalReason::Overflow,
                _ => TerminalReason::Protocol,
            };
            signal(&msg_terminal, &mut msg_wake, reason);
            return;
        }
        if msg_tx.try_send(decoded).is_err() {
            signal(&msg_terminal, &mut msg_wake, TerminalReason::Overflow);
        }
    });

    socket.set_onopen(Some(on_open.as_ref().unchecked_ref()));
    socket.set_onmessage(Some(on_message.as_ref().unchecked_ref()));
    socket.set_onerror(Some(on_error.as_ref().unchecked_ref()));
    socket.set_onclose(Some(on_close.as_ref().unchecked_ref()));
    let _handlers = Handlers {
        _open: on_open,
        _message: on_message,
        _error: on_error,
        _close: on_close,
    };

    let Some(mut timer) = BrowserTimer::start(limits.connect_timeout) else {
        detach(&socket);
        let _ = socket.close();
        let _ = ready_tx.send(Err(WebError::Configuration));
        return;
    };
    let open_result = {
        let opened = std::pin::pin!(open_rx);
        let cancelled = std::pin::pin!(ready_tx.cancellation());
        let failed = std::pin::pin!(wake_rx.next());
        let timed_out = std::pin::pin!(timer.elapsed());
        let open_or_fail = select(opened, failed);
        let cancel_or_time = select(cancelled, timed_out);
        match select(open_or_fail, cancel_or_time).await {
            Either::Left((Either::Left((Ok(()), _)), _)) => Ok(()),
            Either::Left((Either::Left((Err(_), _)), _)) | Either::Left((Either::Right(_), _)) => {
                Err(WebError::Transport)
            }
            Either::Right((Either::Left(_), _)) => {
                detach(&socket);
                let _ = socket.close();
                return;
            }
            Either::Right((Either::Right(_), _)) => Err(WebError::Deadline),
        }
    };
    drop(timer);

    if let Err(err) = open_result {
        detach(&socket);
        let _ = socket.close();
        let _ = ready_tx.send(Err(err));
        return;
    }
    if socket.protocol() != SUBPROTOCOL {
        detach(&socket);
        let _ = socket.close();
        let _ = ready_tx.send(Err(WebError::Protocol));
        return;
    }
    if ready_tx.send(Ok(())).is_err() {
        detach(&socket);
        let _ = socket.close();
        return;
    }

    loop {
        let next_wake = std::pin::pin!(wake_rx.next());
        let next_cmd = std::pin::pin!(cmd_rx.next());
        match select(next_wake, next_cmd).await {
            Either::Left(_) => {
                let _ = socket.close();
                break;
            }
            Either::Right((Some(Command::Send { text, ack }), _)) => {
                let queued = socket.buffered_amount();
                let len = u32::try_from(text.len()).unwrap_or(u32::MAX);
                let outcome = match queued.checked_add(len) {
                    Some(total) if total <= limits.max_buffered_bytes => {
                        socket.send_with_str(&text).map_err(|_| WebError::Transport)
                    }
                    _ => Err(WebError::Capacity),
                };
                let _ = ack.send(outcome);
            }
            Either::Right((Some(Command::Close { ack }), _)) => {
                let outcome = socket.close().map_err(|_| WebError::Transport);
                let _ = ack.send(outcome);
                break;
            }
            Either::Right((None, _)) => {
                let _ = socket.close();
                break;
            }
        }
    }
    detach(&socket);
    inbound_tx.close_channel();
}
