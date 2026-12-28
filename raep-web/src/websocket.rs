//! `Send`-preserving browser WebSocket carrier backed by a `spawn_local` owner.
mod handshake;
mod owner;

use crate::WebError;
use futures_channel::{mpsc, oneshot};
use futures_util::{SinkExt, StreamExt};
use owner::{drive_socket, Command, Terminal};
use raep_client::{CancelSafeRead, Carrier};
use raep_transport::{WebSocketCodec, WebSocketError, DEFAULT_MAX_FRAME_BYTES};
use raep_types::{Control, Domain, Envelope, Frame};
use std::time::Duration;

pub(super) const SUBPROTOCOL: &str = "raep.v3";

/// Explicit resource bounds for a browser WebSocket carrier.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// Maximum UTF-8 JSON frame size in bytes (both directions).
    pub max_frame_bytes: usize,
    /// Maximum queued decoded inbound frames before closing on overflow.
    pub inbound_capacity: usize,
    /// Maximum queued outbound command frames before applying backpressure.
    pub outbound_capacity: usize,
    /// Maximum `WebSocket.bufferedAmount()` bytes before failing a send loudly.
    pub max_buffered_bytes: u32,
    /// Deadline for the initial WebSocket `connect()` handshake (`onopen`).
    pub connect_timeout: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
            inbound_capacity: 64,
            outbound_capacity: 16,
            max_buffered_bytes: 1024 * 1024,
            connect_timeout: Duration::from_secs(10),
        }
    }
}

/// Exclusive single-reader browser WebSocket carrier holding only `Send`
/// channel ends and a shared terminal latch. All `web_sys` objects and JS
/// closures stay pinned to the `spawn_local` owner task.
pub struct BrowserCarrier<D: Domain> {
    cmd_tx: mpsc::Sender<Command>,
    inbound_rx: mpsc::Receiver<Result<Frame<D>, WebError>>,
    terminal: Terminal,
    frame_bytes: usize,
    usable: bool,
}

pub(super) fn map_codec(error: WebSocketError) -> WebError {
    match error {
        WebSocketError::FrameTooLarge { .. } => WebError::Capacity,
        WebSocketError::BinaryFrame | WebSocketError::InvalidJson(_) => WebError::Protocol,
    }
}

fn valid_ws_url(url: &str) -> bool {
    url.starts_with("wss://") || url.starts_with("ws://")
}

impl<D: Domain> BrowserCarrier<D> {
    /// Opens a browser WebSocket speaking `raep.v3` (using browser-managed
    /// cookies rather than URL tokens).
    ///
    /// The returned future is `Send`: all JS objects are created and owned
    /// strictly inside `spawn_local`. Dropping the connect future closes
    /// `ready_rx` and causes the owner task to close the socket and detach
    /// every handler.
    pub async fn connect(url: String, limits: Limits) -> Result<Self, WebError> {
        Self::connect_with_headers(url, limits, Vec::new()).await
    }

    /// Opens a WebSocket speaking `raep.v3` with an explicit allowlisted set
    /// of upgrade headers (`cookie`, `origin`, `authorization`) for runtimes
    /// that support header-bearing WebSocket handshakes (such as Node.js >= 22
    /// Undici `WebSocket`). Browsers should continue using [`Self::connect`]
    /// with `HttpOnly; SameSite=Strict` cookies.
    pub async fn connect_with_headers(
        url: String,
        limits: Limits,
        headers: Vec<(String, String)>,
    ) -> Result<Self, WebError> {
        if !valid_ws_url(&url)
            || limits.max_frame_bytes == 0
            || limits.inbound_capacity == 0
            || limits.outbound_capacity == 0
            || limits.max_buffered_bytes == 0
            || limits.connect_timeout.is_zero()
        {
            return Err(WebError::Configuration);
        }
        let (cmd_tx, cmd_rx) = mpsc::channel::<Command>(limits.outbound_capacity);
        let (inbound_tx, inbound_rx) =
            mpsc::channel::<Result<Frame<D>, WebError>>(limits.inbound_capacity);
        let (ready_tx, ready_rx) = oneshot::channel::<Result<(), WebError>>();
        let terminal = Terminal::default();
        let owner_terminal = terminal.clone();

        wasm_bindgen_futures::spawn_local(async move {
            drive_socket(
                url,
                limits,
                headers,
                cmd_rx,
                inbound_tx,
                ready_tx,
                owner_terminal,
            )
            .await;
        });

        ready_rx.await.map_err(|_| WebError::Transport)??;
        Ok(Self {
            cmd_tx,
            inbound_rx,
            terminal,
            frame_bytes: limits.max_frame_bytes,
            usable: true,
        })
    }
}

impl<D: Domain> CancelSafeRead<D> for BrowserCarrier<D> {}

impl<D: Domain> Carrier<D> for BrowserCarrier<D> {
    type Error = WebError;

    async fn send(&mut self, frame: Frame<D>) -> Result<(), WebError> {
        if !self.usable {
            return Err(WebError::Closed);
        }
        let text = WebSocketCodec::new(self.frame_bytes)
            .encode(&frame)
            .map_err(map_codec)?;
        let (ack_tx, ack_rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::Send { text, ack: ack_tx })
            .await
            .map_err(|_| {
                self.usable = false;
                self.terminal.to_error().unwrap_or(WebError::Closed)
            })?;
        let result = ack_rx.await.map_err(|_| {
            self.usable = false;
            self.terminal.to_error().unwrap_or(WebError::Interrupted)
        })?;
        if result.is_err() {
            self.usable = false;
        }
        result
    }

    async fn recv(&mut self) -> Result<Option<Frame<D>>, WebError> {
        if !self.usable {
            return Err(WebError::Closed);
        }
        match self.inbound_rx.next().await {
            Some(Ok(frame)) => {
                if let Frame::Control(Envelope {
                    message: Control::Hello(hello),
                    ..
                }) = &frame
                {
                    if let Ok(peer_limit) = usize::try_from(hello.limits.max_frame_bytes) {
                        self.frame_bytes = self.frame_bytes.min(peer_limit);
                    }
                }
                Ok(Some(frame))
            }
            Some(Err(error)) => {
                self.usable = false;
                Err(error)
            }
            None => {
                self.usable = false;
                match self.terminal.to_error() {
                    Some(error) => Err(error),
                    None => Ok(None),
                }
            }
        }
    }

    async fn shutdown(&mut self) -> Result<(), WebError> {
        self.usable = false;
        if self.cmd_tx.is_closed() {
            return Ok(());
        }
        let (ack_tx, ack_rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(Command::Close { ack: ack_tx })
            .await
            .is_err()
        {
            return Ok(());
        }
        match ack_rx.await {
            Ok(result) => result,
            Err(_) => match self.terminal.to_error() {
                Some(error) => Err(error),
                None => Ok(()),
            },
        }
    }
}

#[cfg(test)]
#[allow(dead_code)]
fn assert_carrier_and_client_are_send<D: Domain>(
    url: String,
    limits: Limits,
    offer: raep_types::Negotiate,
    envelope: Envelope<raep_types::Request<D>>,
) {
    fn require_send<T: Send>(_: &T) {}
    let fut = async move {
        let Ok(carrier) = BrowserCarrier::<D>::connect(url, limits).await else {
            return;
        };
        let Ok(mut client) = raep_client::Client::connect(carrier, offer, 16).await else {
            return;
        };
        let _ = client.send(envelope).await;
        let _ = client.receive().await;
        let _ = client.shutdown().await;
    };
    require_send(&fut);
}
