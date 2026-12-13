//! Network carriers for [`raep_client::Client`] on Tokio.
//!
//! Endpoints are explicit, credential-bound origins. Recreate the carrier
//! on reconnect; only the portable client owns negotiation, correlation,
//! replay cursors and acknowledgement. No automatic effect retries.
//!
//! WS supports pipelining. HTTP serializes each POST through its bounded
//! response before returning from send. Read the reply before issuing more
//! commands. SSE is pulled on demand and never competes for a second reader.
//! On SSE EOF reconnect at the confirmed cursor, not the last received id.
//!
//! SSE requires an attachment and a session id other than "." or "..".
//! Failed GETs return [`NetworkError::Rejected`] for typed server errors
//! (including replay gaps), not a fabricated WS interruption. POST control
//! success has no reply. A rejected Replay (including a racing previous
//! reader) queues its correlated rejection and blocks SSE until successful
//! Replay or reattachment. Never skip unconfirmed observations.
//!
//! Always await shutdown before dropping an HTTP client: dropping sockets
//! locally cannot reliably release a logical connection at the remote host.
//! A failed or cancelled shutdown consumes the socket once; remote release
//! is uncertain. A subsequent reconnect can proceed with fresh credentials
//! rather than indefinitely retrying DELETE against a stale connection.
#![warn(missing_docs)]

mod endpoint;
mod http;
mod stream;
mod websocket;

pub use endpoint::{Endpoint, Limits};
use raep_client::Carrier;
use raep_transport::WebSocketCodec;
use raep_types::{Control, Envelope, Frame, ProtocolError};
use std::{fmt, time::Duration};

/// Transport failure with no URL, credential, payload or underlying I/O text.
#[derive(thiserror::Error)]
pub enum NetworkError {
    /// Origin, bearer, limits or target are invalid.
    #[error("invalid RAEP endpoint or limits")]
    Configuration,
    /// Network, TLS or WebSocket handshake error.
    #[error("network operation failed")]
    Network,
    /// A complete frame or operation did not arrive within the deadline.
    #[error("RAEP I/O deadline elapsed")]
    Deadline,
    /// Binding format, subprotocol or direction mismatch.
    #[error("invalid RAEP carrier data")]
    Protocol,
    /// The configured or advertised wire limit would be exceeded.
    #[error("RAEP carrier limit exceeded")]
    Capacity,
    /// HTTP status without a valid RAEP frame or typed error.
    #[error("unexpected HTTP status {0}")]
    Status(u16),
    /// A typed HTTP failure outside a correlated command reply.
    #[error("HTTP binding rejected the operation")]
    Rejected(Box<ProtocolError>),
    /// SSE ended or an abnormal WebSocket close was received.
    #[error("delivery interrupted; reconnect from the confirmed position")]
    Interrupted,
    /// Interrupted I/O invalidated this generation, or shutdown started.
    #[error("carrier is no longer usable")]
    Closed,
}
impl fmt::Debug for NetworkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}
type Error = NetworkError;
type Result<T> = std::result::Result<T, Error>;

enum Binding {
    Socket(Box<websocket::Socket>),
    Http(Box<http::Http>),
}

/// One bounded reader and writer. Dropping a pending read preserves the
/// parser, in-flight subscription and deadline until a frame completes.
/// Cancelling a write or reaching an I/O deadline invalidates the carrier:
/// an effect may already have reached the peer. Never retry it implicitly.
pub struct NetworkCarrier {
    binding: Option<Binding>,
    usable: bool,
    frame_bytes: usize,
    deadline: Duration,
    read_until: Option<tokio::time::Instant>,
}

impl NetworkCarrier {
    fn new(binding: Binding, limits: Limits) -> Self {
        Self {
            binding: Some(binding),
            usable: true,
            frame_bytes: limits.frame_bytes,
            deadline: limits.io_timeout,
            read_until: None,
        }
    }
    fn begin(&mut self) -> Result<&mut Binding> {
        if !std::mem::take(&mut self.usable) {
            return Err(Error::Closed);
        }
        // Local input may have won selection and taken longer than the
        // original read budget. Never start another effect in that gap.
        if self
            .read_until
            .is_some_and(|until| tokio::time::Instant::now() >= until)
        {
            return Err(Error::Deadline);
        }
        self.binding.as_mut().ok_or(Error::Closed)
    }
}

impl raep_client::CancelSafeRead for NetworkCarrier {}

impl Carrier for NetworkCarrier {
    type Error = NetworkError;

    async fn send(&mut self, frame: Frame) -> Result<()> {
        let deadline = self.deadline;
        let limit = self.frame_bytes;
        let binding = self.begin()?;
        let wire = WebSocketCodec::new(limit)
            .encode(&frame)
            .map_err(map_codec)?;
        tokio::time::timeout(deadline, async {
            match binding {
                Binding::Socket(socket) => socket.send(wire).await,
                Binding::Http(http) => http.post(frame, wire, limit).await,
            }
        })
        .await
        .map_err(|_| Error::Deadline)??;
        self.usable = true;
        Ok(())
    }

    async fn recv(&mut self) -> Result<Option<Frame>> {
        if !self.usable {
            return Err(Error::Closed);
        }
        let binding = self.binding.as_mut().ok_or(Error::Closed)?;
        let limit = self.frame_bytes;
        let now = tokio::time::Instant::now();
        let deadline = now.checked_add(self.deadline).ok_or(Error::Configuration)?;
        let until = *self.read_until.get_or_insert(deadline);
        // timeout_at polls ready work first. Do not grant an expired read
        // another ready poll merely because a select branch interrupted it.
        if now >= until {
            self.usable = false;
            return Err(Error::Deadline);
        }
        let interleaved = matches!(binding, Binding::Http(http) if http.interleaved_reply());
        let result = tokio::time::timeout_at(until, async {
            match binding {
                Binding::Socket(socket) => socket.read(limit).await,
                Binding::Http(http) => http.read(limit).await.map(Some),
            }
        })
        .await;
        self.usable = false;
        if !interleaved {
            self.read_until = None;
        }
        let received = result.map_err(|_| Error::Deadline)??;
        if let Some(Frame::Control(Envelope {
            message: Control::Hello(hello),
            ..
        })) = &received
        {
            self.frame_bytes = self
                .frame_bytes
                .min(usize::try_from(hello.limits.max_frame_bytes).unwrap_or(usize::MAX));
        }
        self.usable = received.is_some();
        Ok(received)
    }

    async fn shutdown(&mut self) -> Result<()> {
        self.usable = false;
        if let Some(mut binding) = self.binding.take() {
            tokio::time::timeout(self.deadline, async {
                match &mut binding {
                    Binding::Socket(socket) => socket.close().await,
                    Binding::Http(http) => http.release().await,
                }
            })
            .await
            .map_err(|_| Error::Deadline)??;
        }
        Ok(())
    }
}

fn map_codec(error: raep_transport::WebSocketError) -> Error {
    match error {
        raep_transport::WebSocketError::FrameTooLarge { .. } => Error::Capacity,
        raep_transport::WebSocketError::BinaryFrame
        | raep_transport::WebSocketError::InvalidJson(_) => Error::Protocol,
    }
}
