#![doc = include_str!("../README.md")]
#![warn(missing_docs)]

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
mod timer;
#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
mod websocket;

use std::fmt;

#[cfg(all(target_arch = "wasm32", target_os = "unknown"))]
pub use websocket::{BrowserCarrier, Limits};

/// Transport failure with no URL, credential, cookie, or raw payload text.
#[derive(thiserror::Error)]
pub enum WebError {
    /// Invalid URL, scheme, or resource limit.
    #[error("invalid browser WebSocket configuration")]
    Configuration,
    /// Socket failed to open or encountered a transport error.
    #[error("browser WebSocket operation failed")]
    Transport,
    /// A connect deadline elapsed before the WebSocket opened.
    #[error("browser WebSocket connect deadline elapsed")]
    Deadline,
    /// Inbound queue, outbound queue, frame size, or `bufferedAmount` exceeded.
    #[error("browser WebSocket buffer or frame limit exceeded")]
    Capacity,
    /// Binary frame, invalid UTF-8 JSON, or subprotocol mismatch.
    #[error("invalid RAEP WebSocket frame")]
    Protocol,
    /// Abnormal close or owner task exit interrupted delivery.
    #[error("delivery interrupted; reconnect from confirmed cursor")]
    Interrupted,
    /// Carrier is closed or previously failed an ambiguous write.
    #[error("browser carrier is no longer usable")]
    Closed,
}

impl fmt::Debug for WebError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}
