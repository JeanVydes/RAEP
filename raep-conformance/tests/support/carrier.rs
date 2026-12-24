//! Text-only loopback fixture shared by interoperability tests and benchmarks.
use futures_util::{SinkExt, StreamExt};
use raep_client::Carrier;
use raep_reference::*;
use std::io;
use tokio_tungstenite::{tungstenite::Message, MaybeTlsStream, WebSocketStream};

pub(crate) struct WebSocketCarrier(
    pub(crate) WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>,
);

impl Carrier<ReferenceDomain> for WebSocketCarrier {
    type Error = io::Error;

    async fn send(&mut self, frame: Frame) -> io::Result<()> {
        let text = serde_json::to_string(&frame)?;
        self.0
            .send(Message::Text(text.into()))
            .await
            .map_err(io::Error::other)
    }

    async fn recv(&mut self) -> io::Result<Option<Frame>> {
        while let Some(message) = self.0.next().await {
            match message.map_err(io::Error::other)? {
                Message::Text(text) => return Ok(Some(serde_json::from_str(&text)?)),
                Message::Close(_) => return Ok(None),
                Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => continue,
                Message::Binary(_) => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "expected a RAEP text frame",
                    ))
                }
            }
        }
        Ok(None)
    }

    async fn shutdown(&mut self) -> io::Result<()> {
        self.0
            .send(Message::Close(None))
            .await
            .map_err(io::Error::other)
    }
}
