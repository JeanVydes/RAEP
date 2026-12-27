//! Bounded WebSocket frame read/write helpers shared by upgrade and owner.
use crate::state::Shared;
use axum::extract::ws::{Message, WebSocket};
use raep_types::{Domain, Frame};
use std::time::Duration;
use tokio::time::timeout;

pub(super) const WRITE_DEADLINE: Duration = Duration::from_secs(5);

pub(super) async fn write(socket: &mut WebSocket, message: Message) -> Result<(), ()> {
    timeout(WRITE_DEADLINE, socket.send(message))
        .await
        .map_err(|_| ())?
        .map_err(|_| ())
}

pub(super) async fn send<D: Domain, A, U>(
    state: &Shared<D, A, U>,
    socket: &mut WebSocket,
    frame: &Frame<D>,
) -> Result<(), ()> {
    let text = state.codec.encode(frame).map_err(|_| ())?;
    write(socket, Message::Text(text.into())).await
}

pub(super) async fn receive<D: Domain, A, U>(
    state: &Shared<D, A, U>,
    socket: &mut WebSocket,
) -> Result<Frame<D>, ()> {
    loop {
        match socket.recv().await.ok_or(())?.map_err(|_| ())? {
            Message::Text(text) => {
                return state
                    .codec
                    .decode_text::<D>(text.as_bytes())
                    .map_err(|_| ())
            }
            Message::Ping(_) | Message::Pong(_) => continue,
            Message::Close(_) | Message::Binary(_) => return Err(()),
        }
    }
}
