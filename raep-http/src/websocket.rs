//! One socket reader and one bounded writer, sharing the server's ordered
//! admission and retained delivery. Dropping the owner revokes the context.
use crate::{
    commands::error,
    router::WEBSOCKET_PROTOCOL,
    state::{failure, now, reject, Reader, Shared},
};
use axum::{
    extract::{
        ws::{CloseFrame, Message, WebSocket, WebSocketUpgrade},
        State,
    },
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use raep_ports::{Authentication, Authenticator, Authorizer};
use raep_server::{dispatch::AdmissionBarrier, ConnectionContext, InvocationDelivery};
use raep_types::{
    AttachMode, AttachmentId, Control, DeliveryInterrupted, Domain, Envelope, Event, Frame,
    FrameId, ProtocolError, Request, Response as Reply, StandardErrorCode as Code,
};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::{
    sync::oneshot,
    task::{AbortHandle, JoinSet},
    time::timeout,
};

const WRITE_DEADLINE: Duration = Duration::from_secs(5);
mod admission;
#[cfg(test)]
mod projection_tests;
mod upgrade;
pub use upgrade::upgrade;
const REQUEST_SLOTS: usize = 16;
const CONTROL_RESERVE: usize = 4;

type BatchResult<D> = (
    AttachmentId,
    tokio::time::Instant,
    Result<Vec<Envelope<Event<D>>>, ProtocolError>,
);

async fn write(socket: &mut WebSocket, message: Message) -> Result<(), ()> {
    timeout(WRITE_DEADLINE, socket.send(message))
        .await
        .map_err(|_| ())?
        .map_err(|_| ())
}

async fn send<D: Domain, A, U>(
    state: &Shared<D, A, U>,
    socket: &mut WebSocket,
    frame: &Frame<D>,
) -> Result<(), ()> {
    let text = state.codec.encode(frame).map_err(|_| ())?;
    write(socket, Message::Text(text.into())).await
}

async fn receive<D: Domain, A, U>(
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

struct Stream<D: Domain, A, U> {
    _reader: Reader<D, A, U>,
    projection_mode: AttachMode,
    pull: Option<AbortHandle>,
}

// A changed role invalidates the complete unread suffix. The caller must
// pull again, letting the server project from the last emitted position.
fn current_projection<D: Domain>(
    prior: &mut AttachMode,
    current: AttachMode,
    candidate: Envelope<Event<D>>,
) -> Option<Envelope<Event<D>>> {
    if *prior == current {
        Some(candidate)
    } else {
        *prior = current;
        None
    }
}

struct Completion<D: Domain> {
    answer: Option<Frame<D>>,
    replay: Option<AttachmentId>,
    delivery: Option<InvocationDelivery<D>>,
}

struct Owner<D: Domain, A, U> {
    state: Shared<D, A, U>,
    context: ConnectionContext,
    readers: BTreeMap<AttachmentId, Stream<D, A, U>>,
    events: JoinSet<BatchResult<D>>,
    commands: JoinSet<Completion<D>>,
    tail: Option<oneshot::Receiver<()>>,
}

impl<D: Domain, A, U> Drop for Owner<D, A, U> {
    fn drop(&mut self) {
        self.state.server.release_connection(self.context.id())
    }
}

impl<D: Domain, A, U> Owner<D, A, U>
where
    A: Authorizer<D::Resource> + Send + Sync + 'static,
    U: Authenticator + Send + Sync + 'static,
{
    async fn drive(&mut self, socket: &mut WebSocket) -> Result<(), ()> {
        let mut timer = tokio::time::interval(Duration::from_millis(250));
        loop {
            if self.context.check_live(now()).is_err() {
                return write(
                    socket,
                    Message::Close(Some(CloseFrame {
                        code: 4001,
                        reason: "expired".into(),
                    })),
                )
                .await;
            }
            tokio::select! {
                frame=receive(&self.state,socket)=>{
                    let frame=frame?;
                    if let Some(refusal)=self.enqueue(frame){send(&self.state,socket,&refusal).await?}
                },
                next=self.commands.join_next(),if !self.commands.is_empty()=>{
                    self.complete(socket,next.ok_or(())?.map_err(|_|())?).await?;
                },
                next=self.events.join_next_with_id(),if !self.events.is_empty()=>{
                    match next.ok_or(())?{
                        Err(error) if error.is_cancelled()=>{},
                        Err(_)=>return Err(()),
                        Ok((task,(id,pulled,batch)))=>{
                            if self.readers.get(&id).is_some_and(|s|s.pull.as_ref().is_some_and(|p|p.id()==task)) {
                                self.emit(socket,id,pulled,batch).await?;
                            }
                        }
                    }
                },
                _=timer.tick()=>{},
            }
        }
    }

    fn pull(&mut self, id: AttachmentId) -> AbortHandle {
        let state = Arc::clone(&self.state);
        let context = self.context.clone();
        self.events.spawn(async move {
            let batch = state
                .server
                .next_events(&context, &id, &state.authorizer, state.event_batch_limit)
                .await;
            (id, tokio::time::Instant::now(), batch)
        })
    }

    fn renew(&mut self, id: AttachmentId) {
        if let Some(mut stream) = self.readers.remove(&id) {
            if let Some(pull) = stream.pull.take() {
                pull.abort();
            }
            stream.pull = Some(self.pull(id.clone()));
            self.readers.insert(id, stream);
        }
    }

    async fn complete(
        &mut self,
        socket: &mut WebSocket,
        completion: Completion<D>,
    ) -> Result<(), ()> {
        if let Some(id) = completion.replay {
            self.renew(id)
        }
        let Some(mut frame) = completion.answer else {
            return Ok(());
        };
        if let (Some(delivery), Frame::Response(answer)) = (completion.delivery.as_ref(), &frame) {
            if let Err(error) = self
                .state
                .server
                .check_invocation_delivery(&self.state.authorizer, &self.context, delivery, now())
                .await
            {
                frame = reject(
                    answer.header.metadata.request.clone(),
                    error.protocol_error(),
                );
            }
        }
        if let Frame::Response(answer) = &frame {
            match &answer.message {
                Reply::Attached(binding) if !self.readers.contains_key(&binding.attachment) => {
                    let id = binding.attachment.clone();
                    let reader = Reader::claim(&self.state, id.clone()).map_err(|_| ())?;
                    let pull = self.pull(id.clone());
                    self.readers.insert(
                        id,
                        Stream {
                            _reader: reader,
                            projection_mode: binding.mode.clone(),
                            pull: Some(pull),
                        },
                    );
                }
                Reply::Detached(id) => {
                    if let Some(pull) = self.readers.remove(id).and_then(|s| s.pull) {
                        pull.abort();
                    }
                }
                _ => {}
            }
        }
        send(&self.state, socket, &frame).await
    }

    // An Attach has already received its one correlated answer. Delivery
    // failure affects this physical reader only; the logical binding remains
    // available for an authorized detach/replacement.
    async fn interrupt(
        &mut self,
        socket: &mut WebSocket,
        attachment: AttachmentId,
        error: ProtocolError,
    ) -> Result<(), ()> {
        if self.readers.remove(&attachment).is_none() || self.context.check_live(now()).is_err() {
            return Ok(());
        }
        let notice = Control::DeliveryInterrupted(DeliveryInterrupted { attachment, error });
        let frame = Frame::Control(Envelope::new(FrameId::generate(), now(), (), notice));
        send(&self.state, socket, &frame).await
    }

    async fn emit(
        &mut self,
        socket: &mut WebSocket,
        id: AttachmentId,
        pulled: tokio::time::Instant,
        batch: Result<Vec<Envelope<Event<D>>>, ProtocolError>,
    ) -> Result<(), ()> {
        let events = match batch {
            Ok(batch) if batch.is_empty() => {
                self.readers.remove(&id);
                return Ok(());
            }
            Ok(batch) => batch,
            Err(error) => return self.interrupt(socket, id, error).await,
        };
        for event in events {
            // A stalled writer discards the unread suffix and reauthorizes
            // from the emitted watermark. Queuing does not count as an ACK.
            if pulled.elapsed() >= Duration::from_secs(1) {
                break;
            }
            if self.context.check_live(now()).is_err() {
                return Ok(());
            }
            let binding = match self.state.server.attachment(&self.context, &id) {
                Ok(binding) => binding,
                Err(error) => return self.interrupt(socket, id, error).await,
            };
            let stream = self.readers.get_mut(&id).ok_or(())?;
            let Some(event) = current_projection(&mut stream.projection_mode, binding.mode, event)
            else {
                break;
            };
            let position = event.header.metadata.position.clone();
            send(&self.state, socket, &Frame::Event(event)).await?;
            if let Err(error) = self
                .state
                .server
                .record_emitted(&self.context, &id, &position)
            {
                return self.interrupt(socket, id, error).await;
            }
        }
        self.renew(id);
        Ok(())
    }
}
