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
use raep_server::{dispatch::AdmissionBarrier, ConnectionContext};
use raep_types::{
    AttachmentId, Control, Envelope, Event, Frame, FrameId, ProtocolError, Request,
    Response as Reply, StandardErrorCode as Code,
};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::{
    sync::oneshot,
    task::{AbortHandle, JoinSet},
    time::timeout,
};

const WRITE_DEADLINE: Duration = Duration::from_secs(5);
const HANDSHAKE_DEADLINE: Duration = Duration::from_secs(10);
const REQUEST_SLOTS: usize = 16;
const CONTROL_RESERVE: usize = 4;

type BatchResult = (
    AttachmentId,
    tokio::time::Instant,
    Result<Vec<Envelope<Event>>, ProtocolError>,
);

/// Validates the subprotocol and authenticates before accepting a physical socket.
pub async fn upgrade<A, U>(
    State(state): State<Shared<A, U>>,
    headers: HeaderMap,
    upgrade: WebSocketUpgrade,
) -> Response
where
    A: Authorizer + Send + Sync + 'static,
    U: Authenticator + Send + Sync + 'static,
{
    if !upgrade
        .requested_protocols()
        .any(|p| p.as_bytes() == WEBSOCKET_PROTOCOL.as_bytes())
    {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let identity = match state.authenticate(&headers).await {
        Ok(v) => v,
        Err(e) => return error(e),
    };
    upgrade
        .protocols([WEBSOCKET_PROTOCOL])
        .max_frame_size(state.frame_bytes)
        .max_message_size(state.frame_bytes)
        .on_upgrade(move |socket| connection(state, socket, identity))
        .into_response()
}

async fn write(socket: &mut WebSocket, message: Message) -> Result<(), ()> {
    timeout(WRITE_DEADLINE, socket.send(message))
        .await
        .map_err(|_| ())?
        .map_err(|_| ())
}

async fn send<A, U>(state: &Shared<A, U>, socket: &mut WebSocket, frame: &Frame) -> Result<(), ()> {
    let text = state.codec.encode(frame).map_err(|_| ())?;
    write(socket, Message::Text(text.into())).await
}

async fn receive<A, U>(state: &Shared<A, U>, socket: &mut WebSocket) -> Result<Frame, ()> {
    loop {
        match socket.recv().await.ok_or(())?.map_err(|_| ())? {
            Message::Text(text) => return state.codec.decode_text(text.as_bytes()).map_err(|_| ()),
            Message::Ping(_) | Message::Pong(_) => continue,
            Message::Close(_) | Message::Binary(_) => return Err(()),
        }
    }
}

async fn connection<A, U>(state: Shared<A, U>, mut socket: WebSocket, identity: Authentication)
where
    A: Authorizer + Send + Sync + 'static,
    U: Authenticator + Send + Sync + 'static,
{
    if send(
        &state,
        &mut socket,
        &Frame::Control(state.server.hello(now())),
    )
    .await
    .is_err()
    {
        return;
    }
    let Ok(Ok(Frame::Control(frame))) =
        timeout(HANDSHAKE_DEADLINE, receive(&state, &mut socket)).await
    else {
        return;
    };
    let id = frame.header.id.clone();
    let (context, welcome) = match state.negotiate(identity, frame) {
        Ok(result) => result,
        Err(e) => {
            let _ = send(&state, &mut socket, &reject(id, e)).await;
            return;
        }
    };
    let mut owner = Owner {
        state,
        context,
        readers: BTreeMap::new(),
        events: JoinSet::new(),
        commands: JoinSet::new(),
        tail: None,
    };
    if send(&owner.state, &mut socket, &welcome).await.is_err() {
        return;
    }
    let _ = owner.drive(&mut socket).await;
}

struct Stream<A, U> {
    _reader: Reader<A, U>,
    pull: AbortHandle,
    origin: FrameId,
}

struct Completion {
    answer: Option<Frame>,
    replay: Option<AttachmentId>,
}

struct Owner<A, U> {
    state: Shared<A, U>,
    context: ConnectionContext,
    readers: BTreeMap<AttachmentId, Stream<A, U>>,
    events: JoinSet<BatchResult>,
    commands: JoinSet<Completion>,
    tail: Option<oneshot::Receiver<()>>,
}

impl<A, U> Drop for Owner<A, U> {
    fn drop(&mut self) {
        self.state.server.release_connection(self.context.id())
    }
}

impl<A, U> Owner<A, U>
where
    A: Authorizer + Send + Sync + 'static,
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
                            if self.readers.get(&id).is_some_and(|s|s.pull.id()==task) {
                                self.emit(socket,id,pulled,batch).await?;
                            }
                        }
                    }
                },
                _=timer.tick()=>{},
            }
        }
    }

    fn enqueue(&mut self, frame: Frame) -> Option<Frame> {
        let id = frame.id().clone();
        let urgent = matches!(
            &frame,
            Frame::Control(_)
                | Frame::Request(Envelope {
                    message: Request::Cancel(_),
                    ..
                })
        );
        let max = if urgent {
            REQUEST_SLOTS + CONTROL_RESERVE
        } else {
            REQUEST_SLOTS
        };
        if self.commands.len() >= max {
            return Some(reject(
                id,
                failure(Code::ResourceExhausted, "request window full"),
            ));
        }
        let (tx, rx) = oneshot::channel();
        let before = self.tail.replace(rx);
        let state = Arc::clone(&self.state);
        let context = self.context.clone();
        self.commands.spawn(async move {
            if let Some(previous) = before {
                let _ = previous.await;
            }
            let release = AdmissionBarrier::new(move || {
                let _ = tx.send(());
            });
            let mut replay = None;
            let answer = match frame {
                Frame::Request(request) => Some(Frame::Response(
                    state
                        .server
                        .dispatch_ordered(
                            &context,
                            request,
                            &state.authorizer,
                            now(),
                            Some(release),
                        )
                        .await,
                )),
                Frame::Control(control) => {
                    let target = match &control.message {
                        Control::Replay(r) => Some(r.attachment.clone()),
                        _ => None,
                    };
                    let result = state
                        .server
                        .control(&context, control, &state.authorizer, now())
                        .await;
                    drop(release);
                    match result {
                        Ok(()) => {
                            replay = target;
                            None
                        }
                        Err(e) => Some(reject(id, e)),
                    }
                }
                Frame::Response(_) | Frame::Event(_) => Some(reject(
                    id,
                    failure(Code::ProtocolViolation, "unexpected message direction"),
                )),
            };
            Completion { answer, replay }
        });
        None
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
            stream.pull.abort();
            stream.pull = self.pull(id.clone());
            self.readers.insert(id, stream);
        }
    }

    async fn complete(&mut self, socket: &mut WebSocket, completion: Completion) -> Result<(), ()> {
        if let Some(id) = completion.replay {
            self.renew(id)
        }
        let Some(frame) = completion.answer else {
            return Ok(());
        };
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
                            pull,
                            origin: answer.header.metadata.request.clone(),
                        },
                    );
                }
                Reply::Detached(id) => {
                    if let Some(stream) = self.readers.remove(id) {
                        stream.pull.abort();
                    }
                }
                _ => {}
            }
        }
        send(&self.state, socket, &frame).await
    }

    async fn emit(
        &mut self,
        socket: &mut WebSocket,
        id: AttachmentId,
        pulled: tokio::time::Instant,
        batch: Result<Vec<Envelope<Event>>, ProtocolError>,
    ) -> Result<(), ()> {
        let events = match batch {
            Ok(batch) if batch.is_empty() => {
                self.readers.remove(&id);
                return Ok(());
            }
            Ok(batch) => batch,
            Err(e) => {
                let stream = self.readers.remove(&id).ok_or(())?;
                return send(&self.state, socket, &reject(stream.origin, e)).await;
            }
        };
        for event in events {
            // A stalled writer discards the unread suffix and reauthorizes
            // from the emitted watermark. Queuing does not count as an ACK.
            if pulled.elapsed() >= Duration::from_secs(1) {
                break;
            }
            self.context.check_live(now()).map_err(|_| ())?;
            self.state
                .server
                .attachment(&self.context, &id)
                .map_err(|_| ())?;
            let position = event.header.metadata.position.clone();
            send(&self.state, socket, &Frame::Event(event)).await?;
            self.state
                .server
                .record_emitted(&self.context, &id, &position)
                .map_err(|_| ())?;
        }
        self.renew(id);
        Ok(())
    }
}
