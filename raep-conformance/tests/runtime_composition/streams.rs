//! One attachment, message and transfer per host fixture. The host owns
//! both cursors and publication. RAEP enforces grants and replays receipts.
use super::*;
use std::sync::Mutex;

#[derive(Default)]
pub(super) struct Streams {
    input: Mutex<Stream<ContentPart>>,
    transfer: Mutex<Stream<u8>>,
}

#[derive(Debug, PartialEq)]
enum Stream<T> {
    Open(Vec<T>),
    Finished(Vec<T>),
    Aborted,
}

impl<T> Default for Stream<T> {
    fn default() -> Self {
        Self::Open(Vec::new())
    }
}

impl<T> Stream<T> {
    fn at(&mut self, position: u64) -> Result<&mut Vec<T>, RuntimeError> {
        match self {
            Self::Open(items) if u64::try_from(items.len()) == Ok(position) => Ok(items),
            _ => Err(RuntimeError::Conflict {
                reason: "unexpected position or closed stream".into(),
            }),
        }
    }
}

impl StreamingInput<ReferenceDomain> for Providers {
    fn append<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        r: &'a StreamInputRequest,
    ) -> RuntimeFuture<'a, MessageId> {
        Box::pin(async move {
            assert!(ctx
                .negotiated()
                .contains(StandardCapability::StreamingInput));
            assert_eq!(ctx.invocation(), &r.invocation);
            self.inputs.fetch_add(1, Ordering::SeqCst);
            let mut stream = self.streams.input.lock().unwrap();
            let parts = stream.at(u64::from(r.index))?;
            match &r.chunk {
                InputChunk::Part(part) => parts.push(part.clone()),
                InputChunk::Finish => *stream = Stream::Finished(std::mem::take(parts)),
                InputChunk::Abort => *stream = Stream::Aborted,
            }
            Ok(r.message.clone())
        })
    }
}

impl ContentTransfer<ReferenceDomain> for Providers {
    fn transfer<'a>(
        &'a self,
        ctx: &'a InvocationContext<ReferenceResource>,
        r: &'a TransferRequest,
    ) -> RuntimeFuture<'a, ResourceId> {
        Box::pin(async move {
            assert!(ctx
                .negotiated()
                .contains(StandardCapability::ContentTransfer));
            assert_eq!(ctx.invocation(), &r.invocation);
            assert_eq!(ctx.key().resource(), &r.resource);
            self.transfers.fetch_add(1, Ordering::SeqCst);
            let mut stream = self.streams.transfer.lock().unwrap();
            let bytes = stream.at(r.offset)?;
            match &r.chunk {
                TransferChunk::Data(data) => bytes.extend_from_slice(data.as_slice()),
                TransferChunk::Finish => *stream = Stream::Finished(std::mem::take(bytes)),
                TransferChunk::Abort => *stream = Stream::Aborted,
            }
            Ok(ResourceId::new("blob").unwrap())
        })
    }
}

async fn fixture() -> (Arc<Providers>, Peer, Attachment) {
    let providers = Arc::new(Providers::default());
    let host = ReferenceRuntime::new()
        .binding()
        .with_streaming_input(providers.clone())
        .with_content_transfer(providers.clone());
    let (mut peer, binding) = Peer::attach(host, offered()).await;
    grant(&mut peer, &binding);
    (providers, peer, binding)
}

async fn conflict(peer: &Peer, request: Request) {
    let response = peer.send(request).await;
    assert!(
        matches!(&response, Response::Rejected(error) if error.code == ErrorCode::Standard(StandardErrorCode::Conflict)),
        "{response:?}"
    );
}

#[tokio::test]
async fn host_advances_input_by_parts_until_explicit_finish_or_abort() {
    for abort in [false, true] {
        let (host, peer, binding) = fixture().await;
        let message = MessageId::generate();
        let request = |index, chunk| {
            Request::StreamInput(StreamInputRequest {
                attachment: binding.attachment.clone(),
                invocation: InvocationId::generate(),
                message: message.clone(),
                index,
                chunk,
            })
        };
        let expected = Response::InputReceived(message.clone());
        let first = ContentPart::Text("café".into());
        let second = ContentPart::Text("☕".into());
        let start = request(0, InputChunk::Part(first.clone()));
        assert_eq!(peer.send(start.clone()).await, expected);
        conflict(&peer, request(2, InputChunk::Finish)).await;
        conflict(&peer, request(0, InputChunk::Part(second.clone()))).await;
        assert_eq!(
            peer.send(request(1, InputChunk::Part(second.clone())))
                .await,
            expected
        );
        let parts = vec![first, second];
        assert_eq!(
            *host.streams.input.lock().unwrap(),
            Stream::Open(parts.clone())
        );
        let end = request(
            2,
            if abort {
                InputChunk::Abort
            } else {
                InputChunk::Finish
            },
        );
        assert_eq!(peer.send(end.clone()).await, expected);
        assert_eq!(peer.send(end).await, expected);
        assert_eq!(peer.send(start).await, expected);
        conflict(
            &peer,
            request(2, InputChunk::Part(ContentPart::Text("late".into()))),
        )
        .await;
        conflict(&peer, request(2, InputChunk::Finish)).await;
        assert_eq!(host.inputs.load(Ordering::SeqCst), 7);
        assert_eq!(
            *host.streams.input.lock().unwrap(),
            if abort {
                Stream::Aborted
            } else {
                Stream::Finished(parts)
            }
        );
    }
}

#[tokio::test]
async fn host_advances_transfer_by_bytes_until_explicit_finish_or_abort() {
    for abort in [false, true] {
        let (host, peer, binding) = fixture().await;
        let request = |offset, chunk| {
            Request::Transfer(TransferRequest {
                attachment: binding.attachment.clone(),
                invocation: InvocationId::generate(),
                resource: ResourceRef::Session(binding.session.clone()),
                offset,
                chunk,
            })
        };
        let data = |bytes| TransferChunk::Data(BoundedBytes::new(bytes).unwrap());
        let expected = Response::Transferred(ResourceId::new("blob").unwrap());
        let start = request(0, data(vec![0, 1, 255]));
        assert_eq!(peer.send(start.clone()).await, expected);
        conflict(&peer, request(4, data(vec![9]))).await;
        conflict(&peer, request(2, data(vec![9, 10]))).await;
        assert_eq!(peer.send(request(3, data(vec![7, 8]))).await, expected);
        let bytes = vec![0, 1, 255, 7, 8];
        assert_eq!(
            *host.streams.transfer.lock().unwrap(),
            Stream::Open(bytes.clone())
        );
        let end = request(
            5,
            if abort {
                TransferChunk::Abort
            } else {
                TransferChunk::Finish
            },
        );
        assert_eq!(peer.send(end.clone()).await, expected);
        assert_eq!(peer.send(end).await, expected);
        assert_eq!(peer.send(start).await, expected);
        conflict(&peer, request(5, data(vec![42]))).await;
        conflict(&peer, request(5, TransferChunk::Finish)).await;
        assert_eq!(host.transfers.load(Ordering::SeqCst), 7);
        assert_eq!(
            *host.streams.transfer.lock().unwrap(),
            if abort {
                Stream::Aborted
            } else {
                Stream::Finished(bytes)
            }
        );
    }
}
