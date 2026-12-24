//! Consumer and carrier codec workloads: no live host, socket or model.
use super::*;
use raep_client::{Carrier, Client, ClientError, Processed};
use raep_reference::MessageAssembler;
use std::{collections::VecDeque, num::NonZeroUsize};

pub(super) fn workloads(c: &mut Criterion) {
    assembly(c);
    pressure(c);
    framing(c);
}

// Processed is created only by the public Client; feed the client once,
// outside timed iterations, with the exact attachment and ordered events.
struct Input(VecDeque<Frame>);
impl Carrier<ReferenceDomain> for Input {
    type Error = std::io::Error;
    async fn send(&mut self, _: Frame) -> Result<(), Self::Error> {
        Ok(())
    }
    async fn recv(&mut self) -> Result<Option<Frame>, Self::Error> {
        Ok(self.0.pop_front())
    }
    async fn shutdown(&mut self) -> Result<(), Self::Error> {
        Ok(())
    }
}

async fn prepare(
    binding: &Attachment,
    parts: Vec<MessageEvent>,
    execution: &ExecutionId,
) -> Vec<Processed<ReferenceDomain>> {
    let request = Envelope::new(
        FrameId::generate(),
        1,
        (),
        Request::Attach(AttachRequest {
            target: SessionTarget::Existing(binding.session.clone()),
            access: AttachAccess::Observe,
            invocation: InvocationId::generate(),
            after: None,
        }),
    );
    let control = |body: Control| Frame::Control(Envelope::new(FrameId::generate(), 1, (), body));
    let mut input = VecDeque::from([
        control(Control::Hello(Hello {
            server_version: "fixture".into(),
            domain: measured(ReferenceDomain::identity()),
            capabilities: vec![],
            limits: HelloLimits {
                max_frame_bytes: 65536,
                replay_buffer_events: 2048,
            },
        })),
        control(Control::Welcome(Welcome {
            connection: ConnectionId::generate(),
            domain: measured(ReferenceDomain::identity()),
            capabilities: CapabilitySet::new(),
        })),
        Frame::Response(Envelope::new(
            FrameId::generate(),
            1,
            Correlation {
                request: request.header.id.clone(),
            },
            Response::Attached(binding.clone()),
        )),
    ]);
    for (n, value) in (1u64..).zip(parts) {
        let mut envelope = event(&binding.session, &binding.stream, n);
        envelope.message = Event::Message(Observed {
            execution: execution.clone(),
            value,
        });
        input.push_back(Frame::Event(envelope));
    }
    let mut client = measured(
        Client::connect(
            Input(input),
            Negotiate {
                client: ClientId::generate(),
                domain: measured(ReferenceDomain::identity()),
                capabilities: vec![],
            },
            2048,
        )
        .await,
    );
    measured(client.send(request).await);
    measured(measured(client.receive().await).ok_or("missing attachment"));
    assert_eq!(client.attachment(), Some(binding));
    let mut items = Vec::new();
    while let Some(next) = measured(client.receive().await) {
        measured(client.confirm_processed(&next));
        items.push(next);
    }
    items
}

fn assembly(c: &mut Criterion) {
    let rt = runtime();
    let mut group = c.benchmark_group("v2/supplement/assembly");
    for count in [16u64, 1024] {
        let binding = Attachment {
            session: SessionId::generate(),
            stream: StreamId::generate(),
            mode: AttachMode::Observer,
            attachment: AttachmentId::generate(),
            high_water: None,
        };
        let execution = ExecutionId::generate();
        let id = MessageId::generate();
        let mut parts = vec![
            MessageEvent::Opened(id.clone()),
            MessageEvent::PartAdded(PartAdded {
                message: id.clone(),
                index: 0,
                part: ContentPart::Text("é".into()),
            }),
        ];
        let mut text = String::from("é");
        let chunk = "é".repeat(measured(
            8192usize
                .checked_div(measured(usize::try_from(count)))
                .ok_or("zero count"),
        ));
        for _ in 0..count {
            parts.push(MessageEvent::PartDelta(PartDelta {
                message: id.clone(),
                index: 0,
                offset: measured(u64::try_from(text.len())),
                text: chunk.clone(),
            }));
            text.push_str(&chunk);
        }
        parts.push(MessageEvent::Closed(id.clone()));
        let items = rt.block_on(prepare(&binding, parts, &execution));
        let bytes = measured(NonZeroUsize::new(32768).ok_or("zero budget"));
        let assemble = || {
            let mut assembler = MessageAssembler::new(&binding, None, NonZeroUsize::MIN, bytes);
            let (close, body) = measured(
                black_box(items.as_slice())
                    .split_last()
                    .ok_or("empty message"),
            );
            for item in body {
                assert!(measured(assembler.apply(item)).is_none());
            }
            measured(measured(assembler.apply(close)).ok_or("missing close"))
        };
        let sample = assemble();
        assert_eq!(sample.execution, execution);
        assert_eq!(sample.value.id, id);
        assert_eq!(text.len(), 16386);
        assert_eq!(sample.value.content.as_slice(), &[ContentPart::Text(text)]);
        group.throughput(Throughput::Bytes(16386));
        group.bench_function(format!("utf8_{count}_deltas"), |b| b.iter(assemble));
    }
}

// Sustain a full receive window. Every refused event must be accepted at
// the same sequence after one confirmation; eventually drain the full tail.
fn pressure(c: &mut Criterion) {
    let session = SessionId::generate();
    let stream = StreamId::generate();
    let frames: Vec<_> = (1..=1024).map(|n| event(&session, &stream, n)).collect();
    let mut group = c.benchmark_group("v2/supplement/backpressure");
    group.throughput(Throughput::Elements(1024));
    for capacity in [1usize, 64] {
        group.bench_function(format!("window_{capacity}"), |b| {
            b.iter(|| {
                let mut tracker = measured(StreamTracker::new(None, capacity));
                let generation = tracker.generation();
                let mut confirmations = 1..=1024u64;
                for (index, envelope) in black_box(&frames).iter().enumerate() {
                    if index >= capacity {
                        assert!(matches!(
                            tracker.accept(envelope, generation),
                            Err(ClientError::ConfirmationBackpressure)
                        ));
                        measured(
                            tracker
                                .confirm(measured(confirmations.next().ok_or("invalid pressure"))),
                        );
                    }
                    assert_eq!(
                        measured(tracker.accept(envelope, generation)),
                        Delivery::Deliver {
                            sequence: envelope.header.metadata.position.sequence.get()
                        }
                    );
                }
                assert_eq!(tracker.pending_confirmations(), capacity);
                for n in confirmations {
                    measured(tracker.confirm(n));
                }
                assert_eq!(tracker.confirmed_cursor(), 1024);
            })
        });
    }
}

// Codec round trips, not the WebSocket protocol's binary frame headers,
// HTTP chunking, request handling, TCP or TLS.
fn framing(c: &mut Criterion) {
    use raep_transport::{SseCodec, SseRecord, WebSocketCodec};
    let item = event(&SessionId::generate(), &StreamId::generate(), 1);
    let frame = Frame::Event(item.clone());
    let ws = WebSocketCodec::new(65536);
    let sse = SseCodec::with_limit(65536);
    let mut group = c.benchmark_group("v2/supplement/framing");
    group.throughput(Throughput::Elements(1));
    group.bench_function("ws_text_roundtrip", |b| {
        b.iter(|| {
            let text = measured(ws.encode(black_box(&frame)));
            assert_eq!(measured(ws.decode_text(text.as_bytes())), frame);
        })
    });
    group.bench_function("sse_record_roundtrip", |b| {
        b.iter(|| {
            let record = measured(sse.encode(black_box(&item)));
            let parsed = measured(sse.parse_record(&record));
            let fields = measured(match &parsed {
                SseRecord::Event(fields) => Ok(fields),
                _ => Err("missing SSE event"),
            });
            assert_eq!(measured(sse.decode(fields)), item);
        })
    });
}
