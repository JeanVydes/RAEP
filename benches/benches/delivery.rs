//! RAEP typed protocol microbenchmarks and real, bounded loopback workloads.
//! See benches/README.md for measured boundaries, units and exclusions.

use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use raep_client::{Delivery, StreamTracker};
use raep_conformance::reference_runtime::{operations, ReferenceRuntime};
use raep_core::{OperationKey, ReplayWindow, Sequencer};
use raep_reference::*;
use raep_server::{
    admission::{AdmissionPipeline, Decision, OperationReceipt},
    delivery::SessionDelivery,
    ServerConfig, ServerError,
};
use std::hint::black_box;
use std::time::Duration;

#[path = "delivery/journal.rs"]
mod journal;
#[path = "delivery/loopback.rs"]
mod loopback;
#[path = "delivery/supplement.rs"]
mod supplement;

#[path = "../../raep-conformance/tests/support/auth.rs"]
mod auth;
#[path = "../../raep-conformance/tests/support/carrier.rs"]
mod carrier;

// Criterion closures do not propagate errors. Fail the process rather than
// silently time a rejected call, closed connection or truncated workload.
#[track_caller]
fn measured<T, E: std::fmt::Debug>(result: Result<T, E>) -> T {
    match result {
        Ok(value) => value,
        Err(error) => {
            eprintln!(
                "invalid benchmark sample at {}: {error:?}",
                std::panic::Location::caller()
            );
            std::process::exit(1);
        }
    }
}

fn runtime() -> tokio::runtime::Runtime {
    measured(
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_all()
            .build(),
    )
}

fn notification(session: &SessionId) -> Event {
    Event::Extension(ExtensionEvent {
        name: measured(ExtensionName::new("bench.progress")),
        resource: ResourceRef::Session(session.clone()),
        payload: serde_json::json!({"bytes": 4096}),
    })
}

fn event(session: &SessionId, stream: &StreamId, n: u64) -> Envelope<Event> {
    Envelope::new(
        FrameId::generate(),
        1,
        EventPosition {
            session: session.clone(),
            position: StreamPosition {
                stream: stream.clone(),
                sequence: measured(Sequence::new(n).ok_or("zero sequence")),
            },
            request: None,
        },
        notification(session),
    )
}

fn codec(c: &mut Criterion) {
    let session = SessionId::generate();
    let stream = StreamId::generate();
    let frames: Vec<_> = (1..=5000)
        .map(|n| Frame::Event(event(&session, &stream, n)))
        .collect();
    let encoded: Vec<_> = frames
        .iter()
        .map(|frame| measured(serde_json::to_vec(frame)))
        .collect();
    let mut group = c.benchmark_group("v2/codec");
    group.throughput(Throughput::Bytes(
        encoded.iter().map(|v| v.len() as u64).sum(),
    ));
    group.bench_function("encode_5000", |b| {
        b.iter(|| {
            for frame in &frames {
                black_box(measured(serde_json::to_vec(black_box(frame))));
            }
        })
    });
    group.bench_function("decode_5000", |b| {
        b.iter(|| {
            for bytes in &encoded {
                black_box(measured(serde_json::from_slice::<Frame>(black_box(bytes))));
            }
        })
    });
}

fn validation(c: &mut Criterion) {
    let registry = measured(operations::registry(ReferenceRuntime::new()));
    let id = OperationContractId {
        name: measured(ExtensionName::new("demo.distance")),
        version: measured(ContractVersion::new("1")),
    };
    let valid = serde_json::json!({"centimetres": 12300});
    let invalid = serde_json::json!({"centimetres": "12300"});
    measured(registry.validate_output(&id, &valid));
    assert!(registry.validate_output(&id, &invalid).is_err());
    for (case, value) in [("valid", valid), ("invalid", invalid)] {
        c.bench_function(&format!("v2/validation/{case}"), |b| {
            b.iter(|| {
                black_box(
                    registry
                        .validate_output(black_box(&id), black_box(&value))
                        .is_ok(),
                )
            })
        });
    }
}

fn sequencing(c: &mut Criterion) {
    let mut group = c.benchmark_group("v2/sequencing");
    for count in [1000, 10_000, 100_000] {
        group.throughput(Throughput::Elements(count));
        group.bench_function(count.to_string(), |b| {
            b.iter(|| {
                let mut sequencer = Sequencer::default();
                for _ in 0..count {
                    black_box(measured(sequencer.allocate()));
                }
            })
        });
    }
}

fn publication(c: &mut Criterion) {
    let mut group = c.benchmark_group("v2/publication");
    let session = SessionId::generate();
    let stream = StreamId::generate();
    let config = ServerConfig::default();
    let message = notification(&session);
    for count in [100, 1000, 10_000] {
        group.throughput(Throughput::Elements(count));
        group.bench_function(count.to_string(), |b| {
            b.iter(|| {
                let mut delivery = measured(SessionDelivery::<ReferenceDomain>::new(
                    session.clone(),
                    stream.clone(),
                    &config,
                    0,
                ));
                for _ in 0..count {
                    let frame = measured(delivery.prepare(message.clone(), None, 1));
                    measured(delivery.publish(frame));
                }
                assert_eq!(delivery.high_water(), count);
            })
        });
    }
}

fn replay(c: &mut Criterion) {
    let mut group = c.benchmark_group("v2/replay");
    let session = SessionId::generate();
    let stream = StreamId::generate();
    for size in [100, 1000, 10_000] {
        let mut retention = measured(ReplayWindow::new(size));
        for n in 1..=size as u64 {
            measured(retention.append(n, event(&session, &stream, n)));
        }
        group.throughput(Throughput::Elements(size as u64));
        group.bench_function(size.to_string(), |b| {
            b.iter(|| {
                let batch = measured(retention.replay_after(black_box(0)));
                assert_eq!(batch.len(), size);
                black_box(batch)
            })
        });
    }
}

fn admission(c: &mut Criterion) {
    let key = OperationKey::new(
        Principal {
            subject: SubjectId::generate(),
            tenant: None,
        },
        ResourceRef::Session(SessionId::generate()),
        InvocationId::generate(),
    );
    let mut submit = SubmitRequest {
        attachment: AttachmentId::generate(),
        invocation: key.invocation().clone(),
        message: Message {
            id: MessageId::generate(),
            content: measured(Content::new(vec![ContentPart::Text("first".into())])),
        },
    };
    let request = Request::Submit(submit.clone());
    submit.message.content = measured(Content::new(vec![ContentPart::Text("other".into())]));
    let original = measured(OperationReceipt::<ReferenceDomain>::new(
        &request,
        key.clone(),
    ));
    let changed = measured(OperationReceipt::<ReferenceDomain>::new(
        &Request::Submit(submit),
        key.clone(),
    ));
    c.bench_function("v2/admission/canonical_receipt", |b| {
        b.iter(|| {
            measured(OperationReceipt::<ReferenceDomain>::new(
                black_box(&request),
                key.clone(),
            ))
        })
    });
    let mut pipeline = measured(AdmissionPipeline::<ReferenceDomain>::new(1024));
    let first = measured(pipeline.admit(original.clone()));
    let Decision::Execute(_, reservation) = first else {
        return measured(Err("not reserved"));
    };
    c.bench_function("v2/admission/in_flight", |b| {
        b.iter(|| {
            assert!(matches!(
                measured(pipeline.admit(black_box(original.clone()))),
                Decision::Duplicate
            ));
        })
    });
    c.bench_function("v2/admission/conflict", |b| {
        b.iter(|| {
            assert!(matches!(
                pipeline.admit(black_box(changed.clone())),
                Err(ServerError::IdempotencyConflict)
            ));
        })
    });
    let outcome = Response::Accepted(ExecutionAccepted {
        execution: ExecutionId::generate(),
    });
    measured(pipeline.settle(&reservation, outcome, 1));
    c.bench_function("v2/admission/replayed", |b| {
        b.iter(|| {
            assert!(matches!(
                measured(pipeline.admit(black_box(original.clone()))),
                Decision::Replay { .. }
            ));
        })
    });
}

fn client(c: &mut Criterion) {
    let session = SessionId::generate();
    let stream = StreamId::generate();
    let frames: Vec<_> = (1..=1000).map(|n| event(&session, &stream, n)).collect();
    let mut group = c.benchmark_group("v2/client");
    group.throughput(Throughput::Elements(1000));
    group.bench_function("accept_confirm_1000", |b| {
        b.iter(|| {
            let mut tracker = measured(StreamTracker::new(None, 2048));
            let generation = tracker.generation();
            for envelope in &frames {
                let n = envelope.header.metadata.position.sequence.get();
                assert_eq!(
                    measured(tracker.accept(black_box(envelope), generation)),
                    Delivery::Deliver { sequence: n }
                );
                measured(tracker.confirm(n));
            }
            assert_eq!(tracker.confirmed_cursor(), 1000);
        })
    });
}

criterion_group! {
    name = benches;
    config = Criterion::default().sample_size(10).warm_up_time(Duration::from_millis(250)).measurement_time(Duration::from_secs(2));
    targets = codec, validation, sequencing, publication, replay, admission, client, journal::workloads, loopback::workloads, supplement::workloads
}
criterion_main!(benches);
