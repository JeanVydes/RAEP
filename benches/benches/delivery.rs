//! Protocol and backend-neutral journal port measurements.
//!
//! The durable port workloads use `raep-memory` as a reproducible reference.
//! They measure RAEP's serialization, journal-call and observer behavior, not
//! an external host's storage latency.

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion};
use raep_client::StreamTracker;
use raep_core::{ReplayWindow, Sequencer};
use raep_memory::MemoryJournal;
use raep_ports::{DurableSessionJournal, JournalEntry};
use raep_server::admission::AdmissionPipeline;
use raep_server::delivery::SessionDelivery;
use raep_server::{CarrierProtocolServer, ProtocolServer, ServerConfig};
use raep_types::{Envelope, FrameType, StandardFrameType};
use serde_json::json;
use std::future::Future;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;
use tokio::sync::oneshot;

fn frame(sequence: Option<u64>) -> Envelope<serde_json::Value> {
    let mut frame = Envelope::new(
        FrameType::Standard(StandardFrameType::SessionState),
        json!({"status": "ACTIVE"}),
        0,
    );
    frame.seq = sequence;
    frame
}

fn sequencing(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("sequencing");
    for size in [1_000u64, 10_000, 100_000] {
        group.bench_with_input(BenchmarkId::from_parameter(size), &size, |bencher, size| {
            bencher.iter(|| {
                let mut sequencer = Sequencer::default();
                for _ in 0..*size {
                    black_box(sequencer.allocate().expect("in range"));
                }
            });
        });
    }
    group.finish();
}

fn publication(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("publication");
    for size in [100usize, 1_000, 10_000] {
        group.bench_with_input(BenchmarkId::from_parameter(size), &size, |bencher, size| {
            bencher.iter(|| {
                let mut delivery = SessionDelivery::new(*size, 4, 0).expect("valid");
                for _ in 0..*size {
                    black_box(
                        delivery
                            .emit("s", StandardFrameType::SessionState, json!({}), 0)
                            .expect("in range"),
                    );
                }
            });
        });
    }
    group.finish();
}

fn replay(criterion: &mut Criterion) {
    let mut group = criterion.benchmark_group("replay");
    for size in [100usize, 1_000, 10_000] {
        let mut window = ReplayWindow::new(size).expect("valid");
        for sequence in 1..=size as u64 {
            window
                .append(sequence, frame(Some(sequence)))
                .expect("contiguous");
        }
        group.bench_with_input(BenchmarkId::from_parameter(size), &size, |bencher, _| {
            bencher.iter(|| black_box(window.replay_after(0).expect("in window")));
        });
    }
    group.finish();
}

fn admission(criterion: &mut Criterion) {
    let mut pipeline = AdmissionPipeline::new(1024).expect("valid");
    let mut duplicate = frame(None);
    duplicate.session_id = "session-1".to_owned();
    let _ = pipeline
        .admit(&duplicate, "principal", "session-1")
        .expect("admitted");
    criterion.bench_function("admission/duplicate", |bencher| {
        bencher.iter(|| black_box(pipeline.admit(&duplicate, "principal", "session-1")));
    });

    let mut conflict = duplicate.clone();
    conflict.payload = json!({"status": "CLOSED"});
    criterion.bench_function("admission/conflict", |bencher| {
        bencher.iter(|| black_box(pipeline.admit(&conflict, "principal", "session-1")));
    });
}

fn client_delivery(criterion: &mut Criterion) {
    let mut tracker = StreamTracker::new(0, 2048).expect("valid");
    let mut sequence = 0u64;
    criterion.bench_function("client/deliver", |bencher| {
        bencher.iter(|| {
            sequence += 1;
            let generation = tracker.generation();
            black_box(
                tracker
                    .accept(&frame(Some(sequence)), generation)
                    .expect("contiguous"),
            );
        });
    });
}

fn journal_entry(session: &str, sequence: u64) -> JournalEntry {
    let mut envelope = frame(Some(sequence));
    envelope.session_id = session.to_owned();
    JournalEntry {
        session: session.to_owned(),
        sequence,
        envelope: serde_json::to_value(envelope).expect("frame encodes"),
        operation_principal: None,
    }
}

async fn publish_to_waiting_observers(
    handle: raep_server::SessionHandle,
    session_id: String,
    cursor: u64,
    revision: u64,
    observers: usize,
) -> (usize, usize) {
    let mut tasks = tokio::task::JoinSet::new();
    let mut ready = Vec::with_capacity(observers);
    for _ in 0..observers {
        let handle = handle.clone();
        let (ready_sender, ready_receiver) = oneshot::channel();
        ready.push(ready_receiver);
        tasks.spawn(async move {
            let mut waiting = Box::pin(handle.wait_for_events_after(cursor, 1, 4 * 1024 * 1024));
            std::future::poll_fn(|context| match waiting.as_mut().poll(context) {
                Poll::Pending => Poll::Ready(()),
                Poll::Ready(result) => panic!("observer unexpectedly found old events: {result:?}"),
            })
            .await;
            let _ = ready_sender.send(());
            waiting.await.expect("observer receives publication")
        });
    }
    for receiver in ready {
        receiver.await.expect("observer armed before publication");
    }
    let published = handle
        .publish_event(
            &session_id,
            StandardFrameType::SessionState,
            json!({"status": "ACTIVE", "revision": revision}),
            None,
            None,
            i64::try_from(revision).unwrap_or(i64::MAX),
        )
        .await
        .expect("integrated reference-port publication");
    assert_eq!(published.seq, Some(cursor + 1));
    let mut delivered = 0usize;
    while let Some(result) = tasks.join_next().await {
        delivered += result.expect("observer task").len();
    }
    (delivered, observers)
}

fn durable_journal_delivery(criterion: &mut Criterion) {
    let size = NonZeroUsize::new(20_000).expect("nonzero");
    let journal = Arc::new(MemoryJournal::with_limits(size, size));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("benchmark runtime");

    let replay_session = "replay-5000";
    let replay_token = runtime.block_on(async {
        let lease = journal
            .acquire(replay_session, "benchmark-seed", 3_600_000)
            .await
            .expect("replay lease");
        for sequence in 1..=5_000u64 {
            journal
                .append(journal_entry(replay_session, sequence), lease.fencing_token)
                .await
                .expect("seed reference-port journal");
        }
        lease.fencing_token
    });

    let (live_server, live_handles) = runtime.block_on(async {
        let server = ProtocolServer::without_runtime(ServerConfig::default())
            .expect("protocol server")
            .with_durable_journal(journal.clone());
        let mut handles = Vec::new();
        for observers in [1usize, 4, 16] {
            let session_id = format!("live-{observers}");
            server.session(&session_id).expect("create live session");
            let handle = server
                .open_session(&session_id)
                .await
                .expect("recover production server session");
            handles.push((session_id, handle));
        }
        (server, handles)
    });

    let mut group = criterion.benchmark_group("durable_session_journal_reference");
    group.sample_size(10);
    group.warm_up_time(Duration::from_millis(100));
    group.measurement_time(Duration::from_secs(1));
    group.bench_function("serialization/encode_5000", |bencher| {
        bencher.iter(|| {
            let bytes = (1..=5_000u64)
                .map(|sequence| {
                    serde_json::to_vec(&journal_entry("serialization", sequence).envelope)
                        .expect("encode")
                })
                .map(|encoded| encoded.len())
                .sum::<usize>();
            black_box(bytes)
        });
    });
    group.bench_function("serialization/decode_5000", |bencher| {
        let encoded = (1..=5_000u64)
            .map(|sequence| {
                serde_json::to_vec(&journal_entry("serialization", sequence).envelope)
                    .expect("encode")
            })
            .collect::<Vec<_>>();
        bencher.iter(|| {
            let decoded = encoded
                .iter()
                .map(|bytes| serde_json::from_slice::<serde_json::Value>(bytes).expect("decode"))
                .collect::<Vec<_>>();
            black_box(decoded.len())
        });
    });
    for observers in [1usize, 4, 16] {
        let journal = journal.clone();
        group.bench_function(
            format!("cold_recovery_5000/observers_{observers}"),
            |bencher| {
                let mut measured = (0usize, 0usize);
                bencher.iter(|| {
                    let rows = runtime.block_on(async {
                        let mut tasks = tokio::task::JoinSet::new();
                        for _ in 0..observers {
                            let journal = journal.clone();
                            tasks.spawn(async move {
                                journal
                                    .recover(
                                        replay_session,
                                        5_000,
                                        8 * 1024 * 1024,
                                        20_000,
                                        replay_token,
                                    )
                                    .await
                                    .expect("bounded recovery")
                                    .entries
                                    .len()
                            });
                        }
                        let mut rows = 0;
                        while let Some(result) = tasks.join_next().await {
                            rows += result.expect("observer recovery");
                        }
                        rows
                    });
                    measured.0 += rows;
                    measured.1 += observers;
                    black_box(rows)
                });
                eprintln!(
                    "reference recovery observers={observers}: scanned rows={}, recovery calls={}",
                    measured.0, measured.1
                );
            },
        );
    }

    for session_count in [1usize, 8, 32] {
        for observers in [1usize, 4, 16] {
            let sessions = (0..session_count)
                .map(|index| format!("mixed-{session_count}-{observers}-{index}"))
                .collect::<Vec<_>>();
            let tokens = runtime.block_on(async {
                let mut tokens = Vec::with_capacity(session_count);
                for session in &sessions {
                    tokens.push(
                        journal
                            .acquire(session, "benchmark-mixed", 3_600_000)
                            .await
                            .expect("lease")
                            .fencing_token,
                    );
                }
                tokens
            });
            let mut sequences = vec![0u64; session_count];
            group.bench_function(format!("mixed_rates_4_writes/sessions_{session_count}/observers_{observers}"), |bencher| {
                let mut measured = (0usize, 0usize, 0usize);
                bencher.iter(|| {
                    let counts = runtime.block_on(async {
                        for operation in 0..4usize {
                            let session_index = if session_count == 1 || operation % 2 == 0 { 0 } else { 1 + operation % (session_count - 1) };
                            sequences[session_index] += 1;
                            journal.append(journal_entry(&sessions[session_index], sequences[session_index]), tokens[session_index]).await.expect("mixed-rate append");
                        }
                        let mut rows = 0usize;
                        for observer in 0..observers {
                            let primary = observer % session_count;
                            let recovery = journal.recover(&sessions[primary], 256, 4 * 1024 * 1024, 20_000, tokens[primary]).await.expect("observer recovery");
                            rows += recovery.entries.len();
                        }
                        (4usize, rows, observers)
                    });
                    measured.0 += counts.0;
                    measured.1 += counts.1;
                    measured.2 += counts.2;
                    black_box(counts)
                });
                eprintln!("mixed reference workload sessions={session_count} observers={observers}: writes={}, scanned rows={}, recovery calls={}", measured.0, measured.1, measured.2);
            });
        }
    }

    for (observers, (session_id, handle)) in [1usize, 4, 16].into_iter().zip(live_handles.iter()) {
        let mut revision = 0u64;
        group.bench_function(
            format!("integrated_live_wake/observers_{observers}"),
            |bencher| {
                let mut deliveries = 0usize;
                bencher.iter(|| {
                    revision += 1;
                    let counts = runtime.block_on(publish_to_waiting_observers(
                        handle.clone(),
                        session_id.clone(),
                        revision - 1,
                        revision,
                        observers,
                    ));
                    deliveries += counts.0;
                    black_box(counts)
                });
                eprintln!(
                    "integrated reference-port observers={observers}: deliveries={deliveries}"
                );
            },
        );
    }
    group.finish();
    drop(live_handles);
    drop(live_server);
}

criterion_group!(
    benches,
    sequencing,
    publication,
    replay,
    admission,
    client_delivery,
    durable_journal_delivery
);
criterion_main!(benches);
