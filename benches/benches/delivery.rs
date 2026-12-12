//! Delivery, admission and fanout measurements.
//!
//! These measure protocol mechanisms, not inference. Every workload is
//! parameterized so a regression can be compared like for like.

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion};
use raep_client::StreamTracker;
use raep_core::{ReplayWindow, Sequencer};
use raep_ports::{JournalEntry, JournalStore, OwnershipPort};
use raep_server::admission::AdmissionPipeline;
use raep_server::delivery::SessionDelivery;
use raep_server::persistence::DurableJournalAdapter;
use raep_server::{CarrierProtocolServer, ProtocolServer, ServerConfig};
use raep_sqlite::{SqliteLimits, SqliteStore};
use raep_types::{Envelope, FrameType, StandardFrameType};
use serde_json::json;
use std::{future::Future, path::PathBuf, sync::Arc, task::Poll, time::Duration};
use tokio::sync::{oneshot, Mutex};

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

fn durable_frame(session: &str, sequence: u64) -> serde_json::Value {
    let mut event = frame(Some(sequence));
    event.session_id = session.to_owned();
    serde_json::to_value(event).expect("frame encodes")
}

async fn replay_journal(store: Arc<Mutex<SqliteStore>>, session: &'static str) -> (usize, usize) {
    let mut cursor = 0;
    let mut events = 0;
    let mut pages = 0;
    loop {
        let page = store
            .lock()
            .await
            .read_after(session, cursor, 256, 4 * 1024 * 1024)
            .await
            .expect("bounded durable page");
        pages += 1;
        let Some(last) = page.entries.last() else {
            break;
        };
        events += page.entries.len();
        cursor = last.sequence;
    }
    (events, pages)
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
            waiting.await.expect("observer receives the publication")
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
        .expect("integrated durable publication");
    let expected = cursor.checked_add(1).expect("sequence in range");
    assert_eq!(published.seq, Some(expected));
    let mut delivered = 0usize;
    while let Some(result) = tasks.join_next().await {
        delivered += result.expect("observer task").len();
    }
    (delivered, observers)
}

fn durable_journal_delivery(criterion: &mut Criterion) {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../target/criterion");
    std::fs::create_dir_all(&root).expect("criterion output directory");
    let database = root.join("raep-durable-delivery.sqlite");
    for suffix in ["", "-wal", "-shm"] {
        let mut path = database.as_os_str().to_owned();
        path.push(suffix);
        let _ = std::fs::remove_file(PathBuf::from(path));
    }

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("benchmark runtime");
    let store = runtime.block_on(async {
        let mut store = SqliteStore::open(&database, SqliteLimits::default())
            .await
            .expect("open durable benchmark database");
        let lease = store
            .acquire("replay-5000", "raep-bench", 3_600_000)
            .await
            .expect("replay lease");
        for start in (1..=5_000u64).step_by(1_000) {
            let entries: Vec<_> = (start..start + 1_000)
                .map(|sequence| JournalEntry {
                    session: "replay-5000".to_owned(),
                    sequence,
                    envelope: durable_frame("replay-5000", sequence),
                    operation_principal: None,
                })
                .collect();
            store
                .append(&entries, lease.fencing_token)
                .await
                .expect("seed durable replay");
        }
        Arc::new(Mutex::new(store))
    });
    let (live_server, live_handles) = runtime.block_on(async {
        let journal = SqliteStore::open(&database, SqliteLimits::default())
            .await
            .expect("open integrated journal handle");
        let ownership = SqliteStore::open(&database, SqliteLimits::default())
            .await
            .expect("open integrated ownership handle");
        let adapter = DurableJournalAdapter::new(
            Arc::new(Mutex::new(journal)),
            Arc::new(Mutex::new(ownership)),
            "raep-bench-live",
            3_600_000,
        )
        .expect("durable adapter configuration");
        let server = ProtocolServer::without_runtime(ServerConfig::default())
            .expect("protocol server")
            .with_durable_journal(Arc::new(adapter));
        let mut handles = Vec::new();
        for observers in [1usize, 4, 16] {
            let session_id = format!("live-{observers}");
            server
                .session(&session_id)
                .expect("create live benchmark session");
            let handle = server
                .open_session(&session_id)
                .await
                .expect("recover production server session");
            handles.push((session_id, handle));
        }
        (server, handles)
    });

    let mut group = criterion.benchmark_group("durable_journal_delivery");
    group.sample_size(10);
    group.warm_up_time(Duration::from_millis(100));
    group.measurement_time(Duration::from_secs(1));
    let serialization_values: Vec<_> = (1..=5_000u64)
        .map(|sequence| durable_frame("serialization-5000", sequence))
        .collect();
    let serialization_bytes: Vec<_> = serialization_values
        .iter()
        .map(|value| serde_json::to_vec(value).expect("serialize wire event"))
        .collect();
    group.bench_function("serialization/encode_5000", |bencher| {
        bencher.iter(|| {
            let total_bytes = serialization_values
                .iter()
                .map(|value| serde_json::to_vec(value).expect("encode event").len())
                .sum::<usize>();
            black_box(total_bytes)
        });
    });
    group.bench_function("serialization/decode_5000", |bencher| {
        bencher.iter(|| {
            let decoded = serialization_bytes
                .iter()
                .map(|encoded| {
                    serde_json::from_slice::<serde_json::Value>(encoded).expect("decode event")
                })
                .collect::<Vec<_>>();
            black_box(decoded.len())
        });
    });
    for observers in [1usize, 4, 16] {
        let store = Arc::clone(&store);
        group.bench_function(
            format!("cold_replay_5000/observers_{observers}"),
            |bencher| {
                let mut totals = (0usize, 0usize);
                bencher.iter(|| {
                    let counts = runtime.block_on(async {
                        let mut tasks = tokio::task::JoinSet::new();
                        for _ in 0..observers {
                            let store = Arc::clone(&store);
                            tasks.spawn(async move { replay_journal(store, "replay-5000").await });
                        }
                        let mut rows = 0usize;
                        let mut pages = 0usize;
                        while let Some(result) = tasks.join_next().await {
                            let (read_rows, read_pages) = result.expect("observer task");
                            rows += read_rows;
                            pages += read_pages;
                        }
                        (rows, pages)
                    });
                    totals.0 += counts.0;
                    totals.1 += counts.1;
                    black_box(counts)
                });
                eprintln!(
                    "cold replay observers={observers}: measured rows={}, page reads={}",
                    totals.0, totals.1
                );
            },
        );
    }

    for session_count in [1usize, 8, 32] {
        for observers in [1usize, 4, 16] {
            let store = Arc::clone(&store);
            let sessions: Vec<_> = (0..session_count)
                .map(|index| format!("mixed-{session_count}-{observers}-{index}"))
                .collect();
            let tokens = runtime.block_on(async {
                let mut journal = store.lock().await;
                let mut tokens = Vec::with_capacity(sessions.len());
                for session in &sessions {
                    tokens.push(
                        journal
                            .acquire(session, "raep-bench", 3_600_000)
                            .await
                            .expect("mixed workload lease")
                            .fencing_token,
                    );
                }
                tokens
            });
            let mut sequences = vec![0u64; session_count];
            let mut observer_cursors = vec![[0u64; 2]; observers];
            group.bench_function(
                format!("mixed_4_writes/sessions_{session_count}/observers_{observers}"),
                |bencher| {
                    let mut totals = (0usize, 0usize, 0usize);
                    bencher.iter(|| {
                        let counts = runtime.block_on(async {
                            let mut journal = store.lock().await;
                            for operation in 0..4usize {
                                let session_index = if session_count == 1 || operation % 2 == 0 {
                                    0
                                } else {
                                    1 + operation % (session_count - 1)
                                };
                                sequences[session_index] += 1;
                                let sequence = sequences[session_index];
                                let entry = JournalEntry {
                                    session: sessions[session_index].clone(),
                                    sequence,
                                    envelope: durable_frame(&sessions[session_index], sequence),
                                    operation_principal: None,
                                };
                                journal
                                    .append(&[entry], tokens[session_index])
                                    .await
                                    .expect("durable mixed-rate append");
                            }
                            drop(journal);
                            let mut rows = 0usize;
                            let mut pages = 0usize;
                            for (observer, cursors) in observer_cursors.iter_mut().enumerate() {
                                let second_session = if session_count == 1 {
                                    0
                                } else {
                                    1 + observer % (session_count - 1)
                                };
                                for (slot, session_index) in
                                    [0, second_session].into_iter().enumerate()
                                {
                                    if slot == 1 && session_index == 0 {
                                        continue;
                                    }
                                    let page = store
                                        .lock()
                                        .await
                                        .read_after(
                                            &sessions[session_index],
                                            cursors[slot],
                                            64,
                                            4 * 1024 * 1024,
                                        )
                                        .await
                                        .expect("observer reads bounded journal page");
                                    pages += 1;
                                    rows += page.entries.len();
                                    if let Some(last) = page.entries.last() {
                                        cursors[slot] = last.sequence;
                                    }
                                }
                            }
                            (4usize, rows, pages)
                        });
                        totals.0 += counts.0;
                        totals.1 += counts.1;
                        totals.2 += counts.2;
                        black_box(counts)
                    });
                    eprintln!(
                        "mixed sessions={session_count} observers={observers}: durable writes={}, measured rows={}, page reads={}",
                        totals.0,
                        totals.1,
                        totals.2
                    );
                },
            );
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
                    "integrated live observers={observers}: observer deliveries in sample={deliveries}"
                );
            },
        );
    }
    group.finish();
    drop(live_handles);
    drop(live_server);
    runtime.block_on(async {
        Arc::try_unwrap(store)
            .expect("all benchmark tasks completed")
            .into_inner()
            .close()
            .await
            .expect("close benchmark database");
    });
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
