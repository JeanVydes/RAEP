//! Delivery, admission and fanout measurements.
//!
//! These measure protocol mechanisms, not inference. Every workload is
//! parameterized so a regression can be compared like for like.

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion};
use raep_client::StreamTracker;
use raep_core::{ReplayWindow, Sequencer};
use raep_server::admission::AdmissionPipeline;
use raep_server::delivery::SessionDelivery;
use raep_types::{Envelope, FrameType, StandardFrameType};
use serde_json::json;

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

criterion_group!(
    benches,
    sequencing,
    publication,
    replay,
    admission,
    client_delivery
);
criterion_main!(benches);
