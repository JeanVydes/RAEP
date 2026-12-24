//! Protocol journal contract measured on the in-memory reference adapter only.
//! Recovery includes the adapter's byte accounting; no filesystem latency.
use super::{event, measured, runtime};
use criterion::{Criterion, Throughput};
use raep_memory::MemoryJournal;
use raep_ports::{DurableSessionJournal, JournalEntry};
use raep_reference::{Domain, ReferenceDomain, SessionId, StreamId};
use std::hint::black_box;
use std::num::NonZeroUsize;
use std::sync::Arc;

const MAX_BYTES: usize = 8 * 1024 * 1024;

struct Writer {
    journal: Arc<MemoryJournal<ReferenceDomain>>,
    session: SessionId,
    stream: StreamId,
    token: u64,
    high: u64,
}

impl Writer {
    async fn seeded(journal: Arc<MemoryJournal<ReferenceDomain>>, size: u64) -> Self {
        let session = SessionId::generate();
        let token = measured(
            journal
                .acquire(session.as_str(), "bench-owner", 3_600_000)
                .await,
        )
        .fencing_token;
        let stream = measured(
            journal
                .recover(session.as_str(), 1, MAX_BYTES, 1, token)
                .await,
        )
        .stream;
        let mut writer = Self {
            journal,
            session,
            stream,
            token,
            high: 0,
        };
        for _ in 0..size {
            writer.append().await;
        }
        writer
    }

    async fn append(&mut self) {
        let n = measured(self.high.checked_add(1).ok_or("sequence overflow"));
        let entry = JournalEntry {
            domain: measured(ReferenceDomain::identity()),
            envelope: event(&self.session, &self.stream, n),
            operation: None,
            cursor: None,
        };
        measured(self.journal.append(entry, self.token).await);
        self.high = n;
    }

    async fn tail(&self, count: usize) {
        let result = measured(
            self.journal
                .recover(self.session.as_str(), count, MAX_BYTES, 1, self.token)
                .await,
        );
        assert_eq!(result.high_water, self.high);
        assert_eq!(result.stream, self.stream);
        assert_eq!(result.entries.len(), count);
        black_box(result);
    }
}

fn memory(capacity: usize) -> Arc<MemoryJournal<ReferenceDomain>> {
    Arc::new(MemoryJournal::<ReferenceDomain>::with_capacity(measured(
        NonZeroUsize::new(capacity).ok_or("invalid capacity"),
    )))
}

fn recovery(c: &mut Criterion) {
    let rt = runtime();
    let seed = Arc::new(rt.block_on(Writer::seeded(memory(5000), 5000)));
    let mut group = c.benchmark_group("v2/memory_journal/recover_5000");
    for readers in [1u64, 4, 16] {
        group.throughput(Throughput::Elements(measured(
            readers.checked_mul(5000).ok_or("row count overflow"),
        )));
        group.bench_function(format!("{readers}_readers"), |b| {
            b.iter(|| {
                rt.block_on(async {
                    let mut tasks = tokio::task::JoinSet::new();
                    for _ in 0..readers {
                        let seed = seed.clone();
                        tasks.spawn(async move {
                            seed.tail(5000).await;
                        });
                    }
                    while let Some(done) = tasks.join_next().await {
                        measured(done);
                    }
                })
            })
        });
    }
}

// Keep the number of returned rows constant per reader from warm-up onward.
// Alternate writes between session zero and the other sessions in rotation.
async fn mixed(writers: &mut [Writer], readers: usize, cold: &mut usize) {
    let (hot, others) = measured(writers.split_first_mut().ok_or("empty workload"));
    for _ in 0..2 {
        hot.append().await;
        if others.is_empty() {
            hot.append().await;
        } else {
            measured(others.get_mut(*cold).ok_or("invalid cold cursor"))
                .append()
                .await;
            let next = measured(cold.checked_add(1).ok_or("cold cursor overflow"));
            *cold = if next == others.len() { 0 } else { next };
        }
    }
    for reader in writers.iter().cycle().take(readers) {
        reader.tail(256).await;
    }
}

pub(super) fn workloads(c: &mut Criterion) {
    recovery(c);
    let rt = runtime();
    let mut writer = rt.block_on(Writer::seeded(memory(256), 256));
    c.bench_function("v2/memory_journal/append_retained_256", |b| {
        b.iter(|| rt.block_on(writer.append()))
    });
    let mut group = c.benchmark_group("v2/memory_journal/mixed_4_writes");
    for count in [1, 8, 32] {
        for readers in [1, 4, 16] {
            let mut writers = Vec::with_capacity(count);
            let store = memory(256);
            for _ in 0..count {
                writers.push(rt.block_on(Writer::seeded(store.clone(), 256)));
            }
            let mut cold = 0;
            group.bench_function(format!("{count}_sessions/{readers}_reads"), |b| {
                b.iter(|| rt.block_on(mixed(&mut writers, readers, &mut cold)));
            });
        }
    }
}
