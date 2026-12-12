use futures_lite::future::block_on;
use raep_conformance::storage::run_storage_conformance;
use raep_memory::MemoryJournal;
use std::num::NonZeroUsize;

#[test]
fn reference_port_satisfies_observable_durable_journal_contract() {
    let journal = MemoryJournal::with_limits(
        NonZeroUsize::new(16).unwrap(),
        NonZeroUsize::new(16).unwrap(),
    );
    block_on(run_storage_conformance(&journal, "memory-reference"))
        .expect("reference implementation satisfies the reusable suite");
}
