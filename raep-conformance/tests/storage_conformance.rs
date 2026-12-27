#![cfg(test)]
use futures_lite::future::block_on;
use raep_conformance::storage::run_storage_conformance;
use raep_memory::MemoryJournal;
use raep_reference::*;
use std::num::NonZeroUsize;

#[test]
fn reference_port_satisfies_observable_durable_journal_contract() {
    let journal = MemoryJournal::<ReferenceDomain>::with_limits(
        NonZeroUsize::new(16).unwrap(),
        NonZeroUsize::new(16).unwrap(),
    );
    block_on(run_storage_conformance(&journal, "memory-reference"))
        .expect("reference implementation satisfies the reusable suite");
}

mod support;

#[test]
fn file_fixture_satisfies_the_same_journal_contract_across_snapshot_reopens() {
    let directory = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("journal-conformance-{}", std::process::id()));
    std::fs::create_dir_all(directory.parent().unwrap()).unwrap();
    std::fs::create_dir(&directory).unwrap();
    let path = directory.join("snapshot.json");
    let journal = support::DurableFixture::open(&path).unwrap();
    assert_eq!(journal.lease_deadline_ms("unowned").unwrap(), None);
    assert_eq!(
        journal.inspect("unowned").unwrap(),
        (0, raep_ports::PendingWork::default())
    );
    let result = block_on(run_storage_conformance(&journal, "file-fixture"));
    drop(journal);
    std::fs::remove_file(path).unwrap();
    std::fs::remove_dir(directory).unwrap();
    result.expect("file fixture satisfies the reusable suite");
}

#[test]
fn persistent_journal_satisfies_the_same_durable_journal_contract() {
    let directory = std::path::Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("persistent-conformance-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    std::fs::create_dir_all(&directory).unwrap();
    let journal = raep_memory::PersistentJournal::<ReferenceDomain>::open(
        &directory,
        NonZeroUsize::new(16).unwrap(),
        NonZeroUsize::new(16).unwrap(),
    )
    .unwrap();
    let result = block_on(run_storage_conformance(&journal, "persistent-journal"));
    drop(journal);
    let _ = std::fs::remove_dir_all(&directory);
    result.expect("persistent journal satisfies the reusable suite");
}
