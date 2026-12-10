use raep_memory::{MemoryJournal, MemoryOwnership};
use raep_ports::{JournalEntry, JournalError, JournalStore, OwnershipPort};
use serde_json::json;

fn entry(session: &str, sequence: u64) -> JournalEntry {
    JournalEntry {
        session: session.to_owned(),
        sequence,
        envelope: json!({"seq": sequence}),
    }
}

fn append(
    journal: &mut MemoryJournal,
    entries: &[JournalEntry],
    token: u64,
) -> Result<(), JournalError> {
    futures_lite::future::block_on(journal.append(entries, token))
}

#[test]
fn the_journal_rejects_a_hole_in_the_stream() {
    let mut journal = MemoryJournal::with_capacity(10);
    append(&mut journal, &[entry("s", 1)], 0).unwrap();
    assert_eq!(
        append(&mut journal, &[entry("s", 3)], 0),
        Err(JournalError::NonContiguous {
            sequence: 3,
            expected: 2
        })
    );
    append(&mut journal, &[entry("s", 2)], 0).unwrap();
    assert_eq!(journal.entries("s").len(), 2);
}

#[test]
fn a_stale_owner_cannot_write() {
    let mut journal = MemoryJournal::with_capacity(10);
    append(&mut journal, &[entry("s", 1)], 7).unwrap();
    assert_eq!(
        append(&mut journal, &[entry("s", 2)], 6),
        Err(JournalError::StaleOwner { token: 6 })
    );
}

#[test]
fn reads_are_bounded_by_items_and_bytes() {
    let mut journal = MemoryJournal::with_capacity(100);
    for sequence in 1..=10 {
        append(&mut journal, &[entry("s", sequence)], 0).unwrap();
    }
    let window = futures_lite::future::block_on(journal.read_after("s", 0, 3, 4096)).unwrap();
    assert_eq!(window.entries.len(), 3);
    assert!(!window.truncated);
    let byte_bounded = futures_lite::future::block_on(journal.read_after("s", 0, 10, 10)).unwrap();
    assert!(byte_bounded.entries.len() < 10);
}

#[test]
fn retention_is_a_bound_and_truncation_is_explicit() {
    let mut journal = MemoryJournal::with_capacity(2);
    for sequence in 1..=4 {
        append(&mut journal, &[entry("s", sequence)], 0).unwrap();
    }
    let window = futures_lite::future::block_on(journal.read_after("s", 0, 10, 4096)).unwrap();
    assert_eq!(window.oldest, Some(3));
    assert_eq!(window.newest, Some(4));
    assert!(window.truncated);
}

#[test]
fn an_ownership_lease_is_fenced() {
    let mut ownership = MemoryOwnership::default();
    let first =
        futures_lite::future::block_on(ownership.acquire("session", "node-a", 100)).unwrap();
    let second =
        futures_lite::future::block_on(ownership.acquire("session", "node-b", 200)).unwrap();
    assert!(second.fencing_token > first.fencing_token);
    // Releasing with the stale token does nothing.
    futures_lite::future::block_on(ownership.release(&first)).unwrap();
    let current =
        futures_lite::future::block_on(ownership.acquire("session", "node-a", 300)).unwrap();
    assert!(current.fencing_token > second.fencing_token);
    assert!(second.is_valid_at(199));
    assert!(!second.is_valid_at(200));
}
