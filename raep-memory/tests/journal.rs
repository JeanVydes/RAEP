use raep_memory::{
    Durability, MemoryJournal, MemoryJournalError, MemoryOwnership, MemoryOwnershipError,
};
use raep_ports::{JournalEntry, JournalError, JournalStore, OwnershipPort};
use serde_json::json;
use std::num::NonZeroUsize;

fn capacity(entries: usize) -> NonZeroUsize {
    NonZeroUsize::new(entries).expect("test capacity is positive")
}

fn entry(session: &str, sequence: u64) -> JournalEntry {
    JournalEntry {
        session: session.to_owned(),
        sequence,
        envelope: json!({"seq": sequence}),
        operation_principal: None,
    }
}

fn append(
    journal: &mut MemoryJournal,
    entries: &[JournalEntry],
    token: u64,
) -> Result<(), MemoryJournalError> {
    futures_lite::future::block_on(journal.append(entries, token))
}

fn owned_journal(token: u64) -> MemoryJournal {
    let mut journal = MemoryJournal::with_capacity(capacity(10));
    journal.set_owner_token("s", token).unwrap();
    journal
}

#[test]
fn the_adapter_declares_volatile_durability() {
    // A deployment must not read durable recovery out of this adapter.
    assert_eq!(MemoryJournal::DURABILITY, Durability::Volatile);
}

#[test]
fn a_first_writer_does_not_establish_ownership() {
    let mut journal = MemoryJournal::with_capacity(capacity(10));
    assert_eq!(
        append(&mut journal, &[entry("s", 1)], 7),
        Err(JournalError::StaleOwner { token: 7 }.into())
    );
    assert!(journal.entries("s").is_empty());
    assert_eq!(
        futures_lite::future::block_on(journal.high_water("s")).unwrap(),
        None
    );
}

#[test]
fn a_stale_owner_cannot_write() {
    let mut journal = owned_journal(7);
    append(&mut journal, &[entry("s", 1)], 7).unwrap();
    assert_eq!(
        append(&mut journal, &[entry("s", 2)], 6),
        Err(JournalError::StaleOwner { token: 6 }.into())
    );
    assert_eq!(journal.entries("s").len(), 1);
}

#[test]
fn an_owner_token_cannot_move_backwards() {
    let mut journal = MemoryJournal::with_capacity(capacity(10));
    journal.set_owner_token("s", 3).unwrap();
    for token in [0, 2, 3] {
        assert_eq!(
            journal.set_owner_token("s", token),
            Err(JournalError::StaleOwner { token })
        );
    }
    journal.set_owner_token("s", 4).unwrap();
    append(&mut journal, &[entry("s", 1)], 4).unwrap();
    assert_eq!(
        append(&mut journal, &[entry("s", 2)], 3),
        Err(JournalError::StaleOwner { token: 3 }.into())
    );
}

#[test]
fn the_journal_rejects_a_hole_in_the_stream() {
    let mut journal = owned_journal(1);
    append(&mut journal, &[entry("s", 1)], 1).unwrap();
    assert_eq!(
        append(&mut journal, &[entry("s", 3)], 1),
        Err(JournalError::NonContiguous {
            sequence: 3,
            expected: 2
        }
        .into())
    );
    append(&mut journal, &[entry("s", 2)], 1).unwrap();
    assert_eq!(journal.entries("s").len(), 2);
}

#[test]
fn a_failed_batch_leaves_no_partial_state_at_any_boundary() {
    for bad in 0..3usize {
        let mut journal = owned_journal(1);
        let batch = (0..3)
            .map(|index| {
                let sequence = if index == bad {
                    99
                } else {
                    u64::try_from(index).unwrap() + 1
                };
                entry("s", sequence)
            })
            .collect::<Vec<_>>();
        assert_eq!(
            append(&mut journal, &batch, 1),
            Err(JournalError::NonContiguous {
                sequence: 99,
                expected: u64::try_from(bad).unwrap() + 1,
            }
            .into()),
            "failure at batch position {bad}"
        );
        assert!(journal.entries("s").is_empty(), "position {bad}");
        assert_eq!(
            futures_lite::future::block_on(journal.high_water("s")).unwrap(),
            None,
            "position {bad}"
        );
    }
}

#[test]
fn a_batch_failing_on_a_second_session_writes_nothing() {
    let mut journal = MemoryJournal::with_capacity(capacity(10));
    journal.set_owner_token("a", 1).unwrap();
    journal.set_owner_token("b", 1).unwrap();
    let batch = [entry("a", 1), entry("b", 2)];
    assert_eq!(
        append(&mut journal, &batch, 1),
        Err(JournalError::NonContiguous {
            sequence: 2,
            expected: 1,
        }
        .into())
    );
    assert!(journal.entries("a").is_empty());
    assert!(journal.entries("b").is_empty());
}

#[test]
fn a_valid_batch_commits_every_entry() {
    let mut journal = owned_journal(1);
    let batch = [entry("s", 1), entry("s", 2), entry("s", 3)];
    append(&mut journal, &batch, 1).unwrap();
    assert_eq!(journal.entries("s"), batch);
    assert_eq!(
        futures_lite::future::block_on(journal.high_water("s")).unwrap(),
        Some(3)
    );
}

#[test]
fn reads_are_bounded_by_items_and_bytes() {
    let mut journal = MemoryJournal::with_capacity(capacity(100));
    journal.set_owner_token("s", 1).unwrap();
    for sequence in 1..=10 {
        append(&mut journal, &[entry("s", sequence)], 1).unwrap();
    }
    let window = futures_lite::future::block_on(journal.read_after("s", 0, 3, 4096)).unwrap();
    assert_eq!(window.entries.len(), 3);
    assert!(!window.truncated);
    let byte_bounded = futures_lite::future::block_on(journal.read_after("s", 0, 10, 10)).unwrap();
    assert!(byte_bounded.entries.len() < 10);
}

#[test]
fn retention_is_a_bound_and_truncation_is_explicit() {
    let mut journal = MemoryJournal::with_capacity(capacity(2));
    journal.set_owner_token("s", 1).unwrap();
    for sequence in 1..=4 {
        append(&mut journal, &[entry("s", sequence)], 1).unwrap();
    }
    let window = futures_lite::future::block_on(journal.read_after("s", 0, 10, 4096)).unwrap();
    assert_eq!(window.oldest, Some(3));
    assert_eq!(window.newest, Some(4));
    assert!(window.truncated);
}

#[test]
fn the_high_water_mark_survives_eviction() {
    let mut journal = MemoryJournal::with_capacity(capacity(2));
    journal.set_owner_token("s", 1).unwrap();
    for sequence in 1..=4 {
        append(&mut journal, &[entry("s", sequence)], 1).unwrap();
    }
    assert_eq!(journal.entries("s").len(), 2);
    assert_eq!(
        futures_lite::future::block_on(journal.high_water("s")).unwrap(),
        Some(4)
    );
    // Contiguity continues from the committed mark, not the retained window.
    append(&mut journal, &[entry("s", 5)], 1).unwrap();
    assert_eq!(
        futures_lite::future::block_on(journal.high_water("s")).unwrap(),
        Some(5)
    );
}

#[test]
fn removing_a_session_resets_its_high_water_mark_and_owner() {
    let mut journal = owned_journal(1);
    append(&mut journal, &[entry("s", 1)], 1).unwrap();
    futures_lite::future::block_on(journal.remove("s")).unwrap();
    assert!(journal.entries("s").is_empty());
    assert_eq!(
        futures_lite::future::block_on(journal.high_water("s")).unwrap(),
        None
    );
    assert_eq!(
        append(&mut journal, &[entry("s", 2)], 1),
        Err(JournalError::StaleOwner { token: 1 }.into())
    );
    journal.set_owner_token("s", 2).unwrap();
    append(&mut journal, &[entry("s", 1)], 2).unwrap();
}

#[test]
fn an_unexpired_foreign_lease_cannot_be_stolen() {
    let mut ownership = MemoryOwnership::default();
    let first =
        futures_lite::future::block_on(ownership.acquire("session", "node-a", 100)).unwrap();
    assert_eq!(first.expires_at_millis, 100);
    assert_eq!(
        futures_lite::future::block_on(ownership.acquire("session", "node-b", 100)),
        Err(MemoryOwnershipError::LeaseHeld {
            owner: "node-a".to_owned(),
            expires_at_millis: 100,
        })
    );
    // The holder may renew, and renewal is fenced with a higher token.
    let renewed =
        futures_lite::future::block_on(ownership.acquire("session", "node-a", 100)).unwrap();
    assert!(renewed.fencing_token > first.fencing_token);
}

#[test]
fn an_expired_lease_can_be_taken_over_with_a_higher_token() {
    let mut ownership = MemoryOwnership::default();
    let first =
        futures_lite::future::block_on(ownership.acquire("session", "node-a", 100)).unwrap();
    ownership.advance_to(99).unwrap();
    assert_eq!(
        futures_lite::future::block_on(ownership.acquire("session", "node-b", 100)),
        Err(MemoryOwnershipError::LeaseHeld {
            owner: "node-a".to_owned(),
            expires_at_millis: 100,
        })
    );
    ownership.advance_to(100).unwrap();
    let second =
        futures_lite::future::block_on(ownership.acquire("session", "node-b", 100)).unwrap();
    assert!(second.fencing_token > first.fencing_token);
    assert_eq!(second.owner, "node-b");
    assert_eq!(second.expires_at_millis, 200);
    // Releasing the stale lease does not free the new one.
    futures_lite::future::block_on(ownership.release(&first)).unwrap();
    assert_eq!(
        futures_lite::future::block_on(ownership.acquire("session", "node-c", 100)),
        Err(MemoryOwnershipError::LeaseHeld {
            owner: "node-b".to_owned(),
            expires_at_millis: 200,
        })
    );
}

#[test]
fn a_lease_expires_at_an_absolute_deadline() {
    let mut ownership = MemoryOwnership::default();
    ownership.advance_to(1_000).unwrap();
    let lease =
        futures_lite::future::block_on(ownership.acquire("session", "node-a", 250)).unwrap();
    assert_eq!(lease.expires_at_millis, 1_250);
    assert!(lease.is_valid_at(1_249));
    assert!(!lease.is_valid_at(1_250));
}

#[test]
fn the_ownership_clock_cannot_move_backwards() {
    let mut ownership = MemoryOwnership::default();
    ownership.advance_to(10).unwrap();
    assert_eq!(
        ownership.advance_to(9),
        Err(MemoryOwnershipError::ClockWentBackwards {
            current: 10,
            requested: 9,
        })
    );
    assert_eq!(ownership.now_millis(), 10);
}
