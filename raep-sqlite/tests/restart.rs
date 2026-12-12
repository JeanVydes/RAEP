use futures_lite::future::block_on;
use raep_core::{Fingerprint, OperationKey};
use raep_ports::{
    Clock, IdempotencyStore, JournalEntry, JournalError, JournalStore, OwnershipPort,
};
use raep_sqlite::{SqliteAdapterError, SqliteLimits, SqliteStore};
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use tokio_rusqlite::Connection as RawConnection;
use uuid::Uuid;

struct TestClock(AtomicI64);

impl TestClock {
    fn new(now_millis: i64) -> Self {
        Self(AtomicI64::new(now_millis))
    }
}

impl Clock for TestClock {
    fn now_millis(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
}

struct TestDb(PathBuf);

impl TestDb {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("raep-sqlite-{}.db", Uuid::new_v4())))
    }
}

impl Drop for TestDb {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
        let _ = std::fs::remove_file(format!("{}-wal", self.0.display()));
        let _ = std::fs::remove_file(format!("{}-shm", self.0.display()));
    }
}

fn event(session: &str, sequence: u64) -> JournalEntry {
    JournalEntry {
        session: session.to_owned(),
        sequence,
        envelope: serde_json::json!({"type": "test", "sequence": sequence}),
        operation_principal: None,
    }
}

fn execution_event(
    session: &str,
    sequence: u64,
    kind: &str,
    execution: &str,
    turn: &str,
) -> JournalEntry {
    let payload = if kind == "EXECUTION_OBSERVATION" {
        serde_json::json!({
            "execution_id": execution,
            "turn_id": turn,
            "observation": {
                "kind": "lifecycle",
                "phase": "settled",
                "outcome": {"kind": "completed"}
            }
        })
    } else {
        serde_json::json!({"execution_id": execution, "turn_id": turn})
    };
    JournalEntry {
        session: session.to_owned(),
        sequence,
        envelope: serde_json::json!({"type": kind, "payload": payload}),
        operation_principal: (kind == "USER_INPUT_ACCEPTED").then(|| "principal-1".to_owned()),
    }
}

#[test]
fn adapter_rejects_database_without_wal_durability_mode() {
    block_on(async {
        let error = SqliteStore::open_with_clock(
            ":memory:",
            SqliteLimits::default(),
            Arc::new(TestClock::new(1_000)),
        )
        .await
        .unwrap_err();
        assert!(matches!(
            error,
            SqliteAdapterError::UnsupportedJournalMode { .. }
        ));
    });
}

#[test]
fn journal_and_fence_survive_close_and_reopen() {
    let database = TestDb::new();
    let clock = Arc::new(TestClock::new(1_000));
    let limits = SqliteLimits {
        max_entries_per_session: NonZeroUsize::new(3).unwrap(),
        ..SqliteLimits::default()
    };

    block_on(async {
        let mut store = SqliteStore::open_with_clock(&database.0, limits.clone(), clock.clone())
            .await
            .unwrap();
        let lease = store.acquire("session-a", "node-a", 10_000).await.unwrap();
        let other_lease = store.acquire("session-b", "node-a", 10_000).await.unwrap();
        assert!(other_lease.fencing_token > lease.fencing_token);
        assert!(matches!(
            store
                .append(
                    &[event("session-a", 1), event("session-b", 1)],
                    lease.fencing_token
                )
                .await,
            Err(SqliteAdapterError::CrossSessionBatch)
        ));
        assert_eq!(store.high_water("session-a").await.unwrap(), None);
        assert_eq!(store.high_water("session-b").await.unwrap(), None);
        let rejected = store.acquire("session-a", "node-b", 10_000).await;
        assert!(matches!(
            rejected,
            Err(SqliteAdapterError::LeaseHeld { .. })
        ));

        let entries = (1..=4)
            .map(|sequence| event("session-a", sequence))
            .collect::<Vec<_>>();
        store.append(&entries, lease.fencing_token).await.unwrap();
        assert_eq!(store.high_water("session-a").await.unwrap(), Some(4));

        let first_page = store.read_after("session-a", 0, 2, 4096).await.unwrap();
        assert_eq!(first_page.oldest, Some(2));
        assert_eq!(first_page.newest, Some(4));
        assert!(first_page.truncated);
        assert_eq!(
            first_page
                .entries
                .iter()
                .map(|entry| entry.sequence)
                .collect::<Vec<_>>(),
            vec![2, 3]
        );
        let second_page = store.read_after("session-a", 3, 10, 4096).await.unwrap();
        assert_eq!(
            second_page
                .entries
                .iter()
                .map(|entry| entry.sequence)
                .collect::<Vec<_>>(),
            vec![4]
        );
        let byte_bounded_page = store.read_after("session-a", 2, 10, 40).await.unwrap();
        assert_eq!(
            byte_bounded_page
                .entries
                .iter()
                .map(|entry| entry.sequence)
                .collect::<Vec<_>>(),
            vec![3]
        );

        let renewed = store.acquire("session-a", "node-a", 10_000).await.unwrap();
        assert!(renewed.fencing_token > lease.fencing_token);
        store.release(&lease).await.unwrap();
        assert!(matches!(
            store
                .append(&[event("session-a", 5)], lease.fencing_token)
                .await,
            Err(SqliteAdapterError::Journal(JournalError::StaleOwner { .. }))
        ));
        store.close().await.unwrap();

        let mut reopened = SqliteStore::open_with_clock(&database.0, limits.clone(), clock.clone())
            .await
            .unwrap();
        assert_eq!(reopened.high_water("session-a").await.unwrap(), Some(4));
        let replay = reopened.read_after("session-a", 2, 10, 4096).await.unwrap();
        assert_eq!(replay.oldest, Some(2));
        assert_eq!(replay.newest, Some(4));
        assert!(!replay.truncated);
        assert_eq!(
            replay
                .entries
                .iter()
                .map(|entry| entry.sequence)
                .collect::<Vec<_>>(),
            vec![3, 4]
        );
        assert_eq!(replay.entries[0].envelope, event("session-a", 3).envelope);
        assert!(matches!(
            reopened.acquire("session-a", "node-b", 10_000).await,
            Err(SqliteAdapterError::LeaseHeld { .. })
        ));
        clock.0.store(11_001, Ordering::SeqCst);
        let mut second_handle = SqliteStore::open_with_clock(&database.0, limits, clock.clone())
            .await
            .unwrap();
        let takeover = second_handle
            .acquire("session-a", "node-b", 10_000)
            .await
            .unwrap();
        assert!(takeover.fencing_token > renewed.fencing_token);
        assert!(matches!(
            reopened
                .append(&[event("session-a", 5)], renewed.fencing_token)
                .await,
            Err(SqliteAdapterError::Journal(JournalError::StaleOwner { .. }))
        ));
        second_handle
            .append(&[event("session-a", 5)], takeover.fencing_token)
            .await
            .unwrap();
        assert_eq!(reopened.high_water("session-a").await.unwrap(), Some(5));
        second_handle.close().await.unwrap();
        reopened.close().await.unwrap();
    });
}

#[test]
fn pending_execution_index_survives_event_retention_and_matches_turn_identity() {
    let database = TestDb::new();
    let clock = Arc::new(TestClock::new(1_000));
    let limits = SqliteLimits {
        max_entries_per_session: NonZeroUsize::new(2).unwrap(),
        ..SqliteLimits::default()
    };
    block_on(async {
        let mut store = SqliteStore::open_with_clock(&database.0, limits, clock)
            .await
            .unwrap();
        let owner = store.acquire("session-a", "node-a", 10_000).await.unwrap();
        store
            .append(
                &[execution_event(
                    "session-a",
                    1,
                    "USER_INPUT_ACCEPTED",
                    "exec-1",
                    "turn-a",
                )],
                owner.fencing_token,
            )
            .await
            .unwrap();
        store
            .append(
                &[execution_event(
                    "session-a",
                    2,
                    "USER_INPUT_ACCEPTED",
                    "exec-1",
                    "turn-b",
                )],
                owner.fencing_token,
            )
            .await
            .unwrap();
        store
            .append(
                &[execution_event(
                    "session-a",
                    3,
                    "EXECUTION_OBSERVATION",
                    "exec-1",
                    "turn-a",
                )],
                owner.fencing_token,
            )
            .await
            .unwrap();

        let pending = store
            .pending_executions("session-a", 4, owner.fencing_token)
            .await
            .unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].execution_id, "exec-1");
        assert_eq!(pending[0].turn_id, "turn-b");
        assert_eq!(pending[0].principal, "principal-1");
        let replay = store.read_after("session-a", 0, 4, 4_096).await.unwrap();
        assert!(replay.truncated);
        assert_eq!(replay.entries.first().map(|entry| entry.sequence), Some(2));
        store.close().await.unwrap();
    });
}

#[test]
fn append_batch_is_atomic_when_sqlite_fails_mid_transaction() {
    let database = TestDb::new();
    let clock: Arc<dyn Clock + Send + Sync> = Arc::new(TestClock::new(5_000));

    block_on(async {
        let mut store = SqliteStore::open_with_clock(&database.0, SqliteLimits::default(), clock)
            .await
            .unwrap();
        let lease = store.acquire("session-a", "node-a", 10_000).await.unwrap();

        let raw = RawConnection::open(&database.0).await.unwrap();
        raw.call(|connection| {
            connection.execute_batch(
                "CREATE TRIGGER reject_second_event BEFORE INSERT ON raep_journal_events
                 WHEN NEW.sequence = X'0000000000000002'
                 BEGIN SELECT RAISE(ABORT, 'forced integration-test failure'); END;",
            )?;
            Ok::<(), tokio_rusqlite::rusqlite::Error>(())
        })
        .await
        .unwrap();
        raw.close().await.unwrap();

        let error = store
            .append(
                &[event("session-a", 1), event("session-a", 2)],
                lease.fencing_token,
            )
            .await
            .unwrap_err();
        assert!(matches!(error, SqliteAdapterError::Connection(_)));
        assert_eq!(store.high_water("session-a").await.unwrap(), None);

        store.close().await.unwrap();
        let raw = RawConnection::open(&database.0).await.unwrap();
        raw.call(|connection| {
            connection.execute_batch("DROP TRIGGER reject_second_event;")?;
            Ok::<(), tokio_rusqlite::rusqlite::Error>(())
        })
        .await
        .unwrap();
        raw.close().await.unwrap();

        let mut reopened = SqliteStore::open_with_clock(
            &database.0,
            SqliteLimits::default(),
            Arc::new(TestClock::new(5_000)),
        )
        .await
        .unwrap();
        let lease = reopened
            .acquire("session-a", "node-a", 10_000)
            .await
            .unwrap();
        reopened
            .append(
                &[event("session-a", 1), event("session-a", 2)],
                lease.fencing_token,
            )
            .await
            .unwrap();
        assert_eq!(reopened.high_water("session-a").await.unwrap(), Some(2));
        reopened.close().await.unwrap();
    });
}

#[test]
fn settlement_checks_the_fence_at_transaction_time_not_runtime_start_time() {
    let database = TestDb::new();
    let clock = Arc::new(TestClock::new(1_000));

    block_on(async {
        let mut store =
            SqliteStore::open_with_clock(&database.0, SqliteLimits::default(), clock.clone())
                .await
                .unwrap();
        let lease = store.acquire("session-a", "owner-a", 300).await.unwrap();
        let key = OperationKey::new("principal-a", "session-a", "operation-a").unwrap();
        let fingerprint = Fingerprint::new("sha256:request").unwrap();
        assert_eq!(
            store
                .reserve(&key, &fingerprint, lease.fencing_token)
                .await
                .unwrap(),
            raep_ports::DurableAdmission::Reserved
        );

        // The operation began under the lease, but the runtime returned only
        // after ownership expired. The old recorded-at timestamp must not
        // make settlement look current.
        clock.0.store(1_300, Ordering::SeqCst);
        let result = store
            .settle(
                &key,
                &fingerprint,
                &serde_json::json!({"kind": "accepted"}),
                true,
                1_000,
                lease.fencing_token,
            )
            .await;
        assert!(result.is_err(), "expired owner cannot settle accepted work");
        store.close().await.unwrap();
    });
}
