use futures_lite::future::block_on;
use raep_core::{Fingerprint, OperationKey};
use raep_ports::{DurableAdmission, IdempotencyStore, OwnershipPort};
use raep_sqlite::{SqliteLimits, SqliteStore};
use serde_json::json;
use std::time::Duration;

struct TestDb(std::path::PathBuf);

impl TestDb {
    fn new() -> Self {
        let path =
            std::env::temp_dir().join(format!("raep-idempotency-{}.sqlite", uuid::Uuid::new_v4()));
        Self(path)
    }
}

impl Drop for TestDb {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
        let _ = std::fs::remove_file(format!("{}-wal", self.0.display()));
        let _ = std::fs::remove_file(format!("{}-shm", self.0.display()));
    }
}

#[test]
fn durable_admission_preserves_outcomes_and_recovers_unfinished_work() {
    block_on(async {
        let database = TestDb::new();
        let key = OperationKey::new("principal:alice", "session:one", "request:one").unwrap();
        let fingerprint = Fingerprint::new("sha256:original").unwrap();
        let changed = Fingerprint::new("sha256:changed").unwrap();
        let unfinished =
            OperationKey::new("principal:alice", "session:one", "request:two").unwrap();

        let mut store = SqliteStore::open(&database.0, SqliteLimits::default())
            .await
            .unwrap();
        let owner = store
            .acquire("session:one", "owner:one", 300)
            .await
            .unwrap();
        assert_eq!(
            store
                .reserve(&key, &fingerprint, owner.fencing_token)
                .await
                .unwrap(),
            DurableAdmission::Reserved
        );
        assert_eq!(
            store
                .reserve(&key, &fingerprint, owner.fencing_token)
                .await
                .unwrap(),
            DurableAdmission::InFlight
        );
        store
            .settle(
                &key,
                &fingerprint,
                &json!({"kind": "rejected", "code": "CONFLICT"}),
                false,
                1_000,
                owner.fencing_token,
            )
            .await
            .unwrap();
        assert_eq!(
            store
                .reserve(&key, &fingerprint, owner.fencing_token)
                .await
                .unwrap(),
            DurableAdmission::Replayed {
                outcome: json!({"kind": "rejected", "code": "CONFLICT"})
            }
        );
        assert_eq!(
            store
                .reserve(&key, &changed, owner.fencing_token)
                .await
                .unwrap(),
            DurableAdmission::Conflict
        );
        assert_eq!(
            store
                .reserve(&unfinished, &fingerprint, owner.fencing_token)
                .await
                .unwrap(),
            DurableAdmission::Reserved
        );
        store.close().await.unwrap();

        std::thread::sleep(Duration::from_millis(350));
        let mut restarted = SqliteStore::open(&database.0, SqliteLimits::default())
            .await
            .unwrap();
        let new_owner = restarted
            .acquire("session:one", "owner:two", 300)
            .await
            .unwrap();
        assert_eq!(
            restarted
                .recover("session:one", 16, new_owner.fencing_token)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            restarted
                .reserve(&key, &fingerprint, new_owner.fencing_token)
                .await
                .unwrap(),
            DurableAdmission::Replayed {
                outcome: json!({"kind": "rejected", "code": "CONFLICT"})
            }
        );
        assert_eq!(
            restarted
                .reserve(&unfinished, &fingerprint, new_owner.fencing_token)
                .await
                .unwrap(),
            DurableAdmission::Indeterminate
        );
        restarted.close().await.unwrap();
    });
}

#[test]
fn durable_admission_evicts_only_terminal_entries_at_its_bound() {
    block_on(async {
        let database = TestDb::new();
        let limits = SqliteLimits {
            max_operation_entries_per_session: std::num::NonZeroUsize::new(1).unwrap(),
            ..SqliteLimits::default()
        };
        let mut store = SqliteStore::open(&database.0, limits).await.unwrap();
        let owner = store
            .acquire("session:one", "owner:one", 10_000)
            .await
            .unwrap();
        let fingerprint = Fingerprint::new("sha256:one").unwrap();
        let first = OperationKey::new("principal:alice", "session:one", "request:one").unwrap();
        let next = OperationKey::new("principal:alice", "session:one", "request:two").unwrap();
        assert_eq!(
            store
                .reserve(&first, &fingerprint, owner.fencing_token)
                .await
                .unwrap(),
            DurableAdmission::Reserved
        );
        assert!(store
            .reserve(&next, &fingerprint, owner.fencing_token)
            .await
            .is_err());
        store
            .mark_indeterminate(&first, &fingerprint, owner.fencing_token)
            .await
            .unwrap();
        assert_eq!(
            store
                .reserve(&next, &fingerprint, owner.fencing_token)
                .await
                .unwrap(),
            DurableAdmission::Reserved
        );
        store.close().await.unwrap();
    });
}
