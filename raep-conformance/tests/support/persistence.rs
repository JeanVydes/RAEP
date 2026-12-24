//! File-level transactional boundary and read-only inspection for crash windows.
use super::*;
impl DurableFixture {
    /// Opens an existing fixture snapshot or creates an empty one.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, DurableStorageError> {
        let path = path.as_ref().to_path_buf();
        let fixture = Self {
            path,
            transaction: Mutex::new(()),
        };
        fixture.load()?;
        Ok(fixture)
    }

    // The snapshot is the only authority. Reopen on each transaction so a
    // cached value cannot hide a missing or malformed persisted field.
    pub(super) fn load(&self) -> Result<Snapshot, DurableStorageError> {
        match std::fs::read(&self.path) {
            Ok(bytes) => {
                let snapshot: Snapshot = serde_json::from_slice(&bytes).map_err(backend)?;
                if snapshot.domain != ReferenceDomain::identity().unwrap() {
                    return Err(DurableStorageError::Integrity(
                        "journal belongs to another domain".into(),
                    ));
                }
                Ok(snapshot)
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Snapshot::default()),
            Err(error) => Err(backend(error)),
        }
    }

    /// Absolute Unix millisecond deadline, for deterministic restart coordination.
    pub fn lease_deadline_ms(&self, session: &str) -> Result<Option<i64>, DurableStorageError> {
        Ok(self
            .load()?
            .leases
            .get(session)
            .map(|lease| lease.expires_at_millis))
    }

    /// Inspect the crash window without acquiring a lease or turning pending work indeterminate.
    pub fn inspect(
        &self,
        session: &str,
    ) -> Result<(u64, PendingWork<ReferenceDomain>), DurableStorageError> {
        match self.load()?.sessions.get(session) {
            Some(s) => Ok((s.high_water(), s.pending(4096)?)),
            None => Ok((0, PendingWork::default())),
        }
    }

    pub(super) fn update<T>(
        &self,
        update: impl FnOnce(&mut Snapshot) -> Result<T, DurableStorageError>,
    ) -> Result<T, DurableStorageError> {
        let _transaction = self
            .transaction
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut state = self.load()?;
        let result = update(&mut state)?;
        self.persist(&state)?;
        Ok(result)
    }

    fn persist(&self, state: &Snapshot) -> Result<(), DurableStorageError> {
        let parent = self.path.parent().unwrap_or_else(|| Path::new("."));
        std::fs::create_dir_all(parent).map_err(backend)?;
        let mut temp = self.path.as_os_str().to_owned();
        temp.push(format!(".tmp-{}", std::process::id()));
        let temp = PathBuf::from(temp);
        let bytes = serde_json::to_vec(state).map_err(backend)?;
        use std::io::Write;
        let mut file = std::fs::File::create(&temp).map_err(backend)?;
        file.write_all(&bytes).map_err(backend)?;
        file.sync_all().map_err(backend)?;
        std::fs::rename(&temp, &self.path).map_err(backend)?;
        std::fs::File::open(parent)
            .and_then(|directory| directory.sync_all())
            .map_err(backend)?;
        Ok(())
    }
}
