//! Exclusive OS-locked WAL and atomic checkpoint persistence.

use std::{
    fs::{self, File, OpenOptions},
    io::{BufRead, BufReader, Write},
    path::{Path, PathBuf},
};

use raep_ports::DurableStorageError;
use raep_types::Domain;

use super::codec::{decode_envelope, encode_envelope, integrity};
use crate::journal::State;

pub(super) const CHECKPOINT_INTERVAL: u64 = 64;
const LOCK_FILE: &str = "journal.lock";
const CHECKPOINT_FILE: &str = "checkpoint.json";
const CHECKPOINT_TMP: &str = "checkpoint.json.tmp";
const WAL_FILE: &str = "wal.log";

#[cfg(test)]
#[derive(Clone, Copy, Debug)]
pub(super) enum FaultKind {
    WalSync,
    WalTruncate,
}

pub(super) struct Storage {
    dir: PathBuf,
    _lock: File,
    wal: File,
    pub(super) seq: u64,
    pub(super) wal_frames: u64,
    poisoned: bool,
    #[cfg(test)]
    fault: Option<FaultKind>,
}

impl Storage {
    pub(super) fn open<D: Domain>(dir: PathBuf) -> Result<(Self, State<D>), DurableStorageError> {
        fs::create_dir_all(&dir).map_err(backend)?;
        let lock_path = dir.join(LOCK_FILE);
        let lock = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&lock_path)
            .map_err(backend)?;
        lock.try_lock().map_err(|error| match error {
            std::fs::TryLockError::WouldBlock => DurableStorageError::LeaseHeld,
            std::fs::TryLockError::Error(io) => backend(io),
        })?;

        let (checkpoint_seq, mut state) = load_checkpoint::<D>(&dir.join(CHECKPOINT_FILE))?;
        let (seq, wal_frames) = replay_wal::<D>(&dir.join(WAL_FILE), checkpoint_seq, &mut state)?;
        let wal = OpenOptions::new()
            .create(true)
            .append(true)
            .open(dir.join(WAL_FILE))
            .map_err(backend)?;
        Ok((
            Self {
                dir,
                _lock: lock,
                wal,
                seq,
                wal_frames,
                poisoned: false,
                #[cfg(test)]
                fault: None,
            },
            state,
        ))
    }

    pub(super) fn ensure_healthy(&self) -> Result<(), DurableStorageError> {
        if self.poisoned {
            return Err(DurableStorageError::Backend(
                "persistent journal writer poisoned after ambiguous I/O; reopen to reconcile"
                    .to_owned(),
            ));
        }
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn set_fault(&mut self, fault: Option<FaultKind>) {
        self.fault = fault;
    }

    #[cfg(test)]
    pub(super) fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    /// Phase 1 (encode) + Phase 2 (poison-before-write/sync). Returns `Ok(())`
    /// only after the WAL frame is durably synced. On any I/O failure during
    /// Phase 2, `poisoned` stays `true` so subsequent mutations fail closed
    /// until the journal is reopened and reconciled.
    pub(super) fn append_durable<D: Domain>(
        &mut self,
        state: &State<D>,
    ) -> Result<(), DurableStorageError> {
        self.ensure_healthy()?;
        let next_seq = self
            .seq
            .checked_add(1)
            .ok_or_else(|| integrity("persistent journal sequence exhausted"))?;
        let mut line = encode_envelope::<D>(next_seq, state)?;
        line.push(b'\n');

        self.poisoned = true;
        self.wal.write_all(&line).map_err(backend)?;
        #[cfg(test)]
        if matches!(self.fault.take(), Some(FaultKind::WalSync)) {
            return Err(backend("injected WAL sync failure"));
        }
        self.wal.sync_all().map_err(backend)?;
        self.poisoned = false;
        self.seq = next_seq;
        self.wal_frames = self
            .wal_frames
            .checked_add(1)
            .unwrap_or(CHECKPOINT_INTERVAL);
        Ok(())
    }

    /// Phase 3 (best-effort AFTER RAM commit). Failures writing or renaming
    /// the checkpoint leave WAL and RAM consistent and do not poison. A failure
    /// truncating the WAL poisons future appends while preserving the commit
    /// that already succeeded in `checkpoint.json` and RAM.
    pub(super) fn maybe_compact<D: Domain>(&mut self, state: &State<D>) {
        if self.poisoned || self.wal_frames < CHECKPOINT_INTERVAL {
            return;
        }
        let Ok(bytes) = encode_envelope::<D>(self.seq, state) else {
            return;
        };
        let tmp = self.dir.join(CHECKPOINT_TMP);
        let target = self.dir.join(CHECKPOINT_FILE);
        let staged = (|| -> Result<(), std::io::Error> {
            let mut file = File::create(&tmp)?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            drop(file);
            fs::rename(&tmp, &target)?;
            File::open(&self.dir)?.sync_all()?;
            Ok(())
        })();
        if staged.is_err() {
            let _ = fs::remove_file(&tmp);
            return;
        }
        if self.truncate_wal().is_err() {
            self.poisoned = true;
        }
    }

    fn truncate_wal(&mut self) -> Result<(), std::io::Error> {
        #[cfg(test)]
        if matches!(self.fault.take(), Some(FaultKind::WalTruncate)) {
            return Err(std::io::Error::other("injected WAL truncate failure"));
        }
        let wal = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(self.dir.join(WAL_FILE))?;
        wal.sync_all()?;
        drop(wal);
        self.wal = OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.dir.join(WAL_FILE))?;
        self.wal_frames = 0;
        Ok(())
    }
}

fn load_checkpoint<D: Domain>(path: &Path) -> Result<(u64, State<D>), DurableStorageError> {
    match fs::read(path) {
        Ok(bytes) => decode_envelope::<D>(&bytes),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok((0, State::default())),
        Err(error) => Err(backend(error)),
    }
}

fn replay_wal<D: Domain>(
    path: &Path,
    checkpoint_seq: u64,
    state: &mut State<D>,
) -> Result<(u64, u64), DurableStorageError> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok((checkpoint_seq, 0));
        }
        Err(error) => return Err(backend(error)),
    };
    let mut reader = BufReader::new(file);
    let mut line = String::new();
    let mut expected = checkpoint_seq
        .checked_add(1)
        .ok_or_else(|| integrity("persistent journal sequence exhausted"))?;
    let mut seq = checkpoint_seq;
    let mut frames = 0_u64;
    loop {
        line.clear();
        let read = reader.read_line(&mut line).map_err(backend)?;
        if read == 0 {
            break;
        }
        if !line.ends_with('\n') {
            return Err(integrity("truncated trailing frame in persistent WAL"));
        }
        let trimmed = line.trim_end_matches(['\n', '\r']);
        if trimmed.is_empty() {
            return Err(integrity("empty frame in persistent WAL"));
        }
        let (frame_seq, frame_state) = decode_envelope::<D>(trimmed.as_bytes())?;
        if frame_seq <= checkpoint_seq {
            continue;
        }
        if frame_seq != expected {
            return Err(integrity("non-contiguous frame sequence in persistent WAL"));
        }
        *state = frame_state;
        seq = frame_seq;
        expected = frame_seq
            .checked_add(1)
            .ok_or_else(|| integrity("persistent journal sequence exhausted"))?;
        frames = frames
            .checked_add(1)
            .ok_or_else(|| integrity("persistent WAL frame counter exhausted"))?;
    }
    Ok((seq, frames))
}

fn backend(error: impl std::fmt::Display) -> DurableStorageError {
    DurableStorageError::Backend(error.to_string())
}
