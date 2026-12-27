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

pub(super) struct Storage {
    dir: PathBuf,
    _lock: File,
    wal: File,
    pub(super) seq: u64,
    pub(super) wal_frames: u64,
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
            },
            state,
        ))
    }

    pub(super) fn commit<D: Domain>(
        &mut self,
        state: &State<D>,
    ) -> Result<(), DurableStorageError> {
        let next_seq = self
            .seq
            .checked_add(1)
            .ok_or_else(|| integrity("persistent journal sequence exhausted"))?;
        let mut line = encode_envelope::<D>(next_seq, state)?;
        line.push(b'\n');
        self.wal.write_all(&line).map_err(backend)?;
        self.wal.sync_all().map_err(backend)?;
        self.seq = next_seq;
        self.wal_frames = self
            .wal_frames
            .checked_add(1)
            .unwrap_or(CHECKPOINT_INTERVAL);
        if self.wal_frames >= CHECKPOINT_INTERVAL {
            self.compact(state)?;
        }
        Ok(())
    }

    fn compact<D: Domain>(&mut self, state: &State<D>) -> Result<(), DurableStorageError> {
        let bytes = encode_envelope::<D>(self.seq, state)?;
        let tmp = self.dir.join(CHECKPOINT_TMP);
        let target = self.dir.join(CHECKPOINT_FILE);
        let mut file = File::create(&tmp).map_err(backend)?;
        file.write_all(&bytes).map_err(backend)?;
        file.sync_all().map_err(backend)?;
        drop(file);
        fs::rename(&tmp, &target).map_err(backend)?;
        sync_dir(&self.dir)?;
        let wal = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(self.dir.join(WAL_FILE))
            .map_err(backend)?;
        wal.sync_all().map_err(backend)?;
        drop(wal);
        self.wal = OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.dir.join(WAL_FILE))
            .map_err(backend)?;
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
            return Ok((checkpoint_seq, 0))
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

fn sync_dir(path: &Path) -> Result<(), DurableStorageError> {
    File::open(path)
        .and_then(|dir| dir.sync_all())
        .map_err(backend)
}

fn backend(error: impl std::fmt::Display) -> DurableStorageError {
    DurableStorageError::Backend(error.to_string())
}
