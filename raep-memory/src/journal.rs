#![warn(missing_docs)]

use raep_ports::{
    JournalEntry, JournalError, JournalStore, JournalWindow, OwnershipLease, OwnershipPort,
};
use std::collections::BTreeMap;
use std::convert::Infallible;

/// A durable journal with fenced appends, for local reference deployment.
#[derive(Debug, Default)]
pub struct MemoryJournal {
    entries: BTreeMap<String, Vec<JournalEntry>>,
    owner_token: BTreeMap<String, u64>,
    max_entries: usize,
}

impl MemoryJournal {
    /// Creates a journal that retains at most `max_entries` per session.
    pub fn with_capacity(max_entries: usize) -> Self {
        Self {
            max_entries: max_entries.max(1),
            ..Self::default()
        }
    }

    /// Publishes the token of the current owner of a session, as an
    /// `OwnershipPort` acquisition would.
    pub fn set_owner_token(&mut self, session: &str, token: u64) {
        self.owner_token.insert(session.to_owned(), token);
    }

    /// Returns the retained entries of a session.
    pub fn entries(&self, session: &str) -> &[JournalEntry] {
        self.entries.get(session).map_or(&[], Vec::as_slice)
    }
}

impl JournalStore for MemoryJournal {
    type Error = JournalError;

    fn append<'a>(
        &'a mut self,
        entries: &'a [JournalEntry],
        fencing_token: u64,
    ) -> raep_ports::BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async move {
            for entry in entries {
                // The first writer's token becomes the session owner; a
                // deployment normally sets it from an acquired lease first.
                let owner = *self
                    .owner_token
                    .entry(entry.session.clone())
                    .or_insert(fencing_token);
                if owner != fencing_token {
                    return Err(JournalError::StaleOwner {
                        token: fencing_token,
                    });
                }
                let log = self.entries.entry(entry.session.clone()).or_default();
                let expected = log.last().map_or(1, |last| last.sequence + 1);
                if entry.sequence != expected {
                    return Err(JournalError::NonContiguous {
                        sequence: entry.sequence,
                        expected,
                    });
                }
                log.push(entry.clone());
                let max = self.max_entries;
                if log.len() > max {
                    let drop = log.len() - max;
                    log.drain(..drop);
                }
            }
            Ok(())
        })
    }

    fn read_after<'a>(
        &'a self,
        session: &'a str,
        after: u64,
        max_items: usize,
        max_bytes: usize,
    ) -> raep_ports::BoxFuture<'a, Result<JournalWindow, Self::Error>> {
        Box::pin(async move {
            let log = self.entries.get(session).map_or(&[][..], Vec::as_slice);
            let oldest = log.first().map(|entry| entry.sequence);
            let newest = log.last().map(|entry| entry.sequence);
            let truncated = oldest
                .zip(after.checked_add(1))
                .is_some_and(|(oldest, requested)| requested < oldest);
            let mut bytes = 0usize;
            let mut entries = Vec::new();
            for entry in log.iter().filter(|entry| entry.sequence > after) {
                let size = entry.envelope.to_string().len();
                if entries.len() >= max_items || bytes + size > max_bytes {
                    break;
                }
                bytes += size;
                entries.push(entry.clone());
            }
            Ok(JournalWindow {
                entries,
                oldest,
                newest,
                truncated,
            })
        })
    }

    fn high_water<'a>(
        &'a self,
        session: &'a str,
    ) -> raep_ports::BoxFuture<'a, Result<Option<u64>, Self::Error>> {
        Box::pin(async move {
            Ok(self
                .entries
                .get(session)
                .and_then(|log| log.last())
                .map(|entry| entry.sequence))
        })
    }

    fn remove<'a>(
        &'a mut self,
        session: &'a str,
    ) -> raep_ports::BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async move {
            self.entries.remove(session);
            self.owner_token.remove(session);
            Ok(())
        })
    }
}

/// A single-process ownership adapter with monotonically increasing tokens.
#[derive(Debug, Default)]
pub struct MemoryOwnership {
    leases: BTreeMap<String, OwnershipLease>,
    next_token: u64,
}

impl OwnershipPort for MemoryOwnership {
    type Error = Infallible;

    fn acquire<'a>(
        &'a mut self,
        resource: &'a str,
        owner: &'a str,
        ttl_millis: i64,
    ) -> raep_ports::BoxFuture<'a, Result<OwnershipLease, Self::Error>> {
        Box::pin(async move {
            self.next_token = self.next_token.saturating_add(1);
            let lease = OwnershipLease {
                resource: resource.to_owned(),
                owner: owner.to_owned(),
                fencing_token: self.next_token,
                expires_at_millis: ttl_millis,
            };
            self.leases.insert(resource.to_owned(), lease.clone());
            Ok(lease)
        })
    }

    fn release<'a>(
        &'a mut self,
        lease: &'a OwnershipLease,
    ) -> raep_ports::BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async move {
            if self
                .leases
                .get(&lease.resource)
                .is_some_and(|held| held.fencing_token == lease.fencing_token)
            {
                self.leases.remove(&lease.resource);
            }
            Ok(())
        })
    }
}
