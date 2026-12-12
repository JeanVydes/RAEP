use crate::schema::{
    decode_u64, decode_u64_sql, encode_u64, exists_in_store, session_count, validate_identifier,
};
use crate::{SqliteAdapterError, SqliteStore};
use raep_ports::{JournalEntry, JournalError, JournalStore, JournalWindow};
use std::collections::{BTreeMap, BTreeSet};
use tokio_rusqlite::rusqlite::{params, OptionalExtension, TransactionBehavior};

struct PreparedEntry {
    session: String,
    sequence: u64,
    envelope: String,
    accepted_execution: Option<(String, String, String)>,
    terminal_execution: Option<(String, String)>,
}

enum AppendRejection {
    StaleOwner { token: u64 },
    NonContiguous { sequence: u64, expected: u64 },
    SequenceExhausted,
    SessionLimit { max: usize },
}

impl JournalStore for SqliteStore {
    type Error = SqliteAdapterError;

    fn append<'a>(
        &'a mut self,
        entries: &'a [JournalEntry],
        fencing_token: u64,
    ) -> raep_ports::BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async move {
            if entries.is_empty() {
                return Ok(());
            }
            if entries.len() > self.limits.max_batch_entries.get() {
                return Err(SqliteAdapterError::BatchTooLarge);
            }
            let mut batch_bytes = 0usize;
            let mut prepared = Vec::with_capacity(entries.len());
            let mut sessions = BTreeSet::new();
            for entry in entries {
                validate_identifier(&entry.session)?;
                let envelope = serde_json::to_string(&entry.envelope).map_err(|error| {
                    SqliteAdapterError::EncodeEnvelope {
                        session: entry.session.clone(),
                        sequence: entry.sequence,
                        source: error,
                    }
                })?;
                let encoded_bytes = envelope.len();
                if encoded_bytes > self.limits.max_entry_bytes.get() {
                    return Err(SqliteAdapterError::EntryTooLarge {
                        bytes: encoded_bytes,
                        max_bytes: self.limits.max_entry_bytes.get(),
                    });
                }
                batch_bytes = batch_bytes
                    .checked_add(encoded_bytes)
                    .filter(|size| *size <= self.limits.max_batch_bytes.get())
                    .ok_or(SqliteAdapterError::BatchTooLarge)?;
                sessions.insert(entry.session.clone());
                let accepted = execution_identity(&entry.envelope, "USER_INPUT_ACCEPTED");
                let accepted_execution = accepted
                    .map(|(execution_id, turn_id)| {
                        let principal = entry
                            .operation_principal
                            .clone()
                            .ok_or(SqliteAdapterError::MissingExecutionPrincipal)?;
                        Ok::<_, SqliteAdapterError>((execution_id, turn_id, principal))
                    })
                    .transpose()?;
                prepared.push(PreparedEntry {
                    session: entry.session.clone(),
                    sequence: entry.sequence,
                    envelope,
                    accepted_execution,
                    terminal_execution: execution_identity(
                        &entry.envelope,
                        "EXECUTION_OBSERVATION",
                    )
                    .filter(|_| is_terminal_observation(&entry.envelope)),
                });
            }
            if sessions.len() > 1 {
                return Err(SqliteAdapterError::CrossSessionBatch);
            }

            let connection = self.connection.clone();
            let limits = self.limits.clone();
            let clock = self.clock.clone();
            let outcome = connection
                .call(move |database| {
                    let transaction = database.transaction_with_behavior(TransactionBehavior::Immediate)?;
                    let current_sessions = session_count(&transaction)?;
                    let mut new_sessions = 0usize;
                    for session in &sessions {
                        if !exists_in_store(&transaction, session)? {
                            new_sessions = new_sessions.checked_add(1).ok_or_else(|| {
                                tokio_rusqlite::rusqlite::Error::IntegralValueOutOfRange(0, i64::MAX)
                            })?;
                        }
                    }
                    if current_sessions.checked_add(new_sessions).is_none_or(|count| count > limits.max_sessions.get()) {
                        return Ok(Err(AppendRejection::SessionLimit { max: limits.max_sessions.get() }));
                    }

                    let now = clock.now_millis();
                    let token_bytes = encode_u64(fencing_token);
                    let mut expected_by_session = BTreeMap::<String, Option<u64>>::new();
                    for session in &sessions {
                        let lease = transaction.query_row(
                            "SELECT fencing_token, expires_at_millis FROM raep_ownership_leases WHERE resource = ?1",
                            [session],
                            |row| Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, i64>(1)?)),
                        ).optional()?;
                        let authorized = lease.is_some_and(|(token, expires)| token == token_bytes && expires > now);
                        if !authorized {
                            return Ok(Err(AppendRejection::StaleOwner { token: fencing_token }));
                        }
                        let high_water = transaction.query_row(
                            "SELECT high_water FROM raep_journal_state WHERE session = ?1",
                            [session],
                            |row| row.get::<_, Vec<u8>>(0),
                        ).optional()?;
                        let current = high_water.map(|value| decode_u64_sql(value, "high-water mark")).transpose()?;
                        let next = match current {
                            None => Some(1),
                            Some(high_water) => high_water.checked_add(1),
                        };
                        expected_by_session.insert(session.clone(), next);
                    }

                    for entry in &prepared {
                        let expected = match expected_by_session.get(&entry.session) {
                            Some(Some(expected)) => *expected,
                            Some(None) => return Ok(Err(AppendRejection::SequenceExhausted)),
                            None => 1,
                        };
                        if entry.sequence != expected {
                            return Ok(Err(AppendRejection::NonContiguous {
                                sequence: entry.sequence,
                                expected,
                            }));
                        }
                        expected_by_session.insert(entry.session.clone(), entry.sequence.checked_add(1));
                    }

                    for session in &sessions {
                        transaction.execute(
                            "INSERT OR IGNORE INTO raep_journal_state(session, high_water) VALUES (?1, ?2)",
                            params![session, encode_u64(0).as_slice()],
                        )?;
                    }
                    for entry in &prepared {
                        transaction.execute(
                            "INSERT INTO raep_journal_events(session, sequence, envelope) VALUES (?1, ?2, ?3)",
                            params![entry.session, encode_u64(entry.sequence).as_slice(), entry.envelope],
                        )?;
                        transaction.execute(
                            "UPDATE raep_journal_state SET high_water = ?2 WHERE session = ?1",
                            params![entry.session, encode_u64(entry.sequence).as_slice()],
                        )?;
                        if let Some((execution_id, turn_id, principal)) = &entry.accepted_execution {
                            transaction.execute(
                                "INSERT OR IGNORE INTO raep_pending_executions(resource, execution_id, turn_id, principal)
                                 VALUES (?1, ?2, ?3, ?4)",
                                params![entry.session, execution_id, turn_id, principal],
                            )?;
                        }
                        if let Some((execution_id, turn_id)) = &entry.terminal_execution {
                            transaction.execute(
                                "DELETE FROM raep_pending_executions
                                 WHERE resource = ?1 AND execution_id = ?2 AND turn_id = ?3",
                                params![entry.session, execution_id, turn_id],
                            )?;
                        }
                    }
                    let offset = i64::try_from(limits.max_entries_per_session.get().saturating_sub(1)).unwrap_or(i64::MAX);
                    for session in &sessions {
                        transaction.execute(
                            "DELETE FROM raep_journal_events
                             WHERE session = ?1 AND sequence < (
                                 SELECT sequence FROM raep_journal_events
                                 WHERE session = ?1 ORDER BY sequence DESC LIMIT 1 OFFSET ?2
                             )",
                            params![session, offset],
                        )?;
                    }
                    transaction.commit()?;
                    Ok(Ok(()))
                })
                .await?;
            match outcome {
                Ok(()) => Ok(()),
                Err(AppendRejection::StaleOwner { token }) => {
                    Err(JournalError::StaleOwner { token }.into())
                }
                Err(AppendRejection::NonContiguous { sequence, expected }) => {
                    Err(JournalError::NonContiguous { sequence, expected }.into())
                }
                Err(AppendRejection::SequenceExhausted) => {
                    Err(SqliteAdapterError::SequenceExhausted)
                }
                Err(AppendRejection::SessionLimit { max }) => {
                    Err(SqliteAdapterError::SessionLimit { max })
                }
            }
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
            validate_identifier(session)?;
            let item_limit = max_items.min(self.limits.max_page_items.get());
            let byte_limit = max_bytes.min(self.limits.max_page_bytes.get());
            let query_limit = i64::try_from(item_limit).unwrap_or(i64::MAX);
            let connection = self.connection.clone();
            let session = session.to_owned();
            let query_session = session.clone();
            let after_bytes = encode_u64(after);
            let byte_limit_on_worker = byte_limit;
            let (oldest, newest, rows) = connection.call(move |database| {
                let bounds = database.query_row(
                    "SELECT MIN(sequence), MAX(sequence) FROM raep_journal_events WHERE session = ?1",
                    [&query_session],
                    |row| Ok((row.get::<_, Option<Vec<u8>>>(0)?, row.get::<_, Option<Vec<u8>>>(1)?)),
                )?;
                let mut statement = database.prepare(
                    "SELECT sequence, envelope FROM raep_journal_events
                     WHERE session = ?1 AND sequence > ?2 ORDER BY sequence LIMIT ?3",
                )?;
                let mapped = statement.query_map(params![query_session, after_bytes.as_slice(), query_limit], |row| {
                    Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, String>(1)?))
                })?;
                // Keep only one bounded page in memory. Stop before retaining
                // the first row that would exceed the configured byte cap.
                let mut rows = Vec::new();
                let mut bytes = 0usize;
                for row in mapped {
                    let row = row?;
                    let encoded_bytes = row.1.len();
                    let Some(next_bytes) = bytes.checked_add(encoded_bytes) else { break; };
                    if next_bytes > byte_limit_on_worker { break; }
                    bytes = next_bytes;
                    rows.push((row.0, row.1));
                }
                Ok((bounds.0, bounds.1, rows))
            }).await?;

            let oldest = oldest
                .map(|value| decode_u64(value, "oldest sequence"))
                .transpose()?;
            let newest = newest
                .map(|value| decode_u64(value, "newest sequence"))
                .transpose()?;
            let truncated = oldest
                .zip(after.checked_add(1))
                .is_some_and(|(oldest, requested)| requested < oldest);
            let mut result = Vec::with_capacity(rows.len());
            for (sequence, envelope) in rows {
                let sequence = decode_u64(sequence, "event sequence")?;
                let envelope = serde_json::from_str(&envelope).map_err(|source| {
                    SqliteAdapterError::CorruptEnvelope {
                        session: session.clone(),
                        sequence,
                        source,
                    }
                })?;
                result.push(JournalEntry {
                    session: session.clone(),
                    sequence,
                    envelope,
                    operation_principal: None,
                });
            }
            Ok(JournalWindow {
                entries: result,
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
            validate_identifier(session)?;
            let connection = self.connection.clone();
            let session = session.to_owned();
            let value = connection
                .call(move |database| {
                    database
                        .query_row(
                            "SELECT high_water FROM raep_journal_state WHERE session = ?1",
                            [session],
                            |row| row.get::<_, Vec<u8>>(0),
                        )
                        .optional()
                })
                .await?;
            value
                .map(|value| decode_u64(value, "high-water mark"))
                .transpose()
        })
    }

    fn pending_executions<'a>(
        &'a mut self,
        session: &'a str,
        max_items: usize,
        fencing_token: u64,
    ) -> raep_ports::BoxFuture<'a, Result<Vec<raep_ports::PendingExecution>, Self::Error>> {
        Box::pin(async move {
            validate_identifier(session)?;
            let connection = self.connection.clone();
            let session = session.to_owned();
            let token = encode_u64(fencing_token);
            let clock = self.clock.clone();
            let query_limit = i64::try_from(max_items).unwrap_or(i64::MAX);
            let (authorized, too_many, rows) = connection
                .call(move |database| {
                    let transaction = database.transaction_with_behavior(TransactionBehavior::Deferred)?;
                    let now = clock.now_millis();
                    let lease = transaction
                        .query_row(
                            "SELECT fencing_token, expires_at_millis FROM raep_ownership_leases WHERE resource = ?1",
                            [&session],
                            |row| Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, i64>(1)?)),
                        )
                        .optional()?;
                    let authorized = lease.is_some_and(|(current, expires)| current == token && expires > now);
                    let mut rows = Vec::new();
                    let count = if authorized {
                        transaction.query_row(
                            "SELECT COUNT(*) FROM raep_pending_executions WHERE resource = ?1",
                            [&session],
                            |row| row.get::<_, i64>(0),
                        )?
                    } else {
                        0
                    };
                    let too_many = usize::try_from(count).unwrap_or(usize::MAX) > max_items;
                    if authorized && !too_many && max_items > 0 {
                        let mut statement = transaction.prepare(
                            "SELECT execution_id, turn_id, principal FROM raep_pending_executions
                             WHERE resource = ?1 ORDER BY execution_id, turn_id, principal LIMIT ?2",
                        )?;
                        let mapped = statement.query_map(params![session, query_limit], |row| {
                            Ok((
                                row.get::<_, String>(0)?,
                                row.get::<_, String>(1)?,
                                row.get::<_, String>(2)?,
                            ))
                        })?;
                        for row in mapped {
                            rows.push(row?);
                        }
                    }
                    Ok((authorized, too_many, rows))
                })
                .await?;
            if !authorized {
                return Err(JournalError::StaleOwner {
                    token: fencing_token,
                }
                .into());
            }
            if too_many {
                return Err(JournalError::RecoveryLimit { max: max_items }.into());
            }
            Ok(rows
                .into_iter()
                .map(
                    |(execution_id, turn_id, principal)| raep_ports::PendingExecution {
                        execution_id,
                        turn_id,
                        principal,
                    },
                )
                .collect())
        })
    }

    fn remove<'a>(
        &'a mut self,
        session: &'a str,
    ) -> raep_ports::BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async move {
            validate_identifier(session)?;
            let connection = self.connection.clone();
            let session = session.to_owned();
            connection
                .call(move |database| {
                    let transaction =
                        database.transaction_with_behavior(TransactionBehavior::Immediate)?;
                    transaction.execute(
                        "DELETE FROM raep_journal_state WHERE session = ?1",
                        [&session],
                    )?;
                    transaction.execute(
                        "DELETE FROM raep_ownership_leases WHERE resource = ?1",
                        [&session],
                    )?;
                    transaction.commit()
                })
                .await?;
            Ok(())
        })
    }
}

fn execution_identity(
    envelope: &serde_json::Value,
    expected_type: &str,
) -> Option<(String, String)> {
    if envelope.get("type").and_then(serde_json::Value::as_str) != Some(expected_type) {
        return None;
    }
    Some((
        envelope["payload"]["execution_id"].as_str()?.to_owned(),
        envelope["payload"]["turn_id"].as_str()?.to_owned(),
    ))
}

fn is_terminal_observation(envelope: &serde_json::Value) -> bool {
    let observation = &envelope["payload"]["observation"];
    observation["kind"].as_str() == Some("settled")
        || (observation["kind"].as_str() == Some("lifecycle")
            && observation["phase"].as_str() == Some("settled"))
}
