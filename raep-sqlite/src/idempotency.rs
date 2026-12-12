use crate::schema::{encode_u64, validate_identifier};
use crate::{SqliteAdapterError, SqliteStore};
use raep_core::{Fingerprint, OperationKey};
use raep_ports::{DurableAdmission, IdempotencyStore};
use serde_json::Value;
use tokio_rusqlite::rusqlite::{params, OptionalExtension, TransactionBehavior};

enum ReserveOutcome {
    Admission(DurableAdmission),
    Capacity { max: usize },
}

impl IdempotencyStore for SqliteStore {
    type Error = SqliteAdapterError;

    fn reserve<'a>(
        &'a mut self,
        key: &'a OperationKey,
        fingerprint: &'a Fingerprint,
        fencing_token: u64,
    ) -> raep_ports::BoxFuture<'a, Result<DurableAdmission, Self::Error>> {
        Box::pin(async move {
            validate_key(key)?;
            let connection = self.connection.clone();
            let resource = key.resource().to_owned();
            let principal = key.principal().to_owned();
            let operation = key.operation().to_owned();
            let fingerprint = fingerprint.as_str().to_owned();
            let token = encode_u64(fencing_token);
            let clock = self.clock.clone();
            let limit = self.limits.max_operation_entries_per_session.get();
            let outcome = connection
                .call(move |database| {
                    let transaction =
                        database.transaction_with_behavior(TransactionBehavior::Immediate)?;
                    let now = clock.now_millis();
                    ensure_owner(&transaction, &resource, &token, now)?;
                    let existing = transaction
                        .query_row(
                            "SELECT fingerprint, state, outcome FROM raep_idempotency_records
                             WHERE resource = ?1 AND principal = ?2 AND operation_id = ?3",
                            params![resource, principal, operation],
                            |row| {
                                Ok((
                                    row.get::<_, String>(0)?,
                                    row.get::<_, i64>(1)?,
                                    row.get::<_, Option<String>>(2)?,
                                ))
                            },
                        )
                        .optional()?;
                    if let Some((stored_fingerprint, state, outcome)) = existing {
                        let admission = if stored_fingerprint != fingerprint {
                            DurableAdmission::Conflict
                        } else {
                            match state {
                                0 => DurableAdmission::InFlight,
                                1 | 2 => {
                                    let outcome = outcome.ok_or_else(|| {
                                        tokio_rusqlite::rusqlite::Error::InvalidQuery
                                    })?;
                                    let outcome = serde_json::from_str(&outcome).map_err(|error| {
                                        tokio_rusqlite::rusqlite::Error::FromSqlConversionFailure(
                                            2,
                                            tokio_rusqlite::rusqlite::types::Type::Text,
                                            Box::new(error),
                                        )
                                    })?;
                                    DurableAdmission::Replayed { outcome }
                                }
                                3 => DurableAdmission::Indeterminate,
                                _ => return Err(tokio_rusqlite::rusqlite::Error::InvalidQuery),
                            }
                        };
                        transaction.commit()?;
                        return Ok(ReserveOutcome::Admission(admission));
                    }
                    let count: i64 = transaction.query_row(
                        "SELECT COUNT(*) FROM raep_idempotency_records WHERE resource = ?1",
                        [&resource],
                        |row| row.get(0),
                    )?;
                    let count = usize::try_from(count).unwrap_or(usize::MAX);
                    if count >= limit {
                        let excess = count.saturating_sub(limit).saturating_add(1);
                        let excess = i64::try_from(excess).unwrap_or(i64::MAX);
                        transaction.execute(
                            "DELETE FROM raep_idempotency_records
                             WHERE resource = ?1 AND (principal, operation_id) IN (
                                 SELECT principal, operation_id FROM raep_idempotency_records
                                 WHERE resource = ?1 AND state != 0
                                 ORDER BY recorded_at_millis, principal, operation_id LIMIT ?2
                             )",
                            params![resource, excess],
                        )?;
                        let remaining: i64 = transaction.query_row(
                            "SELECT COUNT(*) FROM raep_idempotency_records WHERE resource = ?1",
                            [&resource],
                            |row| row.get(0),
                        )?;
                        if usize::try_from(remaining).unwrap_or(usize::MAX) >= limit {
                            return Ok(ReserveOutcome::Capacity { max: limit });
                        }
                    }
                    transaction.execute(
                        "INSERT INTO raep_idempotency_records
                         (resource, principal, operation_id, fingerprint, state, outcome, recorded_at_millis)
                         VALUES (?1, ?2, ?3, ?4, 0, NULL, NULL)",
                        params![resource, principal, operation, fingerprint],
                    )?;
                    transaction.commit()?;
                    Ok(ReserveOutcome::Admission(DurableAdmission::Reserved))
                })
                .await?;
            match outcome {
                ReserveOutcome::Admission(admission) => Ok(admission),
                ReserveOutcome::Capacity { max } => {
                    Err(SqliteAdapterError::IdempotencyCapacity { max })
                }
            }
        })
    }

    fn settle<'a>(
        &'a mut self,
        key: &'a OperationKey,
        fingerprint: &'a Fingerprint,
        outcome: &'a Value,
        accepted: bool,
        recorded_at_millis: i64,
        fencing_token: u64,
    ) -> raep_ports::BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async move {
            validate_key(key)?;
            let outcome = serde_json::to_string(outcome)
                .map_err(SqliteAdapterError::CorruptOperationOutcome)?;
            if outcome.len() > self.limits.max_entry_bytes.get() {
                return Err(SqliteAdapterError::OperationOutcomeTooLarge {
                    bytes: outcome.len(),
                    max_bytes: self.limits.max_entry_bytes.get(),
                });
            }
            let connection = self.connection.clone();
            let resource = key.resource().to_owned();
            let principal = key.principal().to_owned();
            let operation = key.operation().to_owned();
            let fingerprint = fingerprint.as_str().to_owned();
            let token = encode_u64(fencing_token);
            let state = if accepted { 1 } else { 2 };
            let clock = self.clock.clone();
            connection
                .call(move |database| {
                    let transaction =
                        database.transaction_with_behavior(TransactionBehavior::Immediate)?;
                    let now = clock.now_millis();
                    ensure_owner(&transaction, &resource, &token, now)?;
                    let changed = transaction.execute(
                        "UPDATE raep_idempotency_records
                         SET state = ?4, outcome = ?5, recorded_at_millis = ?6
                         WHERE resource = ?1 AND principal = ?2 AND operation_id = ?3
                           AND fingerprint = ?7 AND state = 0",
                        params![
                            resource,
                            principal,
                            operation,
                            state,
                            outcome,
                            recorded_at_millis,
                            fingerprint
                        ],
                    )?;
                    if changed != 1 {
                        return Err(tokio_rusqlite::rusqlite::Error::InvalidQuery);
                    }
                    transaction.commit()?;
                    Ok(())
                })
                .await?;
            Ok(())
        })
    }

    fn mark_indeterminate<'a>(
        &'a mut self,
        key: &'a OperationKey,
        fingerprint: &'a Fingerprint,
        fencing_token: u64,
    ) -> raep_ports::BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async move {
            validate_key(key)?;
            let connection = self.connection.clone();
            let resource = key.resource().to_owned();
            let principal = key.principal().to_owned();
            let operation = key.operation().to_owned();
            let fingerprint = fingerprint.as_str().to_owned();
            let token = encode_u64(fencing_token);
            let clock = self.clock.clone();
            connection
                .call(move |database| {
                    let transaction =
                        database.transaction_with_behavior(TransactionBehavior::Immediate)?;
                    let now = clock.now_millis();
                    ensure_owner(&transaction, &resource, &token, now)?;
                    transaction.execute(
                        "UPDATE raep_idempotency_records
                         SET state = 3, outcome = NULL, recorded_at_millis = ?4
                         WHERE resource = ?1 AND principal = ?2 AND operation_id = ?3
                           AND fingerprint = ?5 AND state = 0",
                        params![resource, principal, operation, now, fingerprint],
                    )?;
                    transaction.commit()?;
                    Ok(())
                })
                .await?;
            Ok(())
        })
    }

    fn recover<'a>(
        &'a mut self,
        resource: &'a str,
        max_items: usize,
        fencing_token: u64,
    ) -> raep_ports::BoxFuture<'a, Result<usize, Self::Error>> {
        Box::pin(async move {
            validate_identifier(resource)?;
            if max_items == 0 {
                return Err(SqliteAdapterError::IdempotencyCapacity { max: 0 });
            }
            let connection = self.connection.clone();
            let resource = resource.to_owned();
            let token = encode_u64(fencing_token);
            let clock = self.clock.clone();
            let max_items = i64::try_from(max_items).unwrap_or(i64::MAX);
            connection
                .call(move |database| {
                    let transaction =
                        database.transaction_with_behavior(TransactionBehavior::Immediate)?;
                    let now = clock.now_millis();
                    ensure_owner(&transaction, &resource, &token, now)?;
                    let count: i64 = transaction.query_row(
                        "SELECT COUNT(*) FROM raep_idempotency_records WHERE resource = ?1",
                        [&resource],
                        |row| row.get(0),
                    )?;
                    let in_flight: i64 = transaction.query_row(
                        "SELECT COUNT(*) FROM raep_idempotency_records
                         WHERE resource = ?1 AND state = 0",
                        [&resource],
                        |row| row.get(0),
                    )?;
                    if in_flight > max_items {
                        return Err(tokio_rusqlite::rusqlite::Error::InvalidQuery);
                    }
                    let excess = count.saturating_sub(max_items);
                    if excess > 0 {
                        transaction.execute(
                            "DELETE FROM raep_idempotency_records
                             WHERE resource = ?1 AND (principal, operation_id) IN (
                                 SELECT principal, operation_id FROM raep_idempotency_records
                                 WHERE resource = ?1 AND state != 0
                                 ORDER BY recorded_at_millis, principal, operation_id LIMIT ?2
                             )",
                            params![resource, excess],
                        )?;
                    }
                    let changed = transaction.execute(
                        "UPDATE raep_idempotency_records
                         SET state = 3, outcome = NULL, recorded_at_millis = ?2
                         WHERE resource = ?1 AND state = 0",
                        params![resource, now],
                    )?;
                    transaction.commit()?;
                    Ok(changed)
                })
                .await
                .map_err(Into::into)
        })
    }

    fn remove<'a>(
        &'a mut self,
        resource: &'a str,
        fencing_token: u64,
    ) -> raep_ports::BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async move {
            validate_identifier(resource)?;
            let connection = self.connection.clone();
            let resource = resource.to_owned();
            let token = encode_u64(fencing_token);
            let clock = self.clock.clone();
            connection
                .call(move |database| {
                    let transaction =
                        database.transaction_with_behavior(TransactionBehavior::Immediate)?;
                    let now = clock.now_millis();
                    ensure_owner(&transaction, &resource, &token, now)?;
                    transaction.execute(
                        "DELETE FROM raep_idempotency_records WHERE resource = ?1",
                        [&resource],
                    )?;
                    transaction.commit()?;
                    Ok(())
                })
                .await?;
            Ok(())
        })
    }
}

fn validate_key(key: &OperationKey) -> Result<(), SqliteAdapterError> {
    validate_identifier(key.resource())?;
    validate_identifier(key.principal())?;
    validate_identifier(key.operation())
}

fn ensure_owner(
    transaction: &tokio_rusqlite::rusqlite::Transaction<'_>,
    resource: &str,
    token: &[u8; 8],
    now: i64,
) -> Result<(), tokio_rusqlite::rusqlite::Error> {
    let authorized = transaction
        .query_row(
            "SELECT fencing_token, expires_at_millis FROM raep_ownership_leases WHERE resource = ?1",
            [resource],
            |row| Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, i64>(1)?)),
        )
        .optional()?
        .is_some_and(|(current_token, expires)| current_token == token && expires > now);
    if authorized {
        Ok(())
    } else {
        Err(tokio_rusqlite::rusqlite::Error::InvalidQuery)
    }
}
