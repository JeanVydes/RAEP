use crate::schema::{
    decode_u64_sql, encode_u64, exists_in_store, session_count, validate_identifier,
};
use crate::{SqliteAdapterError, SqliteStore};
use raep_ports::{OwnershipLease, OwnershipPort};
use tokio_rusqlite::rusqlite::{params, OptionalExtension, TransactionBehavior};

enum AcquireOutcome {
    Acquired(OwnershipLease),
    Held {
        owner: String,
        expires_at_millis: i64,
    },
    SessionLimit {
        max: usize,
    },
    TokenExhausted,
    DeadlineOverflow,
}

impl OwnershipPort for SqliteStore {
    type Error = SqliteAdapterError;

    fn acquire<'a>(
        &'a mut self,
        resource: &'a str,
        owner: &'a str,
        ttl_millis: i64,
    ) -> raep_ports::BoxFuture<'a, Result<OwnershipLease, Self::Error>> {
        Box::pin(async move {
            validate_identifier(resource)?;
            validate_identifier(owner)?;
            if ttl_millis <= 0 {
                return Err(SqliteAdapterError::InvalidTtl { ttl_millis });
            }
            let connection = self.connection.clone();
            let resource = resource.to_owned();
            let owner = owner.to_owned();
            let limits = self.limits.clone();
            let clock = self.clock.clone();
            let outcome = connection.call(move |database| {
                let transaction = database.transaction_with_behavior(TransactionBehavior::Immediate)?;
                let now = clock.now_millis();
                let Some(expires_at_millis) = now.checked_add(ttl_millis) else {
                    return Ok(AcquireOutcome::DeadlineOverflow);
                };

                let held = transaction.query_row(
                    "SELECT owner, fencing_token, expires_at_millis FROM raep_ownership_leases WHERE resource = ?1",
                    [&resource],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?, row.get::<_, i64>(2)?)),
                ).optional()?;
                if let Some((held_owner, _, expires)) = &held {
                    if *expires > now && held_owner != &owner {
                        return Ok(AcquireOutcome::Held {
                            owner: held_owner.clone(),
                            expires_at_millis: *expires,
                        });
                    }
                }

                if !exists_in_store(&transaction, &resource)?
                    && session_count(&transaction)? >= limits.max_sessions.get()
                {
                    return Ok(AcquireOutcome::SessionLimit { max: limits.max_sessions.get() });
                }
                let current = transaction.query_row(
                    "SELECT value FROM raep_fencing_counter WHERE singleton = 1",
                    [],
                    |row| row.get::<_, Vec<u8>>(0),
                )?;
                let current = decode_u64_sql(current, "fencing counter")?;
                let Some(fencing_token) = current.checked_add(1) else {
                    return Ok(AcquireOutcome::TokenExhausted);
                };
                transaction.execute(
                    "UPDATE raep_fencing_counter SET value = ?1 WHERE singleton = 1",
                    [encode_u64(fencing_token).as_slice()],
                )?;
                transaction.execute(
                    "INSERT INTO raep_ownership_leases(resource, owner, fencing_token, expires_at_millis)
                     VALUES (?1, ?2, ?3, ?4)
                     ON CONFLICT(resource) DO UPDATE SET owner = excluded.owner,
                         fencing_token = excluded.fencing_token,
                         expires_at_millis = excluded.expires_at_millis",
                    params![resource, owner, encode_u64(fencing_token).as_slice(), expires_at_millis],
                )?;
                transaction.commit()?;
                Ok(AcquireOutcome::Acquired(OwnershipLease {
                    resource,
                    owner,
                    fencing_token,
                    expires_at_millis,
                }))
            }).await?;
            match outcome {
                AcquireOutcome::Acquired(lease) => Ok(lease),
                AcquireOutcome::Held {
                    owner,
                    expires_at_millis,
                } => Err(SqliteAdapterError::LeaseHeld {
                    owner,
                    expires_at_millis,
                }),
                AcquireOutcome::SessionLimit { max } => {
                    Err(SqliteAdapterError::SessionLimit { max })
                }
                AcquireOutcome::TokenExhausted => Err(SqliteAdapterError::SequenceExhausted),
                AcquireOutcome::DeadlineOverflow => Err(SqliteAdapterError::DeadlineOverflow),
            }
        })
    }

    fn release<'a>(
        &'a mut self,
        lease: &'a OwnershipLease,
    ) -> raep_ports::BoxFuture<'a, Result<(), Self::Error>> {
        Box::pin(async move {
            validate_identifier(&lease.resource)?;
            validate_identifier(&lease.owner)?;
            let connection = self.connection.clone();
            let resource = lease.resource.clone();
            let token = encode_u64(lease.fencing_token);
            connection
                .call(move |database| {
                    database.execute(
                    "DELETE FROM raep_ownership_leases WHERE resource = ?1 AND fencing_token = ?2",
                    params![resource, token.as_slice()],
                )?;
                    Ok(())
                })
                .await?;
            Ok(())
        })
    }
}
