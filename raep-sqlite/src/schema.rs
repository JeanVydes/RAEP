use crate::SqliteAdapterError;
use std::time::Duration;
use tokio_rusqlite::rusqlite::{types::Type, Connection, Error as DbError};

pub(crate) const SCHEMA_VERSION: i64 = 4;

pub(crate) struct Configuration {
    pub(crate) version: i64,
    pub(crate) journal_mode: String,
    pub(crate) synchronous: i64,
}

pub(crate) fn configure(
    connection: &Connection,
    busy_timeout: Duration,
) -> Result<Configuration, tokio_rusqlite::rusqlite::Error> {
    connection.busy_timeout(busy_timeout)?;
    connection.pragma_update(None, "journal_mode", "WAL")?;
    connection.pragma_update(None, "synchronous", "FULL")?;
    connection.pragma_update(None, "foreign_keys", "ON")?;

    let journal_mode: String =
        connection.pragma_query_value(None, "journal_mode", |row| row.get(0))?;
    let synchronous: i64 = connection.pragma_query_value(None, "synchronous", |row| row.get(0))?;
    let version: i64 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    Ok(Configuration {
        version,
        journal_mode,
        synchronous,
    })
}

pub(crate) fn initialize(
    connection: &Connection,
    version: i64,
) -> Result<(), tokio_rusqlite::rusqlite::Error> {
    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS raep_journal_state (
             session TEXT PRIMARY KEY NOT NULL,
             high_water BLOB NOT NULL CHECK(length(high_water) = 8)
         ) WITHOUT ROWID;
         CREATE TABLE IF NOT EXISTS raep_journal_events (
             session TEXT NOT NULL REFERENCES raep_journal_state(session) ON DELETE CASCADE,
             sequence BLOB NOT NULL CHECK(length(sequence) = 8),
             envelope TEXT NOT NULL,
             PRIMARY KEY(session, sequence)
         ) WITHOUT ROWID;
         CREATE TABLE IF NOT EXISTS raep_ownership_leases (
             resource TEXT PRIMARY KEY NOT NULL,
             owner TEXT NOT NULL,
             fencing_token BLOB NOT NULL CHECK(length(fencing_token) = 8),
             expires_at_millis INTEGER NOT NULL
         ) WITHOUT ROWID;
         CREATE TABLE IF NOT EXISTS raep_fencing_counter (
             singleton INTEGER PRIMARY KEY NOT NULL CHECK(singleton = 1),
             value BLOB NOT NULL CHECK(length(value) = 8)
         );
         INSERT OR IGNORE INTO raep_fencing_counter(singleton, value)
             VALUES (1, X'0000000000000000');",
    )?;
    if version < 2 {
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS raep_idempotency_records (
                 resource TEXT NOT NULL,
                 principal TEXT NOT NULL,
                 operation_id TEXT NOT NULL,
                 fingerprint TEXT NOT NULL,
                 state INTEGER NOT NULL CHECK(state BETWEEN 0 AND 3),
                 outcome TEXT,
                 recorded_at_millis INTEGER,
                 PRIMARY KEY(resource, principal, operation_id),
                 CHECK((state IN (0, 3) AND outcome IS NULL) OR
                       (state IN (1, 2) AND outcome IS NOT NULL))
             ) WITHOUT ROWID;
             CREATE INDEX IF NOT EXISTS raep_idempotency_retention
                 ON raep_idempotency_records(resource, state, recorded_at_millis);",
        )?;
    }
    if version < 3 {
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS raep_pending_executions (
                 resource TEXT NOT NULL REFERENCES raep_journal_state(session) ON DELETE CASCADE,
                 execution_id TEXT NOT NULL,
                 turn_id TEXT NOT NULL,
                 PRIMARY KEY(resource, execution_id, turn_id)
             ) WITHOUT ROWID;",
        )?;
    }
    if version < 4 {
        connection.execute_batch(
            "ALTER TABLE raep_pending_executions
                 RENAME TO raep_pending_executions_v3;
             CREATE TABLE raep_pending_executions (
                 resource TEXT NOT NULL REFERENCES raep_journal_state(session) ON DELETE CASCADE,
                 execution_id TEXT NOT NULL,
                 turn_id TEXT NOT NULL,
                 principal TEXT NOT NULL,
                 PRIMARY KEY(resource, execution_id, turn_id, principal)
             ) WITHOUT ROWID;
             INSERT INTO raep_pending_executions(resource, execution_id, turn_id, principal)
                 SELECT resource, execution_id, turn_id, '' FROM raep_pending_executions_v3;
             DROP TABLE raep_pending_executions_v3;",
        )?;
    }
    if version < SCHEMA_VERSION {
        connection.pragma_update(None, "user_version", SCHEMA_VERSION)?;
    }
    Ok(())
}

pub(crate) fn validate_identifier(value: &str) -> Result<(), SqliteAdapterError> {
    if value.is_empty() || value.chars().count() > 128 || value.chars().any(char::is_control) {
        return Err(SqliteAdapterError::InvalidIdentifier);
    }
    Ok(())
}

pub(crate) fn encode_u64(value: u64) -> [u8; 8] {
    value.to_be_bytes()
}

pub(crate) fn decode_u64(value: Vec<u8>, field: &'static str) -> Result<u64, SqliteAdapterError> {
    let bytes: [u8; 8] = value
        .try_into()
        .map_err(|_| SqliteAdapterError::CorruptValue { field })?;
    Ok(u64::from_be_bytes(bytes))
}

pub(crate) fn session_count(connection: &Connection) -> Result<usize, DbError> {
    let count: i64 = connection.query_row(
        "SELECT COUNT(*) FROM (
             SELECT session AS resource FROM raep_journal_state
             UNION
             SELECT resource FROM raep_ownership_leases
         )",
        [],
        |row| row.get(0),
    )?;
    usize::try_from(count).map_err(|_| DbError::IntegralValueOutOfRange(0, count))
}

pub(crate) fn exists_in_store(connection: &Connection, resource: &str) -> Result<bool, DbError> {
    connection.query_row(
        "SELECT EXISTS(
                 SELECT 1 FROM raep_journal_state WHERE session = ?1
                 UNION ALL
                 SELECT 1 FROM raep_ownership_leases WHERE resource = ?1
             )",
        [resource],
        |row| row.get(0),
    )
}

pub(crate) fn decode_u64_sql(value: Vec<u8>, field: &'static str) -> Result<u64, DbError> {
    let bytes: [u8; 8] = value.try_into().map_err(|_| {
        DbError::FromSqlConversionFailure(
            0,
            Type::Blob,
            Box::new(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("invalid {field} encoding"),
            )),
        )
    })?;
    Ok(u64::from_be_bytes(bytes))
}
