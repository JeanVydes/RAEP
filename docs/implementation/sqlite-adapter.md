# SQLite journal adapter

`raep-sqlite::SqliteStore` implements `JournalStore`, `OwnershipPort` and
`IdempotencyStore`. `raep_server::DurableJournalAdapter` installs those ports
on the same production `ProtocolServer` used by HTTP and WebSocket. It persists
sequenced events, high-water marks, fencing leases, and bounded operation
reservations and outcomes, plus an index of accepted executions without a
terminal observation. Accepted events and pending-index changes commit in one
transaction. A newly fenced owner changes unfinished operation records to
indeterminate; retries never execute them again automatically. Both HTTP
carriers use this adapter through the same production `ProtocolServer`.

This remains a journal and recovery adapter rather than a complete session
store. It does not persist runtime session aggregates, attachment authority or
the runtime's active execution state. The runtime must keep executions
addressable by the accepted `execution_id` and `turn_id`; the server restores
observation responsibility from the durable pending-execution index. If an
observation attempt fails, the server emits a retryable `OBSERVATION_UNAVAILABLE`
error, retains the execution in that index and retries with bounded backoff.
Reconnect or a later `open_session` also retries any pending executions that
could not obtain a task slot. A deployment without runtime observation can
report the obligation but cannot produce a terminal result until a capable
runtime is installed.

## Storage and commit behavior

The database uses SQLite WAL mode with `synchronous=FULL` and foreign-key
enforcement. A journal append validates its whole batch, ownership token,
sequence continuity, and size bounds before inserting entries and updating
high-water marks in one `BEGIN IMMEDIATE` transaction. A successful future
returns only after SQLite reports the commit. This depends on the SQLite VFS
and local filesystem honoring sync requests. Open fails if SQLite does not
report WAL mode and FULL synchronous mode, so in-memory databases and filesystems
that cannot enable WAL are not accepted. WAL is intended for a local filesystem;
the adapter does not coordinate distributed consensus.

`raep_journal_events` has a composite primary key on `(session, sequence)`.
Sequences and fencing tokens use fixed-width big-endian unsigned values, which
preserve numeric order in SQLite's BLOB range scans. Retention deletes older
event rows but preserves the high-water mark. Session removal deletes event and
operation rows and pending-execution rows; the global fencing counter is
retained so later acquisitions cannot reuse tokens. The idempotency table is
keyed by resource, principal and operation id. Successful and rejected results
retain the canonical request fingerprint; terminal entries are evicted
oldest-first at the per-resource bound. In-flight reservations are never
evicted to make room. The pending-execution index is updated in the same append
transaction as `USER_INPUT_ACCEPTED` and terminal `EXECUTION_OBSERVATION` events,
so restart recovery does not scan evicted journal history.

Each `SqliteStore` owns one SQLite worker connection through `tokio-rusqlite`.
Operations on that handle are serialized without blocking an async executor
thread. Other handles and processes coordinate writers using SQLite
transactions. The busy timeout defaults to five seconds.
Limits and clock configuration are supplied per handle and are not stored in
the database. Every instance sharing a file must use compatible limits and a
consistent Unix-millisecond clock; a handle configured with a lower retention
limit can delete rows another handle would otherwise retain. With the same
clock, SQLite serializes each lease check and journal transaction across
handles, so takeover fencing applies to writers using the same database file.

## Default bounds

| Bound | Default | Behavior |
| --- | ---: | --- |
| Distinct sessions/resources | 10,000 | New session or lease acquisition fails at capacity; no implicit eviction. |
| Retained events per session | 10,000 | Oldest rows are removed after append; high-water remains. |
| Retained idempotency records per session | 10,000 | Oldest terminal results are evicted; in-flight reservations remain. The effective server bound may be lower. |
| Pending executions returned by recovery | server-configured (default 1,024) | Recovery fails explicitly if the durable set exceeds the requested bound; it never silently truncates outstanding work. |
| Encoded JSON envelope | 1 MiB | Oversized append is rejected before its transaction. |
| Append batch | 1,000 entries / 4 MiB | Batch is rejected before its transaction if either bound is exceeded. |
| Replay page | 1,000 entries / 4 MiB | Requested limits are clamped to these maxima; reads use the sequence index and stop when either bound is reached. |
| SQLite writer wait | 5 seconds | Longer contention returns the SQLite busy error. |

All limits are configurable through `SqliteLimits`. The envelope byte count is
the UTF-8 size of serialized JSON. The replay byte cap also measures the
serialized stored envelope. A page whose first item cannot fit its requested
byte cap is empty; the caller can retry with a larger limit.

## Ownership and restart

Lease expiry is evaluated against `Clock::now_millis()` at the start of each
lease or append transaction. The default `open` uses the system Unix clock;
`open_with_clock` allows a deployment to supply its clock authority. TTL must
be positive and fit the Unix-millisecond range. A different owner cannot take
an unexpired lease. Every successful acquisition or renewal advances the
database-wide fencing counter. Release deletes only a matching resource/token
pair, so releasing an older lease does not release its successor.

`close` awaits worker shutdown and can be used as a restart boundary. The
integration test closes and reopens the same on-disk database and checks that
replay entries, high-water state, lease ownership, and token fencing remain
consistent.

Schema version 4 is initialized on first open. Version 1 gains the idempotency
table, version 1 or 2 gains the pending-execution index, and version 1 through
3 gains principal ownership on pending execution records through additive
migrations. This crate rejects a database with a newer schema version.
Deployments must back up the database and own the operational lifecycle.

`raep-conformance/tests/durable_process_restart.rs` starts separate operating
system processes for seed and recovery. The recovery process opens the same
SQLite file, resumes observation from the runtime's durable state, reconnects
over WebSocket, replays events, reconciles a terminal observation, replays the
same idempotent command without re-submitting it, and acknowledges the replay.

## Contract limitation

`JournalStore::append` accepts one fencing token for a batch, while
`OwnershipPort` returns a distinct increasing token on each resource
acquisition. Therefore a batch spanning independently owned sessions cannot
pass fencing for every session. This adapter explicitly rejects
cross-session batches; its safe append unit is a single session. The port
contract should be clarified before relying on cross-session batches.
