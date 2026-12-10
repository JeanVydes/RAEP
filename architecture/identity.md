# Identity

**Authoritative owner:** `raep-types::ids` for wire identifiers,
`raep-http::auth` for authenticated identity, `raep-server::attachments` for
attachment identity.

## The distinct identities

| Identity | Meaning | Lifetime | Grants authority? |
| --- | --- | --- | --- |
| Principal | Authenticated subject (user or service), optionally tenant-scoped | Credential lifetime | No; it is only an input to authorization |
| Client | One logical client instance (a UI process) | Application lifetime | No |
| Connection | One physical carrier connection | Socket lifetime | No |
| Attachment | One client's attachment to one session, in a mode | Attach to detach | Only the documented controller authority |
| Session | One logical interaction resource | Until closed/retained | No |
| Execution | One unit of agent work | Until settled and retained | No |
| Turn | One conventional input-to-terminal interaction | Until terminal | No |
| Job | One detached background work item | Until finished and retained | No |
| Frame | One envelope | One message | No |
| Operation | One admitted request, identified by principal + resource + operation id | Idempotency retention | No |
| Event stream | One session's ordered event sequence | Session lifetime | No |
| History revision | One immutable position of a resource's history | Until superseded | No |

## Rules

- An identifier never grants authority. Knowing a session id does not let a
  caller attach; that needs an authorization decision.
- A client-supplied identifier is not authenticated identity. The `session_id`
  or `agent_id` in a frame is a claim; the server derives the principal from
  the credential.
- A transport connection is not a session: one connection may attach to
  several sessions, and a session outlives every connection.
- A session identifier is not an attachment identifier: two clients on one
  session have different attachment ids and possibly different authority.
- An operation identifier is not a frame identifier: a retried operation
  resends a frame with the same id, but one operation may produce many
  answer frames.
- Foreign identifiers answer `NOT_FOUND`, never `FORBIDDEN`, so existence
  cannot be probed.

## Generation and lifetime

- Identifiers are at least 128 bits of entropy (the RFC requires it for
  session ids); the reference implementation generates UUIDv4 text and the
  wire type accepts any bounded opaque string.
- Attachment reservations have a generation: a stale reservation can never
  be granted after a newer one.
- Operation admission entries have a generation so a stale reservation never
  settles a newer operation.
- Stream generations let a client detect a replaced stream while keeping its
  cursor.

## Verification

`raep-server/tests/protocol.rs` (principal-bound admission, takeover
reservation), `raep-client/tests/client.rs` (correlation, stream generation),
and the security regression suite `raep-http/tests/security.rs`.
