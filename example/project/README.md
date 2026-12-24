# A copy editor in two processes

This is a small application, not a protocol simulator. A local agent offers
to uppercase a line of text. The client approves one edit and cancels the
next. No model credentials, provider SDK, conformance runtime or database
are involved. Both binaries use the same public crates as an external
application. Run from the RAEP workspace root:

```sh
cargo test --locked -p raep-example --test walkthrough
```

That target is part of the workspace tests in CI. It launches a fresh server
and an independent client for each network binding in two modes: scripted
decisions and real stdin sent only after each corresponding prompt. It checks
the two operation results, the approved edit and replay of exactly the
unconfirmed cancellation. The listener announces
its ephemeral loopback address only after binding. A failed assertion or
deadline reaps the children. No fixed ports or startup sleeps are needed.

## Run one binding by hand

In one shell, build the two binaries and create a disposable local token.
Run exactly one walkthrough per server. The example deliberately accepts
one owner, one session and at most eight drafts for the life of the process.

```sh
cargo build --locked -p raep-example --bins
unset RAEP_DEMO_INTERACTIVE
export RAEP_DEMO_TOKEN="$(openssl rand -hex 24)"
cargo run --locked -p raep-example --bin agent &
agent_pid=$!
```

Copy the printed origin, including its **actual** port. In the same shell:

```sh
read -r origin
# Paste the printed http://127.0.0.1:PORT and press Enter.
cargo run --locked -p raep-example --bin client -- "$origin" ws
kill "$agent_pid"
wait "$agent_pid" || true
unset RAEP_DEMO_TOKEN
```

Repeat with a new server and replace `ws` with `sse` for HTTP commands and
server-sent observations. Expect `Approved edit: → CAFÉ`, then a replayed
cancellation and `Walkthrough complete.` The demonstration token is for
loopback only. Never send it to an unverified origin. Deploy a real
credential verifier, expiry and authenticated TLS outside this example.

## Supply the two decisions from a terminal

For a fresh server, run the client above with `RAEP_DEMO_INTERACTIVE=1`:

```sh
RAEP_DEMO_INTERACTIVE=1 cargo run --locked -p raep-example --bin client -- "$origin" ws
```

Type `approve` at the first prompt, then `cancel` at the second. Use `sse`
instead of `ws` for HTTP/SSE. Other input stops the walkthrough without
sending that decision. Respond promptly: the carrier deadline and the
45-second overall limit still apply. With the variable unset, a task
supplies those choices automatically.

[decide](src/bin/client/conversation.rs) races a pending
`receive_selectable()` against input from a separate thread. The editor
is quiet while waiting for approval. Unexpected activity invalidates this
demo's decision; it is not silently confirmed. When input wins, the same
client sends the command to completion before resuming observation. The
later reconnect is a separate replay demonstration, not needed for input.

## Read the application

- [Agent composition](src/bin/agent/main.rs): supply six host ports, a
  bounded operation registry, a presentation provider, the authorizer and
  the authenticator. The same server serves both bindings.
- [Access](src/bin/agent/access.rs) and [editor state](src/bin/agent/editor.rs):
  a credential establishes a principal. Policy checks the requested action;
  the editor checks actual membership. An extension is not a control grant.
- [Draft](src/bin/agent/work.rs) and [observation source](src/bin/agent/editor/observation.rs):
  a submitted line opens a time-limited approval. An answer or cancellation
  wakes a waiting reader. The host can reread a checkpoint without consuming
  it. Host checkpoints are unrelated to client ACKs.
- [Extensions](src/bin/agent/extensions.rs): typed `editor.count` counts
  Unicode scalar values; dynamic `editor.highlight` accepts a bounded JSON
  object and publishes a JSON Schema result contract. The presentation
  provider points at the count contract. A view never executes an action.
- [External client](src/bin/client/main.rs): choose the network carrier,
  negotiate presentation, discover exact contracts, create a session,
  validate the view and invoke both operations. The two processes share no
  Rust application code.
- [Live conversation](src/bin/client/conversation.rs): receipts and events
  may arrive in either order. Acknowledge only applied observations.
  `raep_reference::MessageAssembler` handles the initial part and UTF-8 delta. Automatic
  approval here applies only to the known harmless transformation. The
  second draft receives cancellation instead. The example intentionally
  leaves its terminal observation unconfirmed, reconnects as an observer
  and checks that the identical event is replayed before confirming it.
  This demonstrates connection recovery, **not** recovery after server loss.

## Replacing an existing harness adapter

Keep the application’s agent loop, session records, tool effects, permissions,
credentials, projections, storage and user decisions. Implement the public
ports against those owners rather than copying the example notebook. Supply
stable invocation receipts and reject changes to the same key. Tie effects
to recoverable host records when a crash could make their outcome uncertain.
For cross-process recovery install an external `DurableSessionJournal` and
verify it with the reusable journal suite. Volatile example receipts do not
make external effects exactly once.

Remove duplicate protocol framing, negotiation, request correlation,
sequence allocation, replay windows, cursor bookkeeping, attachment
authority, deduplication and reconnect algorithms. Use `raep-net` with
`raep-client` for network I/O and delivery. Keep a single reader, apply each
observation before confirmation and let the application decide when to
persist its projection. On a real retention gap, rebuild from an authorized
snapshot or another trusted boundary. Never treat a high-water mark as
proof of application or resubmit ambiguous work with a fresh identity.
