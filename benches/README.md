# RAEP measurements

Run from the workspace root on the candidate being evaluated:

```sh
cargo bench --locked -p raep-benches --bench delivery -- --test
cargo bench --locked -p raep-benches --bench delivery
cargo bench --locked -p raep-benches --bench delivery -- v2/websocket_loopback
```

The first command exercises each workload once; **it is not a timing run**.
Use the second for the full suite or the last for a filtered run. Add
`--offline` before the separator when dependencies are already cached.
Record the exact commit, dirty state, lockfile hash, Rust version, CPU, OS,
power policy, load, features, Cargo profile and command alongside the Criterion
output. Run timing jobs alone. Criterion stores its estimates under the Cargo
target directory. See the [published RAEP 3.0 baseline](../docs/implementation/benchmarks.md).

The default profile uses ten samples, 250 ms warmup and a two-second measurement
target per case. Criterion may extend short runs. Tokio uses four worker threads
for asynchronous workloads. A failed call or unexpected result invalidates the
run rather than producing a fast sample for a rejected request.

## What one iteration measures

| Group under `v2/` | Measured work |
| --- | --- |
| `codec` | Encode or decode 5,000 typed JSON frames separately. The input envelopes and encoded source bytes are prepared before timing. Throughput counts encoded bytes. |
| `validation` | Validate one valid or invalid output of the registered distance operation with its compiled schema. Registration and schema compilation excluded. |
| `admission` | Canonical receipt construction (including hashing) timed separately from admission of a cloned receipt through the server pipeline: in-flight identity, conflicting contents or completed outcome. Excludes authorization and host effects. |
| `sequencing` | Allocate 1,000, 10,000 or 100,000 checked sequence numbers with the core primitive. This is not committed publication. |
| `publication` | Create one stream and prepare and publish 100, 1,000 or 10,000 extension events through SessionDelivery, including envelope IDs, size checks and retention. No durable I/O. |
| `replay` | Read and clone the entire retained window from origin for 100, 1,000 or 10,000 events. Initial population excluded. |
| `client` | Accept and application-confirm 1,000 ordered events on a fresh StreamTracker; excludes transport, JSON and ACK writes. |
| `memory_journal/append_retained_256` | Construct and append one event against a fenced journal with a full 256-entry window. |
| `memory_journal/recover_5000` | 1, 4 or 16 concurrent recovery calls on the same 5,000-event stream. Includes task scheduling, adapter locking, byte accounting and copying. Not network fanout. |
| `memory_journal/mixed_4_writes` | Four writes alternating a hot session and rotating secondary sessions, then 1, 4 or 16 sequential tail reads of 256 rows each. Population: 1, 8 or 32 sessions, all seeded before timing. |
| `websocket_loopback/discover_round_trip` | A public discovery request through client, carrier, authenticated server dispatch and reference runtime, ending at the correlated response. Not an isolated function-call time. |
| `websocket_loopback/submit_stream_ack` | One real input, correlated receipt, seven application-confirmed events including a text delta and successful terminal observation, and the final ACK write. |
| `websocket_loopback/fanout_*` | Same exchange with 1, 4 or 16 additional attached observers. All peers must see the same execution and complete processing. |
| `websocket_loopback/concurrent_8_sessions` | Eight concurrent single-controller streams on one server. Reports total elapsed time until all finish, not per-session latency. |

Journal cases use the **memory reference**, not persistent storage or restart.
Socket cases use real TCP WebSockets on IPv4 loopback without TLS, a fresh
server and the same bounded conversation runtime used by conformance.
The attachment limit is 32 to accommodate the largest fanout. Setup, negotiation,
attachment and shutdown fall outside the timer. A 15-second guard covers the
whole fixture per iteration. ACK completion means the local write returned;
the protocol does not send a positive ACK response. These are not model,
provider, disk or internet latency measurements.

Compare equivalent workloads under the same conditions only. Earlier
measurements used different payloads, event counts, ACK semantics and fixture
lifetimes. They are not a speed baseline for these cases.
