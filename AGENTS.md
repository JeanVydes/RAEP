# AGENTS.md

Mandatory rules for anyone, human or agent, changing RAEP. They are
constraints, not suggestions: a change that violates one is rejected even if
its tests pass. `ARCHITECTURE.md` states what RAEP is; `rfc.md` states what
interoperates on the wire; this file states how to build it.

## Commit attribution

- Never add a generated `Co-authored-by` trailer for a tool, agent, subagent,
  bot, or artificial identity. Never use Dot or an invented identity as an
  author, committer, or co-author. Preserve existing legitimate authorship.
- Require authorization for the existing Git identity used when committing on
  the owner's behalf. Do not set or override `user.name`, `user.email`,
  `GIT_AUTHOR_*`, or `GIT_COMMITTER_*` to invent or impersonate an identity.
- Before any automated commit, run `python3 scripts/check_commit_attribution.py identities`
  and `python3 scripts/check_commit_attribution.py message <message-file>`. Before
  pushing, inspect complete commit messages and run
  `python3 scripts/check_commit_attribution.py range <head> <base>`.
  Do not bypass a hook. A new human co-author trailer requires that person's
  genuine attribution and direct owner review, not automated insertion.
- Hand these rules to every subagent. Subagents must not commit, change Git
  identity, or push unless the owner explicitly authorizes the exact action.

## 1. Ownership

- Every semantic concept has exactly one authoritative owner (see
  [`architecture/ownership.md`](architecture/ownership.md)).
- Every mutable resource has exactly one mutation authority.
- Every lifecycle has exactly one transition owner.
- Every invariant has one canonical implementation; callers reuse it instead
  of re-deriving it.
- A projection (wire, persistence, privacy, transport) may differ from the
  owner's representation. It must never become a competing authority.
- Do not duplicate a type or behavior because importing its owner is
  inconvenient.

## 2. Architectural boundaries

- RAEP must not depend on a concrete agent runtime, on Norte Code, on Norte
  or on an inference SDK. `cargo metadata` verification enforces this.
- Transport must not depend on a concrete execution policy; domain contracts
  stay independent of HTTP, WebSocket, databases and async executors.
- A runtime adapter must not be required to expose private runtime state.
- The reference runtime (`raep-conformance::reference_runtime`) must never be
  a dependency of `raep-server` or `raep-http`.

The host owns execution strategy, private state, policies and effects.
Do not standardize its features, even as optional profiles. A proposed
standard mechanism must justify why operations, resources, extension events
and interactions cannot interoperate, and specify both peers' obligations,
negotiation, limits, compatibility, threats and executable evidence. A
transport binding is not a semantic capability. Composition establishes
support; configuration may restrict it, never invent it.

## 3. Search before introducing

Before adding a type, trait, enum, function, constant, macro, crate, error,
registry, schema, configuration mechanism or lifecycle abstraction: search the
workspace and the dependencies for an existing owner. Reuse or correct it. Do
not add a second abstraction to avoid fixing the first.

Before changing a shared boundary, coordinate its owner, consumers and
migration. Migrate all callers and delete superseded paths in the same
delivery. Never add a legacy alias, parallel handler or fallback flag.

## 4. Types

- Concrete structs and enums for known domain semantics; validated newtypes
  where they enforce an invariant or distinguish domains (`SessionId`,
  `FrameId`, `OperationKey`, `Fingerprint`, `AttachmentId`, `Cursor`, ...).
- Do not wrap every primitive "for consistency".
- Strings for genuinely open names and free-form content.
- `Option` for legitimate absence, `Result` for fallible operations.
- Never encode domain state as undocumented strings, sentinel integers or
  loosely coordinated flags.

## 5. Enums and extensibility

- Closed enums for finite, protocol-owned semantics.
- Open validated identifiers for extensible registries.
- Exhaustive matches on locally owned state machines; no catch-all that
  silently absorbs a new local state.
- Wire types preserve forward compatibility where the RFC requires it; an
  unknown value must not kill an otherwise valid connection, and unknown
  semantics never authorize execution.
- `#[non_exhaustive]` deliberately, not indiscriminately.

## 6. State machines

Every lifecycle declares its owner, named states, accepted events,
transition preconditions, terminal outcomes, cancellation semantics, recovery
semantics and stale-event behavior (see [execution semantics](rfc.md#7-execution-and-observation)).
Do not reconstruct lifecycle from unrelated booleans, do not mix independent
dimensions (see `ExecutionLifecycle` vs `ActivitySet`), and do not introduce
typestate merely to raise compile-time complexity.

## 7. Constructors and validation

- Private fields when a type promises an invariant; checked constructors or
  `FromStr`/`TryFrom`/`From`.
- Deserialization preserves the same invariants as construction.
- Validate external input at its owning boundary; never re-parse validated
  identifiers.
- No builder for a small type with straightforward construction.

## 8. Functions and traits

- Signatures express ownership, preconditions and meaningful results; borrow
  when ownership is unnecessary, consume when the operation does.
- No clone to appease the borrow checker, no gratuitous lifetimes, no boolean
  switch parameters, no large tuples of meaningful results.
- Standard-library traits first. A custom trait needs a real justification:
  independent implementations, runtime/storage/transport substitution, an
  external effect boundary, a capability interface or an extension point.
- No trait per struct, no interface for a hypothetical implementation, no
  universal service trait.
- Every public async trait deliberately addresses object safety, future
  representation, `Send`, cancellation, lifetimes and error type. Reuse
  `raep_ports::BoxFuture` instead of inventing another async abstraction.
- A default trait implementation never reports success for an unsupported
  operation; `RuntimeError::Unsupported` exists for that.
- Document ownership, preconditions, outputs, errors and lifecycle.

Prefer generics for known implementations, associated types for choices
fixed by the implementation, dynamic dispatch at heterogeneous boundaries.
Use established Rust naming: as_* borrows, to_* converts, into_* consumes.
Mark results that should not be discarded with #[must_use].

## 9. Macros

Prefer types, functions and methods. `macro_rules!` only for genuine
repetition or synchronized declarations (validated identifiers, wire
mappings, registry declarations). Preserve type safety and diagnostics, no
hidden allocation or mutation authority, no repeated evaluation of caller
expressions. Public macros need docs and executable examples. Existing derives
before new proc macros; a proc-macro crate only for an established need.

## 10. Serialization and schemas

- Serialization is a boundary concern. Known internal semantics never use
  arbitrary JSON as their canonical representation.
- Serde for wire, persisted and exchanged values; `serde_json::Value` only at
  genuinely open extension boundaries.
- Every dynamic payload has an owner, a maximum size, validation rules,
  compatibility rules and defined failure behavior.
- Do not erase known structured payloads into JSON through the pipeline, and
  do not re-serialize between internal layers without a reason.
- Schemars for public machine-readable contracts, generated from the
  authoritative Rust wire types and registries. JSON Schema Draft 2020-12.
- Generation is not runtime validation: validate dynamic payloads with an
  established validator, disable uncontrolled remote `$ref`, verify the
  generated schema matches the serializer, and keep positive and negative
  compatibility fixtures.
- A stale generated artifact fails CI. Derive wire metadata, references and
  schemas from the same declarations. Do not copy tables to Python or prose.
  Decode into a typed message whose payload determines its discriminator.
  Reuse the serializer's actual types; test both accepted and rejected data.
- Credentials must not appear in diagnostics, Debug output or public errors.
  A reference never grants authority or implicitly triggers a network fetch.

## 11. Errors

- Typed errors at reusable library boundaries; `thiserror` for boilerplate;
  preserve sources.
- Never erase an error into a string except at a deliberate presentation
  boundary; never use `Box<dyn Error>` as the default domain error.
- Keep the categories distinct: malformed request, unsupported operation,
  invalid precondition, unauthorized, resource exhaustion, conflict, backend
  failure, timeout, cancellation, unknown outcome, protocol violation.
- Log a failure once, where it is handled. Never silently recover when
  recovery changes semantics.

## 12. Panic-free production code

Production code must not use `unwrap`, `expect`, `panic!`, `todo!`,
`unimplemented!`, `unreachable!`, unchecked indexing or unchecked arithmetic.
Use checked operations and handle sequence exhaustion explicitly; never
saturate where saturation breaks uniqueness or monotonicity. Tests may assert.
Every package inherits the root lint policy with `[lints] workspace = true`.
Test-specific allowances live in clippy.toml. Never weaken a lint, add
unexplained suppressions, skip tests or change deadlines to get green.

## 13. Unsafe

`unsafe_code = "deny"` at the workspace level. Any unavoidable unsafe
boundary needs a concrete justification, narrow isolation, a documented safety
invariant, a safe wrapper, dedicated verification and an ADR.

## 14. Concurrency

- Explicit ownership, bounded queues, no global mutable service object.
- No broad `Arc<Mutex<Service>>`; no lock held across an `.await`.
- Independent sessions never share one dispatcher lock.
- Every spawned task has an owner, lifetime, cancellation, resource limits,
  completion and shutdown behavior. No detached task whose outcome is
  unobservable.
- Tokio only where the implementation requires it; portable codecs stay
  runtime-free.

## 15. Resource bounds

Every externally controllable collection or operation has a bound on items,
bytes, processing work, traversal, concurrency, queue depth, retention,
deadline and lifetime. An output limit does not bound input processing; a
page limit does not bound traversal; an entry count does not bound memory.
Resource exhaustion is not an ordinary backend error.

## 16. Performance

Measure before optimizing. Distinguish request processing, admission,
serialization, storage, sequencing, publication, fanout, network delivery and
client processing. No speculative pooling or allocation schemes, and no
claimed improvement without comparable measurements (`docs/implementation/benchmarks.md`
records them).

## 17. Public API

Private by default; deliberate restricted visibility. Public contracts are
owned and documented; no incomplete feature shipped as a successful-looking
stub; no unrestricted service handle behind a capability interface.

## 18. Dependencies

Check existing dependencies, upstream capability, license, maintenance,
advisories, MSRV, transitive tree, features and platform support first.
Workspace-centralized, minimal default features, no unrelated upgrades.
Do not recreate HTTP, WebSocket, cryptography, schema validation or
serialization infrastructure.

## 19. Source organization and naming

Modules by domain ownership; no `utils`, `helpers`, `misc` or `common`
dumping grounds. ~300 physical lines per Rust file and ~40 per function are
review thresholds, not decomposition mandates: a large cohesive algorithm
may justify an exception, and an oversized file must either shrink or have a
recorded decomposition decision. The source gate checks every Rust file;
exceptions in scripts/source_reviews.toml require a path-specific maximum
and rationale, and expire when the file shrinks below the threshold. Never create forwarding-only modules to
satisfy a line count. Names state domain meaning; no `Manager`, `Service`,
`Handler`, `Context`, `Provider` by reflex, and no `New`/`Legacy`/`V2` names
that only postpone a migration.

## 20. Documentation

Document public crates, modules, types, functions, traits and macros with
semantics, ownership, preconditions, units, lifetimes, errors, compatibility,
cancellation, recovery and limits. Explain constraints, not history. Executable examples must compile and use the public integration surface.

## 21. Testing

- Test behavior through production boundaries; prefer discriminating
  regression tests.
- Deterministic clocks, property tests for invariants, fuzzing for untrusted
  frames.
- Do not reproduce the implementation's assumptions as the oracle.
- Keep unit, integration, conformance, failure-injection, native transport and
  performance tests distinct.
- Passing schema vectors is not operational conformance.

## 22. No legacy architecture

Correct wrong internal representations and migrate every caller. No
permanent compatibility aliases, no duplicate execution paths. External wire
compatibility is a legitimate boundary; internal stagnation is not.

## 23. Decisions

Significant changes get an ADR in `architecture/decisions/` recording
context, decision, alternatives, consequences, compatibility impact and
verification. Never edit architecture docs to justify a violation.

## 24. Completion

A capability is complete only when its behavior is implemented, its ownership
coherent, its lifecycle defined, its bounds meaningful, its public contracts
documented and its guarantees have executable evidence. A type, trait,
schema, TODO or superficial test is not completion.

## 25. Verification

One authoritative entry point: `scripts/verify.sh`. It runs formatting,
compilation, clippy, tests, doc tests, no-default-features tests, MSRV,
dependency and architecture checks, source reviews, cargo deny, cargo
machete, public docs, spec validation, conformance and independent peers. Run it before
claiming a change is done. CI runs the same script, never a different
definition of correctness.
