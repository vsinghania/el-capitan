# D0.3 Phase 3 implementation and verification

This record uses the SDK paths and repository name at the time of verification.
See the [current distribution identities](decisions/0031-el-capitan-repository-identity.md).

Phase 3 extends the reviewed Phase 2 commit
`f1d99b2887c71d02e03dbe6ce63377e43599ed0b` on
`codex/d03-typescript-client`. Review both phases together in
[PR #11](https://github.com/vsinghania/workflow-engine/pull/11).
[Phase 2 acceptance evidence](d03-phase2-evidence.md)

## Implementation

Consumers instantiate `WorkflowWorker` with separate tenant API and RabbitMQ
credentials, an exact set of handler registrations, and optional concurrency,
shutdown and logging configuration. `run(signal)` owns registration,
subscriptions and the active assignment lifecycle. `WorkerTask` exposes the
claim-time snapshot and an attempt-bound `checkpoint` method.
`WorkerOutcome` supplies success and suspension outcomes.
`PermanentTaskError`, the three checkpoint errors, `WorkerAuthenticationError`
and `WorkerProtocolError` distinguish the supported failure boundaries.
`Sha256Handler.registration()` supplies the global v1 handler and immutable pin.

```text
worker-sdk/typescript/
  src/index.ts                         public client and worker exports
  src/worker/
    workflow_worker.ts                 registration and worker lifecycle
    worker_registry.ts                 normalized exact capabilities
    execution_pool.ts                  worker-wide claim and assignment slots
    worker_notification.ts             strict notification and routing checks
    broker/                            session interface and amqplib adapter
    assignment_lease.ts                conservative renewal and ownership
    assignment_executor.ts             handler lifecycle and durable outcomes
    checkpoint_manager.ts              serialized writes and reconciliation
    worker_api_client.ts               worker-specific HTTP windows and replays
    types/worker.types.ts               options, handler, outcome and task types
  src/protocol/                        generated worker contracts and shared JSON
  src/transport/                       shared endpoint and bounded response reader
  src/stdlib/sha256_handler.ts           pinned global standard handler
  examples/worker.mjs                  runnable worker and interaction examples
  tests/worker_execution.test.mjs      worker unit and protocol cases
test/integration/typescript_worker*     packed consumer and live fault scenarios
```

The package pins `amqplib` 2.4.4, which includes its own TypeScript declarations.
The Node 22 declarations are a development dependency. The package exports
only its root ESM entry. Public declarations use SDK-owned types. The consumer
samples resolve independently from an installed tarball and its package
dependency. The Apache license is included in that tarball.

The worker reuses Phase 2 endpoint validation, streaming response limits,
exact JSON tokens and public application values. The generator adds worker
operation metadata from the existing OpenAPI and strict notification
constraints from the AMQP schema. The public HTTP retry policy and worker
replay windows are separate. Server HTTP routes, AMQP topology, schema and
production Go worker code follow the same baseline.
[Architecture and language-specific decisions](decisions/0028-typescript-worker-execution.md)

## Go and TypeScript parity

| Boundary | Evidence |
| --- | --- |
| Capability identity | The registry validates exact scope, name, version, hash and canonical queue before AMQP subscription. The same worker-wide pool spans all subscriptions. |
| Claim and settlement | Held or dropped responses reuse the original claim ID. Delivery ACK follows durable claim. A lost AMQP ACK and redelivery preserve a single attempt. |
| Lease and fencing | Relative timing anchors to the actual monotonic request-send time. Renewal retains the earlier deadline, and the SDK checks local ownership before new writes. Live recovery rejects the result of a stalled Node handler. |
| Handler results | Success and task failures follow the existing stable protocol codes. JavaScript exceptions map to retryable failure unless explicitly permanent. |
| Checkpoint | Concurrent writes serialize and retain confirmed revisions. A lost acknowledgement reconciles. A subsequent conflict preserves ordinary completion and closes new checkpoint writes. |
| Suspension and resume | A suspension ends the durable attempt and replays after stale heartbeat. Both mixed-worker directions receive claim-time checkpoint and resume state and durably acknowledge explicit JSON null. |
| Broker and authentication | A live attempt continues across a broker interruption. Revocation stops claims, returns outstanding deliveries, cancels active work and reports a typed terminal error. |

State verification comes from public inspection and, for durable invariants,
isolated database observations. The same engine and exact task definition
handled Go client → TypeScript worker, TypeScript client → Go worker, and
TypeScript client → TypeScript worker requests across the combined Phase 2–3
suites. The Phase 3 fixture also compares both SDKs' SHA-256 results on the
same global version and checks higher fencing on checkpoint recovery.

## PR #11 review remediation

All five findings reproduced at `bb1cd4f8f14c01bacac5625a291410f121f13069`,
the draft PR head at the start of remediation.

| Finding | Baseline reproduction and cause | Correction and regression evidence |
| --- | --- | --- |
| P1.1 Checkpoint waiter liveness | In two four-caller tests, remaining promises timed out. Releasing one waiter transferred the only notification to a caller that could exit on uncertainty or cancellation before starting a write. | Gate release and closure wake every waiter to check state and cancellation. Each wake removes its abort listener. The tests check that all callers observe uncertainty, cancellation during handover leaves valid callers able to commit, and the gate drains with consecutive revisions. |
| P1.2 Claim reconciliation after broker loss | The live fault test produced a second attempt after the first claim committed. Disconnecting the AMQP session aborted the exact HTTP reconciliation along with broker settlement. | The original session must be valid at claim initiation. The serialized claim and request ID then stay eligible for replay within the 15-second claim window under intake cancellation. Settlement uses the original delivery channel. With PostgreSQL and RabbitMQ, the test holds the committed claim response until the broker disconnect is observed, drops that response, and verifies byte-identical replay. A distinct redelivery claim receives HTTP 204 before completion commits. The recovered worker completes the first attempt with fencing token 1. |
| P2.1 Monotonic HTTP budgets | A clock-controlled HTTP 204 was accepted after the attempt deadline had elapsed and before the timer callback fired. | Each attempt and operation checks its monotonic deadline before issuing HTTP, after retry backoff, and while interpreting the response. Tests cover late headers, a real event-loop stall in backoff, and ownership loss during checkpoint retry. Heartbeat and checkpoint budgets remain ownership-bound. An already-sent completion or suspension can reconcile the exact request within its operation window after a stale-owner heartbeat. |
| P2.2 Go public response validation | Ten shared fixture cases returned success in Go. Typed decoding silently produced zero values for missing or null fields. | Go validates the OpenAPI response shapes and checks the identity and action on mutation acknowledgements. Both SDKs reject all ten malformed success fixtures without retrying. Go also tests wrong mutation identities, duplicate fields, additive fields, explicit JSON null, signed 64-bit precision, and the original correlation ID on replay. An invalid successful mutation still reports `RequestError.OutcomeUnknown`. |
| P2.3 Handler exception containment | A rejection with a throwing prototype trap raised an unhandled promise rejection during `instanceof` and stranded the slot. | An explicit rejection callback covers unexpected classification errors and settles the handler as retryable. A one-slot regression exercises synchronous and asynchronous throws with hostile and revoked proxies, then processes a subsequent assignment through the same slot. |

The Go client uses a generated projection of the OpenAPI response schemas.
The projection checks required members, JSON types, identifiers, enums, and
selected bounds. Wider parity would require implementing the remaining
schema constraints, including uniqueness of list elements and response-wide
semantic relationships. The engine continues to validate opaque application
documents against tenant contracts. Public Go signatures and models are
unchanged, and new response members remain compatible with the decoder.

The [PR checks](https://github.com/vsinghania/workflow-engine/pull/11/checks)
record CI on the remediation commit. The runs linked in the PR description
identify the exact verified head.

## Verification commands

| Command | Local result |
| --- | --- |
| `go fmt ./...` in both Go modules and `make check` | Passed. Go formatting, vet, unit tests and independent builds. TypeScript build, type checking and all 51 tests, including shared fixtures. |
| `make generate-sdk` and `make check-generated-sdk` | Passed. Deterministic generated worker contracts and public response artifacts for both SDKs. |
| `make test-race` and `go vet -tags=integration,reliability ./...` | Passed. Go race tests and tagged integration vet. |
| `make test-typescript-worker-integration` | Passed. Independently installed Node package, strict declaration resolution, live interoperability and worker-specific faults, including claim reconciliation across broker session loss. |
| `make test-typescript-client-integration` | Passed. Phase 2 clients, mixed execution and public HTTP post-commit replay. |
| `make test-integration` | Passed. Existing engine and worker integration, including the independent Go consumer. |
| `make test-workflow-reliability` and `make test-workflow-fault-injection` | Passed. Existing durability and fault scenarios. |
| `make test-phase4-restart` and `make test-phase2-broker` | Passed. Existing database and broker restart verification. |
| `node --check worker-sdk/typescript/examples/worker.mjs` | Passed. Example syntax. Equivalent operations are exercised in the packaged consumer. |

Local verification uses Go 1.27.4, Node 22.23.2, PostgreSQL 18.7 and RabbitMQ 4.4.1.
The worker fixture owns its broker container, restricted broker users, schema,
subprocesses and fault proxies. Both package-consumer targets run in CI.
The [PR checks](https://github.com/vsinghania/workflow-engine/pull/11/checks)
track remote CI separately from these local results.

## Requirement-level acceptance

| Requirement | Status | Evidence |
| --- | --- | --- |
| Independently constructible worker | Implemented and verified | Public construction tests and package consumer. |
| Construction without network communication | Implemented and verified | Construction with fetch disabled. |
| Independent instances | Implemented and verified | Two workers in one Node process over verified AMQPS. |
| Exact task definitions | Implemented and verified | Normalization, duplicate rejection, pinning and live private and global subscriptions. |
| Handwritten public interfaces | Implemented and verified | External declaration compilation. |
| Private generated wire models | Implemented and verified | AST boundaries, package export checks and external consumer. |
| Canonical RabbitMQ consumption | Implemented and verified | Restricted-credential live test with RabbitMQ 4.4.1. |
| Strict notification validation | Implemented and verified | Malformed and misrouted fixtures and live quarantine. |
| Claim before delivery acknowledgement | Implemented and verified | Committed claim response loss and AMQP ACK interruption. |
| Bounded worker-wide concurrency | Implemented and verified | Fixed slot tests across definitions and reconnects. |
| Exact handler dispatch | Implemented and verified | Private and pinned global capabilities executed live. |
| Stable completion and failure outcomes | Implemented and verified | Successful, ordinary retryable and permanent live outcomes. |
| Full-precision fencing and revision | Implemented and verified | Fixture bigint boundaries and stable HTTP snapshot bytes. |
| Conservative monotonic ownership | Implemented and verified | Fixed deadline test and live delayed-handler recovery. |
| Independent heartbeat progress | Implemented and verified | Valid attempt completed across a live broker partition with its original fencing token. |
| Expired lease stays expired | Implemented and verified | Clock-controlled renewal and live old-attempt expiry. |
| Stale handler cannot initiate a write | Implemented and verified | Late handler outcome discarded before HTTP. |
| Completion and suspension reconcile | Implemented and verified | Both post-commit responses withheld until a stale-owner heartbeat, then replayed byte for byte. |
| Checkpoint write serialization | Implemented and verified | Concurrent requests with successive confirmed revisions. |
| Authoritative checkpoint revision | Implemented and verified | Checked successor validation and mixed-language recovery of revision 2. |
| Ambiguous checkpoint recovery | Implemented and verified | Lost live response and caller-cancellation reconciliation. |
| Uncertain revision stops later checkpoint and suspension | Implemented and verified | Controlled conflicts and attempt-local closure tests. |
| Completion after checkpoint uncertainty | Implemented and verified | Live ordinary completion after unresolved checkpoint replay. |
| Durable suspension | Implemented and verified | One suspension record and one attempt after exact replay. |
| Recovery of pending resume input | Implemented and verified | Go and TypeScript resume each other's suspended attempts. |
| Explicit durable acknowledgement | Implemented and verified | Inspection confirms acknowledgement and preserves JSON null. |
| Broker interruption and recovery | Implemented and verified | Live partition and reestablished subscriptions. |
| Valid active assignment survives broker interruption | Implemented and verified | Single delayed attempt completes while broker contact is interrupted. |
| Authentication rejection terminates consumption | Implemented and verified | Revoked key during heartbeat with a typed terminal result. |
| Outstanding deliveries return | Implemented and verified | Prefetched task has zero attempts at revocation and exactly one on a healthy worker. |
| Graceful drain and setup cancellation | Implemented and verified | Normal shutdown and stalled AMQP handshake cancellation. |
| Uncooperative handler does not overbook | Implemented and verified | Shared slot test and live prefetched delivery remains unclaimed. |
| SDK-managed resource cleanup | Implemented and verified | Broker consumer count reaches zero and the stalled handshake socket closes. |
| Controlled asynchronous errors | Implemented and verified | Worker unit and process fault suite, including final handler detachment. |
| Existing Go support and canonical contracts | Implemented and verified | Existing Go fixtures, SDK builds and regression suites. |
| Phase 2 functionality | Implemented and verified | Client contracts, retry and package-consumer regression. |
| Representative cross-language execution | Implemented and verified | Bidirectional suspension and mixed checkpoint recovery. |
| Shared protocol fixtures | Implemented and verified | Exact integers, response alternatives and notification schema parity. |
| Standard SHA-256 parity | Implemented and verified | Same immutable global hash and result across languages. |
| Compilation and public declarations | Implemented and verified | Strict NodeNext build and standalone consumer typecheck. |
| Independent npm package | Implemented and verified | Tarball install in a temporary consumer, registry resolution of the pinned AMQP dependency and included Apache license. |
| Documentation and examples | Implemented and verified | Usage and architecture review, example syntax, equivalent live scenarios. |
| Required CI jobs | Implemented but not fully verified in this file | See the review PR for status against its latest head. |
| Interoperability certification and release qualification | Not applicable | Reserved for Phase 4 and D0.4 respectively. |

The AMQPS exercise uses a TLS terminator in front of the test broker. It
checks that the worker rejects an untrusted certificate and connects with
the test CA. The broader broker TLS configuration matrix belongs
to Phase 4. Full JavaScript event-loop stalls suspend SDK progress until the
process can run again. Durable fencing remains authoritative. Handler code
must cooperate with cancellation or supply isolation and idempotent effects.

The worker treats a complete incompatible registration response as terminal
so invalid capabilities cannot start subscriptions. Its HTTP loop can still
reconcile interrupted registration reads. JavaScript ordinary exceptions use
the retryable failure code. No protocol or schema change was needed.

Review the boundaries between broker session and ownership, between lease
loss and exact completion replay, and between checkpoint uncertainty and
ordinary completion. The combined pull request is available for source and
architecture review.
