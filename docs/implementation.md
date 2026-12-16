# Implementation history

El Capitan currently supports tenant-scoped task and workflow execution over the
v1 API and worker protocol with independent Go and TypeScript SDKs. See the
[architecture](architecture.md) for current capabilities and the
[roadmap](plan.md) for open work. The phase records below describe what was
built and verified at the time, including the retired D0.1 job model.

These are reviewable increments within D0.1, not separate services or releases.
Finish and verify each phase before starting the next. The project plan
tracks overall D0.1 acceptance separately from the phase evidence.

| Phase | Deliverable | Exit evidence | Status |
| --- | --- | --- | --- |
| 1 — Foundation | Architecture/ORM decisions, configuration, domain policy validation, schema compilation, explicit migrations, GORM catalog registration and local PostgreSQL setup. | Static/unit checks and real PostgreSQL tests for catalog atomicity, concurrency, compatibility and retained state. | Complete; locally verified |
| 2 — Admission | HTTP submission/inspection, canonical request identity, concurrent deduplication, policy snapshots and acceptance/outbox atomicity. | Invalid inputs create no work; duplicate submissions resolve to one job; known broker outages reject new work; inspection survives restart. | Complete; locally verified |
| 3 — Dispatch and workers | RabbitMQ topology, confirmed outbox publication, registration/routes, named-dispatch claims, bounded Go SDK and generic consumer. | Two workers execute compatible work; duplicate messages do not create attempts; claims/completions reconcile lost responses. | Complete; locally verified |
| 4 — Durable lifecycle | Heartbeats, absolute deadlines, retries, crash recovery, reconciliation and bounded shutdown. | Real transactional race tests and failure demos establish fencing, retry/exhaustion and stale-owner rejection. | Complete (locally verified) |
| 5 — Release verification | Telemetry completion, standalone consumer candidate, service image, quickstart, compatibility guidance and acceptance report. | Required CI, external consumption without replacements, and evidence for every D0.1 acceptance criterion. | Pending |

## Phase 1 verification

Locally verified on 2026-12-01 with Go 1.27.4 and PostgreSQL 18.7. Phase 1 does not
implement job submission, HTTP readiness, RabbitMQ delivery, handlers or execution
ownership. Its `check` command verifies the database schema and catalog registry;
it is not a D0.1 readiness endpoint or a broker health check.

Integration tests create isolated generated schemas in the configured PostgreSQL
database. They remove only those owned test schemas; they do not reset the engine
schema or remove retained volumes. Missing `TEST_DATABASE_URL` fails an explicitly
requested integration run rather than silently skipping it.

Local commands:

```sh
make env
make db-up
make migrate
make startup-check
make check
make test-integration
```

| Check | Result | Evidence |
| --- | --- | --- |
| `go fmt ./...` and integration-tag formatting | Passed | Changed Go files are gofmt-clean; `make check` also checks formatting. |
| `make check` | Passed | `go vet ./...`, unit tests, dependency-boundary test and `go build ./...` passed. |
| `go test -race ./...` | Passed | Domain, application, configuration and schema-adapter tests passed with the race detector. |
| `make migrate startup-check` | Passed | Explicit migration and catalog registration succeeded, including repeat execution after restart. |
| `make test-integration` | Passed | Six real PostgreSQL tests ran with `-race`: atomic/immutable registration, twelve concurrent registrars, conflicting writers, missing/dirty/newer schemas and idempotent migrations, pool reopen/cancellation, bounded migration-lock waits. |
| Retained-volume database restart | Passed | `docker compose restart postgres` and `up -d --wait` succeeded; the registered definition count remained one before/after restart, before re-registering. |
| Documentation, shell and Compose checks | Passed | Local links/code fences, `sh -n scripts/dev-env.sh`, `docker compose config --quiet` and `git diff --check` passed. |
| GitHub Actions execution | Unverified | Unit/race and PostgreSQL integration jobs are configured; no remote workflow was run in this session. |

Agent checks used writable temporary `GOCACHE` and `GOMODCACHE` directories because
the managed environment restricts the normal cache locations. The documented
commands work with ordinary Go cache settings outside that restriction.

Phase 1 maps to the setup portion of A1, policy validation in A17 and independent
build in A13. It does not complete A1 or A17 as end-to-end execution scenarios.

## Phase 2 verification

Phase 2 adds `serve`, the admission API, AMQP availability monitoring and schema
version 2. It does not publish outbox records or execute tasks. All accepted work
remains queued; worker claims, attempts and results belong to later phases.

The [OpenAPI contract](../api/openapi.json) and [ADR 0004](decisions/0004-durable-admission.md)
describe the supported endpoints, idempotency semantics and outage behavior.

| Check | Result | Evidence |
| --- | --- | --- |
| `make check` | Passed | Formatting, vet, unit/contract tests, dependency-boundary checks and build passed after the interruption. |
| `go test -race -timeout=60s ./...` | Passed | Final verification includes the latest broker-monitor logging change. |
| Real PostgreSQL/HTTP and AMQP integration suite | Passed | All 13 PostgreSQL tests and the AMQP lifecycle test passed with race detection, isolated schemas and a 60-second test timeout. |
| Live broker stop/restart | Passed | Readiness changed to 503; new requests were rejected while original-key lookup and inspection remained available. Broker restart restored readiness. |
| API process restart | Passed | The original accepted job, policy, correlation and timestamps remained unchanged. |
| Retained-volume PostgreSQL restart | Passed | A bounded post-interruption GET confirmed the same accepted job and snapshot survived. |
| Compiled API lifecycle | Passed | The current binary became ready, read the original retained job and exited with code 0 on SIGTERM. Both assistant-started test API processes were stopped. |
| Remote GitHub Actions | Unverified | Jobs are configured; no remote workflow was run in this session. |

The phase 2 integration tests cover concurrent matching and conflicting submissions,
canonical identity, policy changes, catalog removal, broker-gated admission, atomic
rollback on outbox failure, durable lookup after pool reopen and HTTP error/bounds
semantics. Contract tests validate actual HTTP responses against the published
schemas and check that diagnostics do not leak to clients or logs.

This completes admission portions of A1/A2/A10/A12/A17 and covers A3/A21 locally.
It does not complete execution, outbox-publication or worker-recovery criteria.

Post-interruption audit found healthy dependencies and a responsive leftover test
API, with documentation/status updates and final lifecycle verification unfinished.
Those items are complete. The earlier stalled tool call was not reproduced; it is
not evidence of an application deadlock. Dependency containers and retained data
were preserved. No phase 3 implementation was started during the audit.

## Capability organization verification

The refactor in [ADR 0005](decisions/0005-capability-first-organization.md) was
locally verified on 2026-12-01. It reorganizes the phase 1–2 implementation without
adding phase 3 capabilities. Core task and job values now live beside their use
cases; capability-owned adapters depend on consumer-owned contracts. The server
composes injected job routes independently of concrete job services.

| Check | Result | Evidence |
| --- | --- | --- |
| Formatting and `make check` | Passed | All Go files, including integration-tagged files, are gofmt-clean; vet, unit/contract tests, capability dependency checks and build passed. |
| `go test -race -timeout=60s ./...` | Passed | Existing tests and new route-composition/deadline/metric/readiness tests passed with race detection. |
| `make test-integration` | Passed | All 14 existing PostgreSQL and AMQP integration tests were retained and passed across job persistence, task persistence, shared PostgreSQL and RabbitMQ packages. Tests use generated isolated schemas. |
| Rebuilt service and Bruno YAML collection | Passed | The rebuilt executable became ready on a temporary local port; all 13 requests and 13 tests passed with Bruno CLI 4.4.0 in the safe sandbox. Temporary API/CLI processes were stopped. |
| Compatibility and content review | Passed | All four migration files, OpenAPI and the Bruno collection were byte-for-byte unchanged. All existing behavior tests were retained; the old layer-boundary test was replaced by capability-boundary checks. Documentation and local links were reviewed. |
| Remote GitHub Actions | Unverified | The integration target and CI wording were updated; no remote workflow was run in this session. |

Existing engine data and dependency volumes were preserved. The live collection
run created one additional development job. No schema upgrade or data conversion
is required for this refactor.

## Service and cohesion verification

The refinement in [ADR 0006](decisions/0006-domain-services-and-cohesion.md) was
locally verified on 2026-12-01. `job`, `task` and `health` now expose one `Service`
entry point each. Repository implementations are private; services and controllers
retain consumer-owned interfaces. Focused operations replace mixed startup,
submission, HTTP parsing and infrastructure routines. `AGENTS.md` was consolidated
from 133 to 93 lines while preserving the durable-execution section verbatim.

| Check | Result | Evidence |
| --- | --- | --- |
| Formatting and `make check` | Passed | All Go files are formatted; vet, unit/contract tests, architecture checks and build passed. All previous test cases were retained. |
| `go test -race -timeout=60s ./...` | Passed | Includes new command validation/error-sanitization tests and service inspection validation. |
| `make test-integration` | Passed | All 14 existing persistence/broker integration tests passed, along with command tests and the new active-request HTTP drain test. The target now includes `cmd/workflow-engine`. |
| Rebuilt `migrate` and `check` commands | Passed | Both commands succeeded with `BROKER_URL` removed. Migration files/versions were unchanged; existing data was preserved. |
| Rebuilt `serve` and Bruno YAML collection | Passed | The compiled service became ready; all 13 requests and 13 tests passed with Bruno CLI 4.4.0 in the safe sandbox. Temporary API/CLI processes were stopped. |
| Compatibility and documentation | Passed | Migration files, OpenAPI and Bruno YAML were byte-for-byte unchanged. Documentation links, code fences and whitespace were checked. |
| Remote GitHub Actions | Unverified | Integration target/CI wording were updated; no remote workflow was run. |

The new HTTP drain test initially failed during test cleanup because Go cancels
the test context before cleanup callbacks run. Cleanup now uses its own bounded
context; the targeted test and full integration target then passed. This was a
test synchronization issue, not evidence of a service shutdown failure.

No phase 3 capability was added. The live collection created one development job;
dependency containers and retained volumes were preserved.

## Chi routing verification

The routing migration in [ADR 0007](decisions/0007-chi-http-routing.md) was locally
verified on 2026-12-01. Chi v5.5.0 is a pinned direct dependency. Framework imports
are confined to HTTP packages; domain services, persistence, broker lifecycle and
command wiring are byte-for-byte unchanged.

| Check | Result | Evidence |
| --- | --- | --- |
| Formatting and `make check` | Passed | Vet, unit/contract tests, architecture checks and build passed. All existing test cases were retained. |
| `go test -race -timeout=60s ./...` | Passed | Includes chi route parameters, deadlines, HEAD routing, bounded route labels, JSON method errors and sanitized operation logs. |
| `make test-integration` | Passed | Persistence, RabbitMQ and HTTP lifecycle/command checks passed with race detection. Database tests used isolated schemas. |
| Rebuilt API and Bruno YAML collection | Passed | All 13 requests and 13 tests passed with Bruno CLI 4.4.0 in the safe sandbox. Temporary API/CLI processes were stopped. |
| Additional live HTTP checks | Passed | HEAD responses had empty bodies; job method errors retained JSON responses; escaped identifiers were decoded once, while encoded slashes and double-encoded percent sequences were rejected. |
| Compatibility and documentation | Passed | OpenAPI, Bruno YAML, migration files and core services were unchanged. Documentation links, code fences and whitespace passed review. |
| Remote GitHub Actions | Unverified | No remote workflow was run in this session. |

Matched metric labels use method and route templates, with HEAD grouped under GET
and unmatched routes under `/`. Other standard methods on job endpoints retain
JSON 405 responses and `Allow` headers. Operational method mismatches retain the
existing JSON 404 fallback. No new path-normalization middleware was added.

The live collection created one development job. Existing data and dependency
volumes were preserved; no dispatch or worker capability was introduced.

## Type and method colocation verification

[ADR 0008](decisions/0008-type-and-method-colocation.md) was locally verified on
2026-12-01. Domain services, repositories, controllers, the broker monitor and
database wrapper now keep their constructors and receiver methods with their
types. Related request/view types and pure helpers retain cohesive files.

`make check`, `go test -race -timeout=60s ./...` and `make test-integration` passed.
The new `TestTypesAndReceiverMethodsShareFiles` checks all repository Go files,
including tagged files and test doubles. A lexical comparison confirmed that all
227 production declarations retained identical token sequences after relocation.
API contracts, migration files and module dependencies were unchanged.

Documentation links, code fences and whitespace checks passed. No remote CI or
additional Bruno run was performed for this declaration-only change. Integration
tests used their isolated schemas; existing engine data and volumes were retained.


## Phase 3 verification

Phase 3 adds migration 3, confirmed RabbitMQ outbox publication, worker
registration, atomic named claims and completion, the public Go SDK and the
sum worker example. The [worker protocol](../api/worker-v1.md) specifies the
HTTP and AMQP contracts. [ADR 0013](decisions/0013-worker-dispatch-and-ownership.md)
records the ownership and replay decisions.

Locally verified on 2026-12-06 with Go 1.27.4, PostgreSQL 18.7 and RabbitMQ 4.4.1.

| Check | Result | Evidence |
| --- | --- | --- |
| `go fmt ./...`, `make check` and tagged vet | Passed | Formatting, vet, unit and architecture tests and build. The sum example checks exact integer input and overflow. |
| `go test -race -timeout=60s ./...` | Passed | The unit and contract suite passed with the race detector. |
| `make test-integration` | Passed | A schema-2 upgrade retained an accepted job and its outbox row. Real PostgreSQL verified reservation expiry, stale publication markers, eight simultaneous claims with one winner, replays and database-time rejection of late results. |
| Two SDK workers through HTTP, PostgreSQL and RabbitMQ | Passed | Workers handled compatible task types. The service dropped claim and completion replies after commit and the SDK replayed each operation. A duplicate delivery added no attempt, schema-invalid output became a public failure and conflicting completion was rejected. |
| Compiled service and sum-worker smoke test | Passed | Two independent workers subscribed in a temporary RabbitMQ virtual host. The service returned `{"sum":6}` and attempt history for `[1,2,3]`, and a sanitized failure for an overflowing sum. |
| HTTP and Bruno documentation | Passed | OpenAPI JSON and the attempt-inspection request YAML parsed. The existing Bruno collection was previously verified in phase 2. |
| Updated Bruno collection and remote GitHub Actions | Unverified | The browser-independent integration suite exercised the attempt endpoint. The updated collection and remote workflow were not run. |

Integration tests used generated schemas and task-type queues. The compiled
smoke test used a generated PostgreSQL schema and RabbitMQ virtual host.
The existing development schema and dependency volumes were preserved.

Phase 3 verifies the dispatch and worker exit criteria. Fixed ownership
deadlines prevent late results. Heartbeat renewal, retries, recovery of expired
owners and reconciliation of stranded dispatches remain in Phase 4. The D0.1
release verification follows in Phase 5.

## Phase 4 verification

Locally verified on 2026-12-07 with Go 1.27.4, PostgreSQL 18.7 and RabbitMQ
4.4.1. `go fmt ./...`, `make check`, `go test -race -timeout=60s ./...`,
`make test-integration` and `make test-phase4-restart` passed. The latter
provisions and restarts its own PostgreSQL container. The integration suite
uses generated schemas and task-type queues. OpenAPI JSON also parsed.

| Criterion | Result | Evidence |
| --- | --- | --- |
| P4-01 Healthy execution across a lease | Passed | The recovery worker from the process test ran past its initial lease and succeeded with the original deadline and one attempt of its own. |
| P4-02 Worker killed after claim and ACK | Passed | The process test sent SIGKILL. RabbitMQ removed its consumer without requeuing the original notification. A second process completed a new dispatch after PostgreSQL recorded lease expiry. |
| P4-03 Paused worker resumes after reassignment | Passed | A separate worker resumed after SIGSTOP/SIGCONT, saw its context cancelled, and received HTTP 409 for old ownership. The replacement result remained authoritative. |
| P4-04 Uncertain claim and completion responses | Passed | The HTTP fixture dropped committed replies. Replays reused the same attempts and outcome. A previous matching failure also replayed after reassignment. |
| P4-05 Lease expiry and fixed deadline | Passed | Real PostgreSQL rejected renewal after lease expiry and both worker operations after a deadline crossed while waiting for the task lock. An independent worker renewed repeatedly and its attempt still timed out at the fixed deadline. |
| P4-06 Ownership versus recovery | Passed | A task lock held across the deadline made waiting heartbeat/completion requests stale. Recovery serialized with valid completion, and the grant stayed fixed across renewals. |
| P4-07 Retry eligibility and new dispatch | Passed | Full-jitter bounds, durable eligibility, a new dispatch and monotonically higher attempt number/token were verified. A successful retry retained only its result at job level. |
| P4-08 Permanent failure and exhaustion | Passed | Permanent and legacy failures terminated immediately. Repeated lease expiries used the attempt budget and retained separate exhaustion and attempt reasons. |
| P4-09 Retained-data restart | Passed | After stopping the service runtime and worker, the isolated PostgreSQL container restarted. A new service runtime and worker used the persisted eligibility, and the prior successful job remained terminal. |
| P4-10 Concurrent sweepers and retry schedulers | Passed | Two maintenance instances shared PostgreSQL. They produced one recovery transition and one dispatch generation. |
| P4-11 Obsolete and duplicate dispatches | Passed | A previous generation became obsolete when retry was queued. Eight concurrent claims for a current delivery yielded one owner. |
| P4-12 Real quarantine repair | Passed | RabbitMQ dead-lettered a valid notification. The publisher confirmed a replay with the same ID, then a worker claimed its first attempt. |
| P4-13 Backlog and overlapping reconciliation | Passed | With 5,009 queued dispatches, overlapping scans remained bounded. Replay preserved confirmation history, respected cooldown and raced safely with claim. |
| P4-14 Broker outage | Passed | A TCP proxy cut the fixture’s real AMQP connections. Lease renewal, retry completion and database scheduling continued. New submissions were rejected, duplicates resolved, and publication resumed on reconnection. |
| P4-15 Clock skew and transient responses | Passed | Deterministic SDK tests used skewed wall timestamps, delayed responses and transient errors. The SDK cancelled at its conservative local bound, and PostgreSQL independently enforced ownership. |
| P4-16 Bounded drain | Passed | Shutdown stopped claims, renewed through the drain and returned while a consumer handler was still blocked. The slot stayed occupied during live ownership loss and recovery completed abandoned work. |
| P4-17 Upgrade from Phase 3 | Passed | The PostgreSQL migration preserved queued, running and terminal jobs, policies, results, attempt history and dispatch identity. The original running deadline bounded its migrated lease. |
| P4-18 Existing behavior and invalid output | Passed | Phase 1–3 integration tests passed. Schema-invalid SDK output produced the documented permanent `invalid_result` code and duplicate admission preserved its semantics. |

[ADR 0015](decisions/0015-durable-execution-lifecycle.md) records the upgrade,
failure mapping and age-based reconciliation trade-off. Remote CI and release
verification remain pending. Phase 5 is outside this implementation.

## D0.2 Phase 1 — Dynamic task definitions

Migration 5 creates the dynamic registry and moves the original catalog to
`legacy_task_definitions`. PostgreSQL preserves the existing foreign keys and
execution records. The engine still loads the JSON catalog for the legacy job,
worker and dispatch paths. Registry registration uses no broker connection,
topology or worker lookup.

The `taskdefinition` service canonicalizes inputs, resolves registration
replays, and validates new schemas and policies. Its private PostgreSQL adapter
commits the logical identity, counter and immutable version together. The
counter update locks only the logical definition being registered. A uniqueness
conflict on the registration key rolls back the allocation before the service
reads the winning version. The database enforces unique logical names, unique
definition/version pairs, unique registration keys, valid policy values, required
schemas and a foreign key from the version to its logical definition.
PostgreSQL `json` preserves the canonical schema number tokens for exact reads.

The controller and public Go client expose registration, bounded logical and
version listing, and exact version retrieval. The API uses explicit keyset
cursors with a default limit of 25 and a maximum of 100. The HTTP metrics record
latency and status by route template. Registration has an outcome counter for
creation, replay, conflict, schema/policy errors and service failures. Logs omit
schemas and registration keys.

### Phase 1 acceptance

| Criteria | Result | Evidence |
| --- | --- | --- |
| P1.1–P1.2 | Passed | Migration and running-service API tests verified independent registration while the legacy catalog was loaded. |
| P1.3–P1.7 | Passed | PostgreSQL tests using separate service instances and pools verified contiguous versions, matching and competing keys, replay of an older version, and identical contracts with distinct keys. |
| P1.8–P1.9 | Passed | Unit and API tests rejected invalid schemas and policies. PostgreSQL tests retrieved the original schema and resolved policy after subsequent registrations and after a restart with stricter configuration. |
| P1.10 | Passed | HTTP and SDK registry tests ran with the publisher unable to connect and job readiness returning 503. They also verified PostgreSQL outage and recovery. |
| P1.11–P1.12 | Passed | HTTP and SDK tests retrieved exact versions, followed definition and version cursors, and verified page limits and missing resources. |
| P1.13–P1.14 | Passed | A forced insert failure and same-key races verified full rollback. Exact retrieval and replay survived a real engine process restart. |
| P1.15–P1.16 | Passed | Race-enabled unit, dependency-boundary, PostgreSQL, RabbitMQ, HTTP, and retained-database restart suites passed. |
| P1.17 | Passed | Updated the OpenAPI contract, Bruno request collection, API and SDK guide, project plan, architecture, and [ADR 0016](decisions/0016-dynamic-task-definitions.md). |

### Checks run

- `go fmt ./...`, `make check`, and `go test -race ./...` passed.
- `make test-integration` passed against PostgreSQL 18.7 and RabbitMQ 4.4.1.
- `make test-phase4-restart` passed against a disposable PostgreSQL container
  with retained retry state.
- The built engine was restarted against an isolated schema while RabbitMQ
  was unreachable. Exact retrieval, replay after a default policy change,
  the Go guide example, and all six Bruno registry requests passed.
- OpenAPI references resolved, and the registry request and response schemas
  compiled and accepted the sample data. The Bruno YAML files parsed.
  GitHub Actions was unverified in this session.

### Phase 2 boundary

Phase 2 replaces legacy job admission with standalone tasks that pin exact
registry versions and snapshot the policy effective for each task. It removes
the startup catalog and legacy schema references in job admission, worker type
and result validation, and dispatch topology. Phase 2 also consolidates the
development migration baseline. Review those dependencies together before
replacing the job path, and verify that admission and replay both preserve the
version and policy chosen on the original submission.

Future workflow nodes can pin task or child workflow definition versions.
Runtime orchestration state belongs to the workflow node independently of its
executable task or child workflow run. Workflow persistence and execution are
later phases.

## D0.2 Phase 1B — Multi-tenancy foundation

Phase 1B starts from merged PR #3 and keeps Phase 1A’s schema validation,
content hashes, registration fingerprints, transactional allocation and cursor
semantics. Migration 6 introduces `tenants`, `api_keys` and
`operator_api_keys`. It backfills existing registry ownership to `phase1a`
and adds per-tenant uniqueness and a composite ownership foreign key. The
`system` tenant owns global definitions and cannot have tenant credentials.
The engine still ships its explicit, forward-only migration command.

The `tenant` and `authentication` services are shared by the operator CLI and
HTTP adapters. Credential plaintext appears in the creation response. Storage
holds only the secret hash and key metadata. PostgreSQL checks expiration and
revocation on every lookup. A scoped registry request carries an authenticated
`TenantContext` to the service and then an explicit resource owner to the
repository. Operator identity stays separate. The SDK accepts credentials and
an explicit scope for reads. The `stdlib` package supplies the pinned
`data.sha256` v1 manifest and a reusable handler.

Default startup requires PostgreSQL and exposes the registry and administration.
`ENABLE_LEGACY_EXECUTION=true` enables loopback-only development routes and
legacy background processing. Phase 2 removes that switch, the startup
catalogue and the legacy execution tables, then consolidates the migration
baseline.

[Administration and upgrade guide](../api/administration-v1.md) ·
[Registry and Go SDK](../api/task-definitions-v1.md)

### Phase 1B acceptance

| Criteria | Result | Evidence |
| --- | --- | --- |
| P1B.1 | Passed | Applied migration 6 over a seeded version 5 schema. Verified retained definition/version IDs, numeric schema tokens, timestamps, policies, hashes and fingerprints, legacy rows and a replay under the migration tenant. |
| P1B.2–P1B.4 | Passed | CLI and HTTP provisioned and looked up tenants and managed tenant keys. CLI bootstrap, listing and revocation worked for operator keys. The HTTP operator-key path returned 404. |
| P1B.5–P1B.7 | Passed | Cross-class requests returned 401. Both tables stored the expected SHA-256 hash of a 256-bit secret. Metadata omitted secrets. Expired keys failed, and repeat revocation took effect on a second engine instance. Both authentication paths failed closed when PostgreSQL disconnected. |
| P1B.8–P1B.12 | Passed | Scoped service and repository contracts passed architecture checks. Two tenants registered the same name and key concurrently and received independent version 1 records. Their replays and private reads stayed isolated. PostgreSQL rejected a cross-tenant foreign key. Caller-supplied ownership did not override authentication. |
| P1B.13–P1B.15 | Passed | Operator HTTP and CLI registered global versions. Both tenants discovered them with explicit scope and paginated results. A same-name private version remained the default, and ordinary credentials could not write to the global registry. |
| P1B.16–P1B.17 | Passed | The built-in installer replayed the expected version and rejected an incompatible occupant. Handler output matched the schema and known digests. The Go client authenticated, selected scope, preserved HTTP errors and refused redirects. |
| P1B.18–P1B.20 | Passed | The default binary started with a missing legacy catalogue and invalid RabbitMQ settings. Legacy routes were absent and registry and administration still worked. Explicit development-mode worker tests and existing migrations, execution, and architecture regressions passed. |
| P1B.21 | Passed | Updated OpenAPI, Bruno, operator and SDK guides, roadmap, configuration and the four tenancy ADRs. |

### Phase 1B checks run

- `go fmt ./...`, `make check`, `go vet -tags=integration ./...` and
  `go test -race ./...` passed.
- `make test-integration` passed against local PostgreSQL 18.7 and RabbitMQ
  4.4.1. `make test-phase4-restart` passed with a disposable PostgreSQL
  container and retained retry state.
- The compiled engine and CLI ran against an isolated database with an
  unusable broker URL and no legacy catalogue. The Go guide example passed.
  All six registry and eight administrative Bruno requests passed.
- The OpenAPI JSON and all local references validated. Bruno YAML parsing
  and `git diff --check` passed. GitHub Actions for Phase 1B is unverified.

### Operational scope and Phase 2 review

The system uses shared-schema application isolation supported by PostgreSQL
ownership constraints. RLS, per-tenant resource governance and worker or
RabbitMQ tenancy are future work. Tenant management is flat and operator keys
share administrative access. Direct deployment uses TLS, or HTTPS terminates at
a trusted proxy in front of a loopback-bound engine. A once-issued credential
whose response was lost can be revoked and replaced through metadata tooling.

Design choices within the specification include reserving `phase1a` as the
migration tenant, using an exclusive ID cursor for administrative listings,
and requiring an explicit manifest installation command. The Go definition
client now takes `ClientOptions` with endpoint and API key.

Before Phase 2, review the database model for the allowed exception between a
task’s execution owner and a system-owned global definition. Carry that
ownership through attempts, dispatch, worker fencing and retry processing.
Keep the legacy execution tests until the tenant-owned path exercises the same
durability guarantees.

## D0.2 Phase 2 — Tenant-aware standalone task execution

Phase 2 replaces job submission, inspection, persistence and the startup
catalog with authenticated standalone tasks. The engine resolves exact
private or global versions and commits input, effective policy and an initial
dispatch in one PostgreSQL transaction. The current contract and development
baseline are recorded in [ADR 0021](decisions/0021-tenant-standalone-execution.md).

### Acceptance evidence

| ID | Result | Verification |
| --- | --- | --- |
| P2.1 | Passed | The job capability and startup catalog are gone. The server test checks the removed job route returns 404. |
| P2.2 | Passed | Fresh schema initialization and idempotent migration ran on PostgreSQL 18.7. |
| P2.3 | Passed | Admission persists exact version IDs and rejects unknown or inaccessible versions. |
| P2.4 | Passed | Real PostgreSQL rejects cross-tenant task, definition, attempt, outbox, and current dispatch references. |
| P2.5 | Passed | The two-tenant broker test executes global SHA-256 plus private versions 1 and 2. |
| P2.6 | Passed | An injected outbox write failure rolls back the task insert. The deferred constraint rejects a missing current dispatch. |
| P2.7 | Passed | Concurrent identical keys create one task. Concurrent different content produces one success and one conflict. The same key succeeds independently in two tenants. |
| P2.8 | Passed | Admission tests verify override snapshots and replay after limits tighten. Lifecycle tests verify retry uses the task's persisted policy. |
| P2.9 | Passed | Tasks submitted during a network outage and a broker application restart execute after connectivity returns. PostgreSQL readiness remains available. |
| P2.10 | Passed | HTTP worker operations reject missing or revoked credentials. SDK tests cover a terminal 401 at each operation. A RabbitMQ 4.4.1 regression revokes one of two same-tenant keys and verifies that the healthy worker completes the returned task at the quorum delivery limit. |
| P2.11 | Passed | Workers resolve exact capabilities with scope and content hash. An incompatible built-in is rejected before subscribing. |
| P2.12 | Passed | Foreign tenant inspection, claim, renewal and completion are rejected. Identical worker IDs run independently. |
| P2.13 | Passed | Worker-first and publisher-first tenant topology both work, including after an application restart. |
| P2.14 | Passed | RabbitMQ 4.4.1 returned 403 for foreign queue consume/declare/delete, quarantine read/bind, foreign subscription setup and publication through the default or a foreign DLX exchange. |
| P2.15 | Passed | One shared recovery sweep handles two tenants and creates separate retry dispatches. Concurrent sweep and reconciliation tests preserve task and dispatch ownership. |
| P2.16 | Passed | Concurrent claims, claim loss, hard deadlines, lease recovery, exhaustion, stale fences and worker SIGSTOP/SIGKILL pass under race testing. |
| P2.17 | Passed | The real HTTP regression forces successful completion to commit, blocks its response until a heartbeat is rejected, then drops the response and verifies identical replay. A deterministic SDK test also covers the ordering. |
| P2.18 | Passed | Public Go client registration, submission and pagination and the authenticated Go worker ran in integration tests. |
| P2.19 | Passed | The integration suite and standalone CLI demonstration each execute the installed SHA-256 version for two restricted users through separate queues and attempt histories. |
| P2.20 | Passed | Applicable registry and durable lifecycle tests run against the new execution model, including PostgreSQL and RabbitMQ restart, reservation recovery and graceful shutdown. |
| P2.21 | Passed | API, operational and SDK guides, the OpenAPI document and Bruno collection were updated. OpenAPI references and Bruno YAML were checked structurally. |
| P2.22 | Passed | Migration rejects the previous ledger without changing it. Initialization and the supported data carryover are documented. |
| P2.23 | Passed | The normal server mounts authenticated task and worker routes and the legacy job routes return 404. |

### Checks run

`make check`, `go vet -tags=integration ./...`, `go test -race ./...`,
`make test-integration`, `make test-phase4-restart` and
`make test-phase2-broker` passed locally. The standalone engine, SHA-256
worker and sum worker binaries also ran against disposable PostgreSQL 18.7
and RabbitMQ 4.4.1. The demonstration verified two tenant-specific consumers,
cross-tenant inspection rejection and both private sum versions. Bruno
verification covered YAML parsing.

### Review focus and boundaries

Review tenant ownership predicates alongside their foreign keys, check that
broker permissions match the resources declared by both adapters, and follow
the completion replay window across worker shutdown. Registration is stateless
and broker credential provisioning remains independent of PostgreSQL. The
prerelease API and SDK must be upgraded together. Development environments
initialize a fresh schema and can carry over selected registry and credential
records. Legacy execution rows stay in their original database.
[Configuration and carryover](configuration.md)

## D0.2 Phase 3A — Workflow definition management

Migration 8 adds logical workflow definitions, immutable versions, nodes and
edges. A logical-row update serializes version allocation. Registration
fingerprints normalize consumer declarations and are checked before mutable
policy limits. Content hashes additionally pin each referenced task contract.
A single transaction inserts the version and graph. Tenant and version keys
constrain graph relationships in PostgreSQL.

Kahn's traversal checks DAG structure in O(V + E), excluding input sorting
and transitive ancestry. Ancestry comes from explicit edges, and the pure
mapping resolver handles RFC 6901 pointers, explicit nulls, literal wrappers,
and bounded expanded values. Named registration and anonymous validation
share the same schema, policy and DAG validation.

| Criteria | Status | Verification |
| --- | --- | --- |
| P3.1–P3.3 | Passed | Eight competing registrations allocated contiguous versions, and eight same-key requests committed one version. A conflicting key for a new name left no logical definition. |
| P3.4–P3.5 | Passed | PostgreSQL and authenticated API tests pinned both private and global task versions. Another tenant could neither reuse a private task nor see the original workflow. |
| P3.6–P3.10 | Passed | Unit cases cover cycles, duplicate dependencies, disconnected components, a diamond, ancestor references, pointer escaping and arrays, missing and null data, literal handling, and size and depth bounds. |
| P3.11–P3.12 | Passed | The live example registered its workflow schemas. Integration tests verified explicit policy round trips and replay after a reduction in allowed attempts. Anonymous validation checks suspension overrides. |
| P3.13 | Passed | PostgreSQL rejected a foreign private task reference and edges between versions of one logical workflow. |
| P3.14–P3.17 | Passed | The SDK registered, listed and retrieved immutable definitions through authenticated HTTP with no publisher or worker. The anonymous graph test resolves an exact task version without registry writes. |
| P3.18–P3.19 | Passed | The schema 7 fixture retained credentials, task contracts and an existing queued task and dispatch through migration 8. The complete standalone execution suite ran against the current schema. |
| P3.20 | Passed | OpenAPI, the Bruno collection, architecture and workflow API documentation were reviewed. The public Go example registered and read a four-node graph. |

## D0.2 Phase 3B — Checkpoints and durable suspension

The task row serializes all ownership-sensitive writes and suspension
transitions. A running attempt can save a checkpoint, complete, fail, or
suspend. Retryable failures and expiration of execution ownership update the
failure count. Suspension ends the attempt with status `suspended` and
increments only the suspension count. A resume queues the same task with a
new dispatch. Expiration or termination of the suspension fails the task with
a dedicated error code and creates no dispatch.

```mermaid
stateDiagram-v2
    queued --> running: Claim
    running --> succeeded: Success
    running --> failed: Terminal failure
    running --> retry_wait: Retryable failure within budget
    retry_wait --> queued: Retry activation
    running --> suspended: Suspend and checkpoint
    suspended --> queued: Resume with input
    suspended --> failed: Terminate or expire
```

The latest regular checkpoint carries its revision, originating attempt,
operation ID and fingerprint. A checkpoint write checks the revision and
current ownership and does not extend the lease or deadline. The suspension
snapshots and external inputs remain in separate history rows. The originating
attempt holds the replay metadata for suspension outcomes, including authorized
terminal rejections that never create a history row. Acknowledgement removes
the pending reference atomically and records the timestamp in history.

The SDK serializes checkpoint writes across copies of a task value and
reconciles uncertain responses with the same operation identity. Outgoing
suspensions and completions wait for active checkpoint operations to drain.
A suspension requires a confirmed revision. Ordinary success and failure
completion can proceed under valid ownership even if the revision remains
uncertain. The assignment's checkpoint, pending input and counters describe the
state seen when that attempt was claimed. The public task API exposes bounded history
pagination, exact resume and termination, and a status filter.

| Criteria | Status | Verification |
| --- | --- | --- |
| P3B.1–P3B.3 | Passed | Real checkpoint writes covered null, monotonic revisions, one winner for a concurrent revision, exact and conflicting replay, a superseded replay, invalid data, and unchanged lease timing. |
| P3B.4–P3B.7 | Passed | HTTP and RabbitMQ tests checked the terminal attempt outcome, durable history and lack of a new dispatch while waiting. A single worker processed another task while the first waited. Multiple interactions retained the same task ID. |
| P3B.8–P3B.10 | Passed | Claims exceeded the old total-attempt cap, failure exhaustion spanned a suspension, and zero suspension budget still allowed a checkpoint. Retry policy tests cover capped jitter. |
| P3B.11–P3B.13 | Passed | Exact-target idempotent resume returned one durable dispatch, including during a broker outage. Concurrent replay returned the original dispatch. |
| P3B.14–P3B.16 | Passed | A failed checkpoint left input pending, a persisted acknowledgement survived replacement, and history retained the original input. A later suspension acknowledged earlier input in the same transaction. |
| P3B.17–P3B.18 | Passed | Actual registered schemas validated checkpoints and suspension requests. Resume required both the registered and dynamic schemas. |
| P3B.19–P3B.21 | Passed | Tests checked expiration derived from PostgreSQL time, conflicting transitions, resume versus terminate, duplicate expiration sweepers, and termination replay. Expired or terminated tasks gained no attempt or dispatch. |
| P3B.22–P3B.24 | Passed | Fault injection dropped committed checkpoint and suspension responses. Suspension replay worked after a stale heartbeat and after later execution finished. SDK tests covered serial writes, handler-return coordination, suspension rejection for unreconciled revisions, ordinary completion after lost checkpoint acknowledgements, and 401 handling. |
| P3B.25–P3B.26 | Passed | Authenticated SDK inspection and filtering, cross-tenant denial and composite foreign-key checks ran on PostgreSQL. Resume succeeded with the publication connection offline. |
| P3B.27–P3B.28 | Passed | Worker-replacement and isolated PostgreSQL restart tests retained checkpoints and suspension history. Existing claim, retry, fencing, connection-loss and broker-restart regressions passed. |
| P3B.29 | Passed | Fresh schemas initialized through version 9. A clean schema 8 upgrade preserved tenant credentials. An older schema seeded with legacy immutable hashes was refused before any schema 9 changes. |
| P3B.30–P3B.31 | Passed | The public planning example completed two interactions on three workers. Both examples built as a separate consumer module. OpenAPI references and Bruno YAML validated. |

### Verification scope

The integration suite uses PostgreSQL and RabbitMQ with isolated fixture
resources. The restart checks use disposable service containers. The outage
test partitions the publisher, commits resume and restarts the engine
against its retained database. The restart check restarts PostgreSQL while a
task is suspended. The worker tests kill child OS processes before and after
durable writes. The SDK tests inject credential rejection at the checkpoint
and suspension endpoints. An integration test withholds checkpoint responses
after PostgreSQL commits and verifies that success, retryable failure and
permanent failure finish on their original attempts. Only the retryable
failure consumes the failure budget. Exact engine termination at commit and a RabbitMQ
restart during resume are tracked in [Phase 6](d01-d02-plan-history.md#d02-phase-6-fault-injection-follow-up).
The new Bruno requests were syntax-checked and the corresponding
API paths were exercised through the Go SDK and HTTP tests.

Review [the migration](../internal/platform/postgres/migrations/000009_task_suspensions.up.sql)
and the [upgrade guide](configuration.md#upgrade-to-durable-workflow-orchestration) with any retained
registry before deploying. Verify the lock and replay paths together when
changing task transitions. Human authorization and external effect idempotency
remain consumer responsibilities.

## D0.2 Phase 4 — Workflow run admission

Phase 4 started from merged PR #6 at `05432b6`. The workflow run service
accepts a registered exact version or an inline declaration through the same
admission path. The existing worker protocol executes eligible workflow tasks
using their pinned task capabilities.

### Runtime persistence and transaction

`workflow_runs` retains the declaration mode's exact registry version when
present, the definition content hash, workflow input, schemas and output
mapping. `workflow_run_nodes` stores each node's distinct runtime identity,
stable task ID and input mapping. `workflow_run_edges` connects node IDs in the
same tenant and run. The task row contains the effective policy, authoritative
execution state and pinned task definition reference. Immutable task schemas
remain in the task definition registry.

Admission resolves immutable contracts and prepares root inputs before the
transaction. It applies node overrides to task definition defaults and validates
the effective policy against current limits. The run, all nodes and edges, all
tasks, root outbox rows and preparation-failure events commit together. Composite
foreign keys constrain run ownership, the node-task pairing and the registered
definition reference. A blocked task has SQL NULL input and no dispatch ID.
Resolved JSON null is stored as a JSON value.

A missing pointer target, invalid traversal or oversized resolved input produces
`input_mapping_failed`. A root schema mismatch produces `invalid_task_input`.
Each creates a failed zero-attempt task and terminal event. Valid independent
roots keep their dispatch obligations. Invalid workflow input, definition or
effective policy rejects the submission. Unexpected schema and storage errors
abort admission.

### Replay and terminal events

The run submission key is scoped to the execution tenant. The fingerprint
covers the exact reference or normalized inline declaration plus canonical
input. Correlation metadata and current engine policy have no effect on replay
identity. The service checks a committed key before policy revalidation.
Concurrent inserts contend on the run key, so only the winner writes the graph
and dispatch rows.

A PostgreSQL trigger writes a terminal event when a workflow task enters
`succeeded` or `failed`. It covers normal completion, permanent failure,
retry exhaustion, lease expiry and timeout recovery, invalid suspension,
suspension budget exhaustion, suspension expiration, external termination and
root preparation failure. Unique task identity prevents duplicate events.
Retry wait, voluntary suspension and resumption leave no terminal event.
Standalone tasks have no workflow events.

The event references the immutable runtime node through a composite foreign
key. This avoids acquiring a run lock from the task transaction. A PostgreSQL
test held an exclusive run lock while completion and its event committed. An
injected failure on event insertion rolled back the attempt and task updates.

### Acceptance evidence

| Criteria | Status | Verification |
| --- | --- | --- |
| P4.1–P4.4 | Passed | Submitted an older exact version after publishing newer workflow and task versions. Admitted an anonymous declaration without registry writes. Invalid workflow input left no records. Inline mapping depth matches registry admission. Read the persisted snapshots through the SDK. |
| P4.5–P4.7 | Passed | Verified complete runtime materialization, disconnected components, stable run/node/task IDs on replay, and rollback on node, edge, task, outbox and event failures. |
| P4.8–P4.10 | Passed | An existing worker executed roots. A blocked node had no lease, attempt or dispatch and its claim was declined. All five effective policy fields were checked, including on blocked tasks. |
| P4.11–P4.13 | Passed | Verified resolved JSON null, missing pointers, invalid traversal, oversized mapped input, schema mismatch, and continued eligibility and execution for valid roots. Unexpected schema failures rejected admission. |
| P4.14–P4.16 | Passed | Verified separate key scope, conflicting reuse, normalized replay under stricter limits, one winner among 12 concurrent submissions, and dispatch after RabbitMQ recovered. |
| P4.17–P4.20 | Passed | Verified each terminal path, replay deduplication, non-terminal exclusions, standalone completion without an event, atomic event failure rollback, and pending events retained across an isolated PostgreSQL restart. |
| P4.21–P4.23 | Passed | Exercised all five SDK operations, task ownership, pagination and current task status via HTTP. Denied cross-tenant inspection and definition access. Composite constraints rejected inconsistent ownership and duplicate or self edges. |
| P4.24–P4.25 | Passed | Initialized fresh schemas at version 10 and verified an in-place schema 9 upgrade. Compared retained definition, task, attempt, checkpoint, suspension, outbox and API-key records. Existing execution, suspension, PostgreSQL restart and RabbitMQ restart regressions passed. |
| P4.26 | Passed | Ran the reference consumer against PostgreSQL and RabbitMQ. The two runs contained six tasks. Three roots executed and each had a pending terminal event. The fan-out/fan-in dependents remained blocked. Built the same example in an independent scratch Go module against this checkout. |
| P4.27 | Passed | Updated README, architecture, plan, configuration, ADR, API, OpenAPI and Bruno requests. Parsed OpenAPI and checked local references. Parsed the Bruno YAML and JSON request bodies. The SDK and HTTP tests exercised the same routes. |

### Checks executed

- `go fmt ./...` and `make check` for formatting, vet, unit tests and build.
- `go test -race ./...` and `go vet -tags=integration ./...`.
- `make test-integration` against real PostgreSQL and RabbitMQ with the race
  detector, including the public SDK consumer and retained schema 9 upgrade.
- `make test-phase4-restart` and `make test-phase2-broker` with disposable
  containers.
- OpenAPI JSON and local reference checks, Bruno YAML and JSON body parsing,
  documentation review, and `git diff --check`.

### Scope and review focus

A Phase 4 run remains running after roots finish. Phase 5 owns event
processing, dependency activation, branch failure propagation and aggregate
workflow status and output. Pending events contain stable task references
and have bounded global and per-run discovery indexes.

Review the deferred node-to-task and task-to-outbox constraints alongside the
terminal trigger, particularly its key-share lock on immutable node identity.
Review replay before policy revalidation and the distinction between unresolved
SQL NULL and resolved JSON null. Migration 10 preserves the Phase 3B definition
hashes and worker result contract. [ADR 0024](decisions/0024-workflow-run-admission.md)

## D0.2 Phase 5 — Durable workflow orchestration

Phase 5 uses the Phase 4 runtime graph and terminal event ledger. The
processor starts with `serve` and is joined during shutdown. Registered and
anonymous graphs use the same runtime path and the existing worker protocol.

```mermaid
stateDiagram-v2
    state Task {
        blocked --> queued
        blocked --> failed: input preparation
        blocked --> skipped: dependency failure
        queued --> running
        running --> succeeded
        running --> failed
        running --> retry_wait
        retry_wait --> queued
        running --> suspended
        suspended --> queued: resume
        suspended --> failed: expiration or termination
    }
    state Workflow {
        run_running --> run_succeeded: validated output
        run_running --> run_failed: task or output preparation failure
    }
```

Each identified event gets its own transaction. The PostgreSQL adapter
acquires a run lock with `FOR NO KEY UPDATE SKIP LOCKED`, then revalidates
the exact event's tenant, run and eligibility under an event lock. The
processor evaluates a snapshot of task statuses and immutable edges. It
loads referenced outputs on demand through the existing mapping resolver.
It validates each prepared input against its pinned definition and retains
the task's original identity and execution policy. It updates affected tasks
in ID order, inserts the outbox dispatches, finalizes the workflow when
eligible, and acknowledges the source event in the same transaction.

A failed or skipped node propagates through every reachable blocked
descendant. Independent tasks continue and all declared nodes contribute to
the aggregate result. The run stays running until no task is nonterminal.
Successful tasks keep their results when the workflow fails output
preparation. Outstanding events still receive an acknowledgement after
terminal workflow completion.

Storage, schema compilation and invariant failures roll back the
transaction. A separate conditional write schedules a durable retry with
capped exponential full jitter. PostgreSQL supplies the clock and the
observed generation guards against stale retry writes. Retryable events
have no attempt limit. Execution retries continue to use each task's
policy and failure budget.
[Orchestration decision](decisions/0025-durable-workflow-orchestration.md)

### Operations

The default poll interval is 250 ms, with a batch size of 100. Retry windows
start at 250 ms and cap at 60 seconds. Discovery, each event transaction and
retry metadata writes have separate deadlines of 5, 10 and 5 seconds by
default. A timed-out transaction schedules its retry under a fresh deadline.
The event counter includes
acknowledgements, processing and retry-write errors, lock contention, task
activations and skips, and workflow outcomes. The duration histogram
measures candidate transactions. The pending gauge samples up to 1,000
events and the oldest-age gauge includes events scheduled for retry.
Identifiers and sanitized error classifications appear in logs. Metric
labels are bounded and carry no resource IDs. Transition counters reflect
committed changes. [Configuration](configuration.md)

### Review focus

Check the run → event → ordered task → outbox lock sequence and the exact
retry-generation predicate. Check that input and output schema mismatches
commit deterministic outcomes while stored-schema and persistence failures
roll back. The selection order can rediscover events from a busy run.
This milestone measures that contention without adding a scheduler. See
the Phase 6 fault-injection follow-ups for separate suspension and resume
commit-boundary tests. [Project plan](d01-d02-plan-history.md#d02-phase-6-fault-injection-follow-up)

### Acceptance evidence

| Criteria | Result | Verification |
| --- | --- | --- |
| P5.1–P5.5 | Passed | PostgreSQL discovery, one-event batches, competing processors, a held run lock, independent runs, and a static-input join driven by persisted predecessor statuses. |
| P5.6–P5.9 | Passed | Live SDK execution of linear and diamond workflows, multiple roots, a disconnected component, direct and transitive output references, escaped pointers, arrays, whole documents and explicit null. |
| P5.10–P5.13 | Passed | Pinned input schema checks, unchanged resolved input and policy, one initial dispatch under concurrent predecessor completion, dispatch rollback, zero-attempt preparation failures, and retry on a stored-schema compilation error. |
| P5.14–P5.17 | Passed | Transitive and shared descendant skipping, zero skipped attempts or dispatches, one event per skipped task, continued independent work, and a suspended task resumed through the public API. |
| P5.18–P5.21 | Passed | Runs remained running with outstanding work, final output came from the original run snapshot after a newer version was registered, and mapping or schema failure preserved task results. A delayed event preserved the terminal result and timestamps. |
| P5.22–P5.25 | Passed | Injected failures after activation, dispatch insertion, propagation and finalization rolled back all effects with acknowledgement. Repeated failures advanced durable retry metadata across 20 consecutive failures. Duplicate discovery and a stale retry writer preserved committed outcomes. |
| P5.26–P5.29 | Passed | Abrupt processor exit and graceful cancellation rolled back an open event transaction. A replacement processed the retained event. An isolated PostgreSQL restart preserved and resumed a failed event obligation. Publisher disconnection left an unpublished dependent dispatch that was delivered after reconnect. Execution completed under a held run lock and authenticated tenants saw only their own run and skipped task. |
| P5.30–P5.33 | Passed | Metrics showed committed skips, workflow failures and acknowledgements. Fresh schema 11 initialization and schema 10 upgrade retained events and pinned hashes and advanced the existing run. Standalone execution, suspension, tenant and authentication regressions passed. |
| P5.34–P5.35 | Passed | The three public SDK scenarios built from a separate Go module against this checkout and ran against PostgreSQL and RabbitMQ. Updated the API contract and Bruno requests. Parsed the OpenAPI JSON and all 63 Bruno YAML files. The Bruno UI was unverified. |

Executed `go fmt ./...`, `make check` (format validation, vet, unit tests,
and build), `go vet -tags=integration ./...`, `go test -race ./...`,
`make test-integration`, `make test-phase4-restart`, and
`make test-phase2-broker`. The focused race-enabled Phase 5 suite also passed
three consecutive repetitions. The schema upgrade was tested on retained
test data in isolated schemas. The restart targets restarted disposable
database and broker containers.

The deadline regression tests held PostgreSQL locks during discovery,
event acknowledgement and retry writes. An unrelated run finalized in the
same poll while the advisory lock still blocked the first event. The blocked transaction
rolled back its activation and dispatch, and the event recovered through
ordinary polling after lock release. Cancelling the service during a
blocked retry write preserved the pending event and returned promptly.
The focused race-enabled timeout, replay guard and shutdown tests passed
five consecutive repetitions.


## D0.2 Phase 6 — Integration and reliability verification

PR #8's merge commit is the baseline. Verification exercised the complete
workflow engine through the public Go API, PostgreSQL and RabbitMQ. All
three deferred Phase 3B scenarios passed. The suite also exercised a
seven-node registered and inline workflow, branch exhaustion, process
failover with two replicas, supported migration paths and bounded Go SDK
payloads. The phase added verification and documentation without changing
runtime contracts or schema.

The [reliability matrix](reliability.md) records all 35 criteria, the
transaction commit boundaries, process-level cases and remaining gaps.
[Operations](operations.md) inventories signals and recovery behavior.
[Known limitations](known-limitations.md) records reconciliation overhead,
discovery fairness, schema compilation and durable history growth.

The [performance baseline](performance-baseline.md) measured five local
workloads. It includes a 1,000-task burst, 100 seven-node runs with one and
two replicas, 20 thirty-node runs and one 100-node run. The benchmark
reports end-to-end and component latency, durable backlog and sampled
resource consumption.

### Checks executed

- `make check`, `go vet -tags=integration,reliability ./...` and
  `go test -race ./...` passed.
- `make test-workflow-reliability`, `make test-workflow-fault-injection`,
  `make test-integration`, `make test-phase4-restart` and
  `make test-phase2-broker` passed on disposable PostgreSQL and RabbitMQ.
- `make benchmark-workflow` completed all five recorded cases. The benchmark
  uses build and process settings documented with the results.
- `git diff --check`, local documentation link checks and the CI YAML parse
  passed. Remote GitHub Actions execution is unverified.

### Readiness and review focus

No critical correctness defect surfaced in the verified scenarios. The
Phase 6 evidence supports review for D0.2 completion and subsequent D0.3
planning. Review the PostgreSQL and AMQP acknowledgement proxies, the
invariant queries, and the limits of the local load measurements. Long-duration
soak and production deployment behavior were outside the test envelope.
