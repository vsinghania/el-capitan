# D0.1 implementation phases

These are reviewable increments within D0.1, not separate services or releases.
Finish and verify each phase before starting the next. Execution acceptance
criteria in the project plan remain unverified until their behavior exists.

| Phase | Deliverable | Exit evidence | Status |
| --- | --- | --- | --- |
| 1 — Foundation | Architecture/ORM decisions, configuration, domain policy validation, schema compilation, explicit migrations, GORM catalog registration and local PostgreSQL setup. | Static/unit checks and real PostgreSQL tests for catalog atomicity, concurrency, compatibility and retained state. | Complete; locally verified |
| 2 — Admission | HTTP submission/inspection, canonical request identity, concurrent deduplication, policy snapshots and acceptance/outbox atomicity. | Invalid inputs create no work; duplicate submissions resolve to one job; known broker outages reject new work; inspection survives restart. | Complete; locally verified |
| 3 — Dispatch and workers | RabbitMQ topology, confirmed outbox publication, registration/routes, named-dispatch claims, bounded Go SDK and generic consumer. | Two workers execute compatible work; duplicate messages do not create attempts; claims/completions reconcile lost responses. | Complete; locally verified |
| 4 — Durable lifecycle | Heartbeats, absolute deadlines, retries, crash recovery, reconciliation and bounded shutdown. | Real transactional race tests and failure demos establish fencing, retry/exhaustion and stale-owner rejection. | Pending |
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
