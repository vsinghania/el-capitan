# Workflow Engine

A durable execution service with a Go client and worker SDK, developed and published independently of its consumers. Start with durable background jobs, then grow into multi-task workflows.

## Start the registry

Install Go 1.27, Make, OpenSSL and Docker with Compose.

```sh
make env
make db-up
make migrate
make serve
```

`make env` creates a private, ignored `.env`. PostgreSQL 18 listens on
loopback port `54329`. The API defaults to `127.0.0.1:8080`. It requires
PostgreSQL and an up-to-date schema. `GET /healthz` reports liveness,
`GET /readyz` checks PostgreSQL, and `GET /metrics` exposes Prometheus metrics
for HTTP, credential checks, administration and registry outcomes.

D0.2 Phase 1B adds authenticated tenant-private and global task definitions.
Migration 6 preserves Phase 1A records under the `phase1a` tenant. The
migration applies in place after the previous engine stops. An operator
provisions credentials before clients access the registry.

- [Administration and upgrade guide](api/administration-v1.md)
- [Registry API and Go examples](api/task-definitions-v1.md)
- [OpenAPI contract](api/openapi.json)
- [Bruno collection](api/bruno/README.md)

## Run legacy jobs in development

To exercise the D0.1 jobs and workers on loopback, explicitly enable the
legacy path. Use this mode only in a trusted development environment.

```sh
make infra-up
ENABLE_LEGACY_EXECUTION=true make serve
```

The startup warning identifies this mode. Startup loads the configured
`CATALOG_PATH` and starts the RabbitMQ publisher and execution maintenance.
Job readiness requires RabbitMQ here. The tenant registry and administrative
APIs still depend only on PostgreSQL. Configuration, including direct TLS,
is listed in [.env.example](.env.example).

In another terminal, export settings from the local environment and run
the sum worker.

```sh
set -a
. ./.env
set +a
WORKER_ID=sum-1 go run ./examples/sum-worker
```

```sh
curl -i http://127.0.0.1:8080/v1/jobs \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: quickstart-sum-1' \
  -d '{"type":"demo.sum.v1","input":{"numbers":[1,2,3]}}'
```

A new request returns 202. Use the returned `Location` to inspect the
job and append `/attempts` for its history. The worker produces
`{"sum":6}`. Phase 2 replaces these development routes with tenant-aware
standalone task execution. [D0.1 worker protocol](api/worker-v1.md)

## Verification

```sh
make check
go test -race -timeout=60s ./...
make test-integration
make test-phase4-restart
```

`make check` checks formatting, vets, tests and builds all packages without running
dependencies. `make test-integration` runs race-enabled PostgreSQL, HTTP and AMQP
tests. PostgreSQL tests use isolated generated schemas. Settings come from `.env`,
or exported `TEST_DATABASE_URL` and `TEST_BROKER_URL` for separate dependencies.
No destructive reset is required. Integration tests have a 60-second suite timeout.

The integration suite starts independent SDK worker processes, kills an owner
after RabbitMQ ACK, and verifies autonomous retry and stale-owner rejection.
`make test-phase4-restart` provisions a disposable PostgreSQL container, restarts
it with retained data, and checks retry eligibility after service and worker
restart. It uses the configured integration broker and its own generated queue.

## Current status

Phase 1B covers the authenticated registry, administration and the reusable
`data.sha256` contract and handler. Phase 2 connects those definitions to
tenant-owned task execution. Workflow orchestration and resource governance
come later. [Implementation evidence](docs/implementation.md#d02-phase-1b--multi-tenancy-foundation)

## Project documents

- [Plan](docs/plan.md): scope, roadmap and D0.1 acceptance criteria.
- [Implementation phases](docs/implementation.md): phase boundaries and evidence.
- [Architecture](docs/architecture.md): dependency direction and responsibilities.
- [Task definitions API and Go SDK](api/task-definitions-v1.md) covers registry usage.
- [ADR 0016](docs/decisions/0016-dynamic-task-definitions.md) records registry versioning and the workflow node decision.
- [Agent guidelines](AGENTS.md): engineering and readability standards.
- [ADR 0001](docs/decisions/0001-module-and-toolchain.md): module identity and Go baseline.
- [ADR 0002](docs/decisions/0002-service-and-consumer-boundary.md): product boundary.
- [ADR 0003](docs/decisions/0003-persistence-and-dispatch.md): GORM, PostgreSQL, catalog and broker decisions.
- [ADR 0004](docs/decisions/0004-durable-admission.md): phase 2 admission and idempotency contract.
- [ADR 0013](docs/decisions/0013-worker-dispatch-and-ownership.md) records Phase 3 dispatch and ownership.
- [ADR 0015](docs/decisions/0015-durable-execution-lifecycle.md) records Phase 4 leases, retries, recovery and reconciliation.

The module is `github.com/vsinghania/workflow-engine`; the root package is named
`workflow` and exports the Go client and worker SDK. Dependencies are pinned in
`go.mod` and `go.sum`; no sibling repositories or local path replacements are used.
