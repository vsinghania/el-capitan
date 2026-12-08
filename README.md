# Workflow Engine

A durable execution service with a Go client and worker SDK, developed and published independently of its consumers. Start with durable background jobs, then grow into multi-task workflows.

## Start the current increment

Install the latest Go 1.27 patch, Make, OpenSSL and Docker with Compose. Then run:

```sh
make env
make infra-up
make migrate
make serve
```

`make env` creates a private, ignored `.env` with random local database and broker
passwords. It preserves existing database settings and adds missing broker settings
to phase 1 files. PostgreSQL 18 listens on loopback port `54329`; RabbitMQ 4.4
listens on loopback port `56729`. Both use retained volumes. `make infra-stop`
stops the dependencies without deleting their data.

`make migrate` explicitly applies embedded forward migrations. `make startup-check`
checks schema compatibility, compiles the task catalog and atomically registers
its immutable schema definitions in the legacy catalog table. Repeat it safely; a changed schema
requires a new versioned task type. It does not check RabbitMQ or execute jobs.

`make serve` starts the admission API at `127.0.0.1:8080`. Known broker outages
reject new submissions with `503`; inspection and matching duplicate requests
remain available while PostgreSQL is healthy. The dynamic task definition
registry also remains available. Stop the API with Ctrl-C.

In a second terminal, start a worker. Repeat the command in a separate terminal
with `WORKER_ID=sum-2` to run two independent workers.

```sh
set -a
. ./.env
set +a
WORKER_ID=sum-1 go run ./examples/sum-worker
```

The worker reads `BROKER_URL` and defaults `WORKFLOW_SERVICE_URL` to
`http://127.0.0.1:8080`. Only the service uses the database. The example imports
the root Go SDK and registers the generic `demo.sum.v1` handler.

In another terminal, submit a job:

```sh
curl -i http://127.0.0.1:8080/v1/jobs \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: quickstart-sum-1' \
  -d '{"type":"demo.sum.v1","input":{"numbers":[1,2,3]}}'
```

The first request returns `202`. Repeat it with the same key and content to get
the same job with `200`. Changing the content returns `409`. Use the returned
`Location` to inspect the job and add `/attempts` to read its attempt history.
With a worker running, the job reaches `succeeded` with `"result":{"sum":6}`.
The [OpenAPI contract](api/openapi.json) and [worker protocol](api/worker-v1.md)
describe submission, inspection and worker operations.

For an API client, open the [Bruno collection](api/bruno/README.md), select **Local**
and run it in order. It includes job and attempt inspection, submission
replay/conflict checks, task definition registration and validation examples.

`GET /healthz` reports process liveness. `GET /readyz` checks PostgreSQL and the
RabbitMQ publisher, including topology and broker flow status.
`GET /metrics` exposes process-local Prometheus HTTP, submission, heartbeat,
retry, expiry, reconciliation, scan lag, pending publication and registry
registration metrics.

To use an existing database and broker, supply `DATABASE_URL` and `BROKER_URL`:

```sh
go run ./cmd/workflow-engine migrate
go run ./cmd/workflow-engine check
go run ./cmd/workflow-engine serve
```

Configuration is listed in [.env.example](.env.example). The default catalog is
[config/tasks.json](config/tasks.json); override it with `CATALOG_PATH`.
Durations in the catalog use explicit `_ms` fields. Omitted policies use defaults;
explicit zero settings fail validation.

The service defaults to a 30-second lease, 10-second heartbeat, one-second
recovery and retry scans, and five-second reconciliation scans for dispatches
unclaimed for at least five minutes. Each scan considers up to 100 candidates.
Configuration uses the `EXECUTION_*` settings in [.env.example](.env.example).
The heartbeat interval can be at most one third of the lease. Workers learn
the cadence on claim. Set `WorkerOptions.ShutdownDrain` for a drain other than
five seconds.

If upgrading from D0.1 Phase 3, stop that engine and its workers before
running `make migrate`. Back up the database before the upgrade and restart with
the current engine and SDK. Short leases require an SDK that renews. Migration 4
preserves existing attempts and dispatches. See
[ADR 0015](docs/decisions/0015-durable-execution-lifecycle.md).

## Register dynamic task definitions

D0.2 Phase 1 exposes a PostgreSQL-backed registry through
`POST /v1/task-definitions`. List logical names, discover available versions and
retrieve the exact version to obtain its input/output schemas and resolved
execution policy. The [API and Go client guide](api/task-definitions-v1.md)
includes examples.

Stop the old engine before applying migration 5 with `make migrate`, then
restart with the current engine. Migration 5 preserves the legacy catalog, job,
task, attempt and outbox data. No volume or queue reset is needed. The
new registry starts empty. The job API and worker protocol continue using the
startup catalog until standalone task execution in Phase 2.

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

D0.2 Phase 1 adds the dynamic task definition registry alongside durable job
execution, including renewable ownership, retries, recovery, reconciliation
and bounded worker drain. The
[implementation phases](docs/implementation.md) track verification evidence.

## Product scope

Applications submit and inspect jobs through the service API. Consumer-owned
Go workers use the SDK to subscribe to RabbitMQ, claim work, renew leases and
report outcomes. Only the service accesses execution storage. Each engine
deployment configures one broker.

The first release targets a local, trusted setup with one consuming application
and multiple workers. It includes submission deduplication, compatible dispatch,
per-task-type execution policies, crash recovery, stale-result rejection, durable
results/history and basic telemetry. Known broker outages reject new submissions;
committed work remains recoverable through the outbox.

Consumers own task code, worker deployment, credentials and idempotent external
effects. Execution is at least once with bounded attempts. Cancellation cannot
forcibly terminate arbitrary Go handlers. Embedded engine operation, shared
deployment security, per-job overrides and DAGs are outside D0.1.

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
