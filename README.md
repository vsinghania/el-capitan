# Workflow Engine

A durable execution service in Go with a Go worker SDK, developed and published independently of its consumers. Start with durable background jobs, then grow into multi-task workflows.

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
its immutable schema definitions using GORM. Repeat it safely; a changed schema
requires a new versioned task type. It does not check RabbitMQ or execute jobs.

`make serve` starts the admission API at `127.0.0.1:8080`. Known broker outages
reject new submissions with `503`; inspection and matching duplicate requests
remain available while PostgreSQL is healthy. Stop the API with Ctrl-C.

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
The [OpenAPI contract](api/openapi.json) covers clients and the
[worker protocol](api/worker-v1.md) covers SDK and worker operations.

For an API client, open the [Bruno collection](api/bruno/README.md), select **Local**
and run it in order. It includes job and attempt inspection, submission
replay/conflict checks and validation examples.

`GET /healthz` reports process liveness. `GET /readyz` checks PostgreSQL and the
RabbitMQ publisher, including topology and broker flow status.
`GET /metrics` exposes process-local Prometheus submission/request counters and
request duration histograms.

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

## Verification

```sh
make check
make test-integration
```

`make check` checks formatting, vets, tests and builds all packages without running
dependencies. `make test-integration` runs race-enabled PostgreSQL, HTTP and AMQP
tests. PostgreSQL tests use isolated generated schemas. Settings come from `.env`,
or exported `TEST_DATABASE_URL` and `TEST_BROKER_URL` for separate dependencies.
No destructive reset is required. Integration tests have a 60-second suite timeout.

## Current status

The service supports durable admission, RabbitMQ dispatch, named worker claims,
result reporting and attempt inspection. In Phase 3, handler failures end the
job and an abandoned attempt can remain running after its deadline. Phase 4
adds heartbeat renewal, retry scheduling and crash recovery. The
[implementation phases](docs/implementation.md) track verification evidence.

## Product scope

Applications submit and inspect jobs through the service API. Consumer-owned
Go workers use the SDK to subscribe to RabbitMQ, claim work and report outcomes.
The D0.1 release also requires heartbeats. Only the service accesses execution
storage. One broker is configured per engine deployment.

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
- [Agent guidelines](AGENTS.md): engineering and readability standards.
- [ADR 0001](docs/decisions/0001-module-and-toolchain.md): module identity and Go baseline.
- [ADR 0002](docs/decisions/0002-service-and-consumer-boundary.md): product boundary.
- [ADR 0003](docs/decisions/0003-persistence-and-dispatch.md): GORM, PostgreSQL, catalog and broker decisions.
- [ADR 0004](docs/decisions/0004-durable-admission.md): phase 2 admission and idempotency contract.
- [ADR 0013](docs/decisions/0013-worker-dispatch-and-ownership.md): phase 3 dispatch and ownership.

The module is `github.com/vsinghania/workflow-engine`; the root package is named
`workflow` and exports the Go worker SDK. Dependencies are pinned in
`go.mod` and `go.sum`; no sibling repositories or local path replacements are used.
