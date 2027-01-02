# El Capitan — guide for Claude Code

@AGENTS.md

`AGENTS.md` above is the canonical, binding guide for architecture, Go style,
errors, concurrency, logging, tests and git conventions. This file adds a map,
verified commands and the invariants that are easy to break. For TypeScript work,
also read [sdk/typescript/AGENTS.md](sdk/typescript/AGENTS.md).

## What this is

A durable, multi-tenant workflow engine: one Go server backed by PostgreSQL,
with RabbitMQ carrying task notifications. Consumers write task handlers with
the Go or TypeScript SDK. PostgreSQL is authoritative. Broker messages are hints.

## Map

| Path | Owns |
| --- | --- |
| `cmd/el-capitan` | Commands (`serve`, `migrate`, `check`, administration) and process assembly in `server_wiring.go` and `serve.go`. |
| `internal/taskdefinition`, `internal/workflowdefinition` | Immutable, versioned contracts and DAGs. `internal/displayname` has the rules of their mutable display names. |
| `internal/task`, `internal/workflowrun` | Admission and inspection of tasks and runs. |
| `internal/schedule` | Cron, fixed-delay and one-time schedules. `schedule_service.go` manages them and `schedule_timing.go` holds pure timing. `scheduler_service.go` runs the loops in `schedule_trigger.go` and `schedule_reconciliation.go`. |
| `internal/orchestration` | Terminal task events, DAG progress and run completion. |
| `internal/execution` | Claims, leases, fencing, retries, suspension and the lifecycle loops. |
| `internal/dispatch` | Outbox publishing to RabbitMQ. |
| `internal/tenant`, `internal/authentication` | Tenants, their status and API keys. |
| `internal/provisioning` | Tenant creation and broker credential rotation through the RabbitMQ Management API. |
| `internal/httpserver/internal/<feature>` | Controllers, DTOs and error mapping. |
| `internal/platform` | PostgreSQL, migrations, telemetry, cron parsing and other narrow infrastructure. |
| `api/` | OpenAPI and protocol documents. The canonical wire contracts. |
| `sdk/go`, `sdk/typescript` | Independent SDKs. `sdk/go` is a separate Go module joined by `go.work`. |

A capability keeps its core in the package root, PostgreSQL code in
`internal/postgres` and construction in `factory`. `architecture_test.go` lists
every package's allowed imports. Add an entry when you add a package.

`serve` starts the publisher, execution lifecycle, orchestration and scheduler.
Each has a `Run(ctx)` that owns its goroutines and returns once they stop. Keep
each independent loop in its own file, as `internal/execution` and
`internal/schedule` do.
`serve` cancels and joins them before PostgreSQL closes.

## Commands

| Command | Use |
| --- | --- |
| `make fmt` | Format Go. |
| `make check` | Formatting, vet, unit tests and builds for both Go modules, TypeScript checks and generated code. Needs `npm ci --prefix sdk/typescript` once. |
| `make test-race` | Unit tests with the race detector. |
| `make env infra-up` | Create a local `.env` and start PostgreSQL and RabbitMQ with loopback ports. |
| `make env up` | Run the full stack in containers, with the engine and broker on the `dark-platform` network. |
| `make ps`, `make logs`, `make down` | Inspect or remove that stack. The volumes stay. `make reset` deletes them after a prompt. |
| `make smoke-platform` | Check that stack with a worker in another container, in an isolated project. |
| `make test-bruno` | Run the Bruno collection against its own disposable stack and worker. |
| `make migrate startup-check` | Apply and verify migrations on the configured database. |
| `make test-integration` | Integration tests in isolated schemas. Needs the containers. |
| `go vet -tags=integration,reliability ./...` | Vet tagged tests in the workspace. |
| `make generate-sdk` | Regenerate Go wire code after editing `api/`. |
| `make serve` | Run the server with `.env`. |

Run one integration package with `TEST_DATABASE_URL` set from `DATABASE_URL`:
`go test -race -tags=integration ./internal/schedule/internal/postgres`.
See [CONTRIBUTING.md](CONTRIBUTING.md) for reliability targets.

Use `GOWORK=off` to build or test the server module on its own. In this
workspace `go mod tidy` also resolves the SDK that tagged tests import. Do not
commit that requirement to the root `go.mod`.

## Migrations and PostgreSQL

- Add a numbered pair in `internal/platform/postgres/migrations` and raise
  `schemaVersion` in `migration_runner.go`. The server requires an exact match.
- Write lock-sensitive SQL explicitly. Lock the owning row, then read
  `clock_timestamp()`, then recheck state. Background discovery takes no locks
  and each candidate is processed in its own `SKIP LOCKED` transaction.
- Resolve definitions and validate JSON Schemas before opening a transaction.

## Invariants

- Scope every query and foreign key by `tenant_id`. The `system` tenant owns
  global definitions and never owns runs, tasks or schedules. A resource of
  another tenant is reported as not found.
- New work requires an active tenant. Check it with `internal/tenant/admission` in
  the admitting transaction. Execution, recovery and orchestration never check it,
  so accepted work of a suspended tenant finishes.
  Schedule triggers check it before they evaluate an occurrence.
- Hold no transaction during a broker management call. Never log a tenant secret or
  return it after its first response. The one exception is the current broker URL, for
  an API key with `can_read_broker_credentials`.
- Store a broker password only encrypted, in the commit that makes its user current.
  Reading credentials never changes them and is refused while `change_pending` is true.
- Never reuse or rewrite a tenant's broker user. Every attempt creates a new one,
  because a failed management request can still take effect later.
- Registered versions are immutable. A run snapshots its exact version, schemas
  and policies at admission.
- A display name belongs to the logical definition and never enters a content hash. It is in
  the registration fingerprint only when supplied, and a replay never applies it again.
- Admission writes the run, nodes, tasks and outbox records in one transaction.
  `Idempotency-Key` replays return the original resource.
- Task execution is at least once. Fencing tokens reject superseded attempts.
- A run is `running` until every task is terminal. Suspended, retrying and
  blocked tasks keep it running. There is no run cancellation.
- `workflow_runs.finished_at` is immutable. Interval schedules depend on it.

Scheduling:

- Only workflows are scheduled. Keep scheduling decisions in `internal/schedule`,
  outside orchestration, execution and dispatch.
- Discovery results are hints. After locking the schedule, recheck both
  `next_run_at` and `retry_at` against PostgreSQL's clock. A failed attempt
  records backoff only if the state it attempted is still current.
- Creating the run and advancing the schedule commit in one transaction.
  `(schedule_id, scheduled_at)` is unique.
- Cron times are persisted UTC instants. An interval is measured from the last
  run's `finished_at`. Its `next_run_at` is null until reconciliation observes
  that completion, so null alone does not mean the run is still active.
- `starts_at` is inclusive, `ends_at` is exclusive and `expired` is terminal.
- A one-time schedule keeps `run_at` in every state and fires however late it is. It becomes
  `completed`, which is terminal, in the transaction that creates its run. A delay is resolved
  once, at creation. Stored creation fingerprints of every type must stay valid.
- Missed occurrences coalesce. Resuming never repays paused time.
- A failed workflow run never pauses its schedule. A permanent trigger failure
  does. Transient failures and admission limits defer.
- Replicas coordinate through row locks only. Keep no schedule state in memory.
- Deleting a schedule keeps its runs and their `schedule_id`.

## Making changes

- Keep changes within the request. Do not reformat, regenerate or refactor
  unrelated code, and justify new dependencies.
- Test timing and policy decisions as pure functions. Use real PostgreSQL for
  locking, uniqueness and rollback. Backdate rows instead of sleeping.
- Update `api/openapi.json` with any wire change. Integration helpers validate
  live responses against it.
- Record consequential choices in `docs/decisions` and keep `docs/` current.
- Report which checks ran and their results.

## Further reading

[Architecture](docs/architecture.md), [configuration](docs/configuration.md),
[operations](docs/operations.md), [decisions](docs/decisions/),
[schedules](api/schedules-v1.md), [workflow runs](api/workflow-runs-v1.md)
