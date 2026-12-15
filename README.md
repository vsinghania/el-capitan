# Workflow Engine

A Go service for durable, tenant-owned background tasks and workflow runs.
Clients register immutable contracts and submit work against exact versions. Consumer-owned Go workers
execute handlers while the engine manages attempts, leases, retries, recovery and DAG dependencies.

## Start a fresh development environment

Install Make, OpenSSL and Docker Compose 2.24 or later. Start PostgreSQL, RabbitMQ,
and the workflow-engine server together.

```sh
make env
docker compose up -d --build --wait
```

Compose applies migrations before starting the server. The API is available at
`http://127.0.0.1:8080`. Set `WORKFLOW_HTTP_PORT` if that port is in use.

The defaults use PostgreSQL 18.7 and RabbitMQ 4.4.1 on loopback ports
`54329` and `56729`. To run the server on your host, install Go 1.27 and run
`make env infra-up migrate` followed by `make serve`. For database compatibility
and upgrade steps, see [Configuration and initialization](docs/configuration.md).

`GET /healthz` checks process liveness. `GET /readyz` checks PostgreSQL.
Task and workflow admission continue during broker outages. The publisher retries from
the outbox and exposes its state in `workflow_publisher_ready` and
`workflow_pending_publications` on `/metrics`.

## Run the global SHA-256 task for two tenants

1. Load the local environment in an operator terminal and install the built-in
   definition. Create two tenants, then issue each tenant an API key using the
   IDs returned by the create commands.

   ```sh
   set -a
   . ./.env
   set +a
   go run ./cmd/workflow-engine builtin install
   go run ./cmd/workflow-engine tenant create --name demo-a
   go run ./cmd/workflow-engine tenant create --name demo-b
   go run ./cmd/workflow-engine api-key create --tenant-id '<tenant-a-id>' --name demo-worker
   go run ./cmd/workflow-engine api-key create --tenant-id '<tenant-b-id>' --name demo-worker
   ```

2. Create one untagged RabbitMQ user per tenant on the shared virtual host.
   Grant its namespace permissions using the tenant ID from step 1. Save the
   independent API key and broker URL for each worker. [Broker provisioning](api/administration-v1.md#provision-rabbitmq-workers)

3. In separate terminals, set `WORKFLOW_API_KEY` and `BROKER_URL` to that
   tenant's worker credentials, then run the same example for each tenant.
   Both processes can use the same worker ID.

   ```sh
   WORKER_ID=sha256-1 go run ./worker-sdk/go/examples/sha256-worker
   ```

4. Submit the following request with each tenant's API key. Using the same
   idempotency key in both tenants yields two distinct tasks. Both run on a
   queue named `workflow.v1.ready.<tenant_id>.<definition_version_id>`.

   ```sh
   curl -sS -i http://127.0.0.1:8080/v1/tasks \
     -H "Authorization: Bearer $WORKFLOW_API_KEY" \
     -H 'Content-Type: application/json' \
     -H 'Idempotency-Key: sha256-demo' \
     -d '{"definition":{"scope":"global","name":"data.sha256","version":1},"input":{"value":"hello"}}'
   ```

5. Inspect the returned `Location` and its `/attempts` subresource with the
   submitting tenant's key. Both tasks should succeed with the SHA-256
   digest of `hello`. Swapping tenant keys returns 404. The list endpoint
   shows the caller's own tasks. [Task API and Go client examples](api/tasks-v1.md)

The [sum worker example](worker-sdk/go/examples/sum-worker/README.md) demonstrates private
task definitions and exact version handlers. See the
[worker protocol](api/worker-v1.md) and [OpenAPI contract](api/openapi.json) for
transport details, or import the [Bruno collection](api/bruno/README.md).

## Register a workflow definition

After installing the global SHA-256 contract, run
`go run ./worker-sdk/go/examples/workflow-definitions` with a tenant `WORKFLOW_API_KEY`.
The example registers and inspects an immutable fan-out/fan-in graph.
[Workflow definition API](api/workflow-definitions-v1.md)

## Execute a workflow run

Run `go run ./worker-sdk/go/examples/workflow-runs` with a tenant API key and its worker's
broker credentials. The example executes a registered fan-out/fan-in workflow,
an anonymous workflow with a failed branch, and an anonymous workflow that
resumes after external clarification. Inspect the completed results or error
codes through the same Go SDK. [Workflow run example](worker-sdk/go/examples/workflow-runs/README.md)

The engine activates dependent tasks after every direct predecessor succeeds.
A failed branch skips its descendants and lets independent work finish.
PostgreSQL durably records orchestration and dispatch obligations, so each run
can continue after an engine restart or broker outage. Task status and run
status converge as terminal events are processed. [Workflow run API](api/workflow-runs-v1.md)

## Pause and resume a task

The [planning worker example](worker-sdk/go/examples/planning-worker/README.md) runs one task
through two external interactions and three different workers. It saves
application checkpoints and acknowledges resume input before proceeding.
[Task suspension API](api/tasks-v1.md#suspensions)

## Verify the engine

```sh
npm ci --prefix worker-sdk/typescript
make check
make test-race
make test-integration
make test-phase4-restart
make test-phase2-broker
make test-workflow-reliability
make test-workflow-fault-injection
make benchmark-workflow
```

The Phase 6 end-to-end tests live in [test/integration](test/integration).
Command-level tests with in-process fixtures live in
[cmd/workflow-engine](cmd/workflow-engine).

Integration tests create generated PostgreSQL schemas and RabbitMQ queues. The
restart targets each start their own disposable container and restart only that
instance. `TEST_DATABASE_URL` and `TEST_BROKER_URL` can select other dependencies.
[D0.3 Phase 1 verification](docs/d03-phase1-evidence.md)

The server is the root Go module. Import the client and worker as
`workflow "github.com/vsinghania/workflow-engine/worker-sdk/go"`.
The Go SDK module requires Go 1.27.0. The private `workflow-engine-worker`
package exposes the TypeScript HTTP client and worker for Node.js 22 or newer. Both
public clients retry eligible HTTP failures with the consumer's original
idempotency key. Go and TypeScript workers consume the same durable execution
protocol. [Phase 2 verification](docs/d03-phase2-evidence.md)
[Phase 3 verification](docs/d03-phase3-evidence.md)

- [Go SDK usage and examples](worker-sdk/go/README.md)
- [TypeScript SDK usage and examples](worker-sdk/typescript/README.md)
- [Protocol generation and CI](docs/sdk-development.md)
- [Architecture](docs/architecture.md) and [roadmap](docs/plan.md)

The project uses [Apache License 2.0](LICENSE).

The [Phase 6 verification report](docs/reliability.md) covers retained-state
recovery and the verification limits. The
[operations guide](docs/operations.md) links metrics to failure modes.
