# El Capitan Bruno collection

Requests for every operation in the [OpenAPI contract](../openapi.json), with
tests. Use a disposable local service. The requests create durable rows.

## Setup

1. Start the server from the repository root. The
   [configuration guide](../../docs/configuration.md) covers settings and
   [schema upgrades](../../docs/configuration.md#upgrade-to-schema-16).

   ```sh
   make env infra-up migrate startup-check
   make serve
   ```

2. In another terminal, install the global SHA-256 definition and create local
   credentials. `tenant create` prints `api_key.key` and the worker's
   `broker_credentials.url` once, and `operator-key create` prints `api_key` once.

   ```sh
   set -a; . ./.env; set +a
   go run ./cmd/el-capitan builtin install
   go run ./cmd/el-capitan operator-key create --name bruno
   go run ./cmd/el-capitan tenant create --name bruno --idempotency-key bruno
   ```

   With the full stack from `make env up` instead of step 1, run them as
   `docker compose exec workflow-engine el-capitan builtin install` and so on. Its
   API has the same address. The worker broker URL then works only for containers on
   `dark-platform`.

3. Open this directory in Bruno, select **Local** and set `tenantApiKey` and
   `operatorApiKey`. They are secret variables, so Bruno keeps their values out
   of `Local.yml`. Set `secondTenantApiKey` to a key of another local tenant to
   include the schedule isolation check. Never use production credentials.

`make demo` runs its own stack and discards its credentials and workers, so it
does not replace these steps.

To see tasks finish, start the SHA-256 worker with the same tenant key and
broker URL.

```sh
WORKFLOW_API_KEY='<tenant-key>' BROKER_URL='<worker-broker-url>' WORKER_ID=bruno-sha256 \
  go run ./sdk/go/examples/sha256-worker
```

## Smoke sequence

Run these folders in order. They pass with or without a worker.
Bruno uses each folder's and request's `info.seq` metadata for ordering.

| Folder | Needs | Covers |
| --- | --- | --- |
| Service | None | Liveness, readiness and metrics |
| Tasks | Tenant key, SHA-256 definition | Submission, replay, conflict, inspection, attempt and overall timeouts |
| Validation | Same | Malformed and inaccessible submissions |
| Task Definitions | Tenant key | Registration, replay, conflict, pages and exact versions |
| Administration | Operator key, RabbitMQ management | Provisioning and replay, suspension, broker rotation, temporary keys, global definitions and revocation |
| Workers | Tenant key, SHA-256 definition | Subscriptions and the claim authentication boundary |
| Workflow Definitions | Same | Registration and discovery |
| Workflow Runs | Workflow Definitions | Registered and inline runs, nodes and a failed branch |
| Schedules | Workflow Definitions | Cron and interval lifecycle, pages and validation |

Choose **Run** for a folder, not **Recursive Run**, to leave out the opt-in
folders inside Workers and Schedules. With the Bruno CLI, run this from `api/bruno`:

```sh
bru run 'Service' 'Tasks' 'Validation' 'Task Definitions' \
  'Administration' 'Workers' 'Workflow Definitions' \
  'Workflow Runs' 'Schedules' --env Local \
  --env-var tenantApiKey="$TENANT_KEY" --env-var operatorApiKey="$OPERATOR_KEY"
```

The first request of each sequence generates new names and idempotency keys.
Replay and conflict requests reuse them, so run a folder from the start.
Generated IDs and the temporary tenant key are runtime variables. They last for
one CLI run or until Bruno closes. `workflowName` from **Register workflow**
is shared with Workflow Runs and Schedules.

**Inspect run** and **Inspect failed branch** accept a run that is still in
progress. Send them again to see the final state.

## Scheduled execution (opt-in)

**Schedules / Scheduled Execution** needs the SHA-256 worker and
**Register workflow**. It creates a two-second interval schedule, polls for at
most 20 seconds until it has two runs, deletes the schedule and reads the
history that remains. [Schedule contract](../schedules-v1.md)

```sh
bru run 'Workflow Definitions/Register workflow.yml' \
  'Schedules/Scheduled Execution' --env Local --env-var tenantApiKey="$TENANT_KEY"
```

## Manual worker scenarios (opt-in)

These requests act as the worker. A claim needs a dispatch ID, which the engine
sends only through RabbitMQ.

1. Run **Workers / Manual Setup**. It registers a new private definition
   that no worker serves and submits one task. The console shows the queue, the
   task ID and the definition version ID.
2. Read the dispatch ID from the queue. Peeking leaves the message in place.

   ```sh
   docker compose exec -T rabbitmq rabbitmq-queues peek '<queue>' 1
   ```

   Copy `message_id` to `dispatchId` in the **Local** environment.
3. Run one scenario. Repeat from step 1 before the next one.

| Scenario | Covers |
| --- | --- |
| Workers / Manual Completion | Claim, replay, heartbeat, rejected result, completion and stale ownership |
| Suspensions | Checkpoint, suspend, resume, a second attempt, a second suspension and its termination |

A lease lasts 30 seconds by default. Run the folder as a whole, or raise
`EXECUTION_LEASE` on the server to step through it. After a lease expires the
task gets another dispatch. Start again from Manual Setup.

A claim returns 204 without a body when the dispatch is obsolete, inaccessible
or claimed by another request. [Worker protocol](../worker-v1.md)

**Suspend attempt** returns 200 for a suspension ID and also for a committed
rejection such as `suspension_budget_exhausted`. The tests tell them apart.
**Resume suspension** waits three seconds so that **Claim resumed task** can
check that suspended time left the overall task budget unchanged, as it does
from schema 13. A suspension's own `timeout_ms` is a separate limit.

The CLI keeps runtime variables for one run only, so pass the printed values:

```sh
bru run 'Suspensions' --env Local --env-var tenantApiKey="$TENANT_KEY" \
  --env-var dispatchId='<message-id>' --env-var manualTaskId='<task-id>' \
  --env-var manualDefinitionVersionId='<version-id>'
```

## Cleanup

Complete schedule sequences delete the schedules they create. If one stops
early, list the schedules and delete any whose name starts with `bruno-`.
Deleting a schedule keeps its runs and releases its creation key.

Manual scenarios acknowledge no broker messages, so each setup leaves a queue
with one obsolete notification. Remove it with
`docker compose exec rabbitmq rabbitmqctl delete_queue '<queue>'`.

Tasks, runs, definitions and tenants stay. There is no API to delete them.

`go test -run TestBrunoCollection .` checks the requests against the OpenAPI
operations and is part of `make check`.
