# El Capitan Bruno collection

- **API** has one request or more for every operation in the
  [OpenAPI contract](../openapi.json), grouped by domain. The requests show each
  parameter and body member. Optional parameters are disabled.
- **Tests** has scenarios with assertions. **Default** needs only a tenant key.
  **Opt-in** covers operator, cross-tenant and worker behavior.

Use a disposable local service. Most rows stay, because the API can delete only
schedules.

## Setup

1. Start the engine from the repository root. See [configuration](../../docs/configuration.md)
   for its settings.

   ```sh
   make env infra-up migrate startup-check
   make serve
   ```

2. In another terminal, install the global SHA-256 definition and create local
   credentials.

   ```sh
   set -a; . ./.env; set +a
   go run ./cmd/el-capitan builtin install
   go run ./cmd/el-capitan operator-key create --name bruno
   go run ./cmd/el-capitan tenant create --name bruno --idempotency-key bruno \
     --initial-api-key-can-read-broker-credentials
   ```

   The commands print each secret once: `api_key` for the operator, and `api_key.key`
   and `broker_credentials.url` for the tenant and its workers. The last flag lets the
   tenant key send **Get broker credentials**. Without it the request returns 403.

3. Copy `api/bruno/.env.example` to `api/bruno/.env` and set `TENANT_API_KEY`, and
   `OPERATOR_API_KEY` for administration. Git ignores `.env`. Never use production
   credentials.
4. Open this directory in Bruno and select the **Local** environment.

With the full stack from `make env up` instead of step 1, run the commands of step 2 as
`docker compose exec el-capitan el-capitan builtin install` and so on. The API has the
same address. See [Start a worker](#start-a-worker) for the difference between the two.

## Send API requests

Start a domain with its **Register**, **Create** or **Submit** request. It stores the
returned ID in a runtime variable such as `lastTaskId`, and the folder variable `taskId`
points to it. To work on another resource, replace the value of the folder variable.
Runtime variables last until Bruno closes. A request that still has an unset variable
stops with its name and is not sent.

| Folder | Send first |
| --- | --- |
| Service, Tenant | Nothing |
| Task Definitions, Workflow Definitions | Their **Register** request |
| Tasks | **Submit task**, or **Register task definition** and **Submit private task** |
| Workers | **Register task definition**, **Submit private task** and a dispatch ID |
| Suspensions | **Suspend attempt** in Workers |
| Workflow Runs, Schedules | **Register workflow definition** |
| Administration | **Create tenant** |

### Retries and replays

API requests never generate names or keys. After an error or a lost response, send the
same request again. A replay returns 200 with the original resource instead of 201 or
202, and captures the same ID. The same `Idempotency-Key` with other content returns 409.
Change the key, and the name if there is one, for a new resource.

Two kinds of operation need more care after a lost response:

- **Create tenant** and **Rotate broker credentials** return secrets once. A replay of
  Create tenant has no credentials. Issue a new key and revoke the lost initial key. Read
  the broker credentials with a key that has `can_read_broker_credentials`, or rotate them. The revoke request defaults to the captured initial key ID; confirm its `keyId` explicitly. Issuing a replacement does not overwrite that ID.
- **Issue tenant API key**, **Rotate broker credentials** and every `PATCH` take no
  `Idempotency-Key`. Read the resource before you send them again.

### Dispatch IDs

A claim needs a dispatch ID, which the engine sends only through RabbitMQ.

1. Send **Submit private task** and then **Register worker**. The first entry of
   `subscriptions` has the `queue`.
2. Read the message without removing it.

   ```sh
   docker compose exec -T rabbitmq rabbitmq-queues peek '<queue>' 1
   ```

3. Set the `dispatchId` variable of the Workers folder to `message_id`.

**Resume suspension** returns the next dispatch ID, so a claim after it needs no lookup.
These requests acknowledge no messages. Remove the queue afterwards with
`docker compose exec rabbitmq rabbitmqctl delete_queue '<queue>'`.

### Destructive requests

Requests that end, delete, revoke, suspend, pause or resume execution have the `destructive` tag. You
can send them one by one. A folder or CLI run skips them unless `.env` has
`BRUNO_OPT_IN=true`. The individual suspension read is skipped in an unattended default run
if no suspension ID was supplied or captured, because suspension creation is opt-in.

## Run the tests

Choose **Recursive Run** on a scenario, or use the Bruno CLI from `api/bruno`:

```sh
bru run Tests/Default -r --env Local
bru run Tests/Opt-in -r --env Local
```

Scenarios are independent, so their order does not matter. The requests in one depend
on each other, so run the whole folder. Its first request generates new names and keys
and clears the values of an earlier run. Bruno has no folder scope for captured values,
so they are runtime variables with the scenario name as prefix.

| Default scenario | Covers |
| --- | --- |
| Smoke | Service endpoints, tenant, admission with a policy, worker subscriptions |
| Validation | Malformed, incomplete, unauthenticated and inaccessible requests |
| Idempotency | Replay and conflict of every keyed tenant operation, also after a definition is renamed |
| Pagination | Two pages of every tenant list with the returned cursor, except attempts and suspensions, which Worker Lifecycle covers |
| Definitions | Every definition member, exact versions, display name edits, runs, nodes and `HEAD` |
| Schedules | Cron and interval changes, pause, resume and deletion |
| One-time Schedules | Run times and delays, their replay and conflict, changes, pause and deletion |
| Failed Branch | A failed node and the skipped node that depends on it |

### Opt-in tests

Set `BRUNO_OPT_IN=true` in `.env`. Without it every opt-in request is skipped, which
proves nothing, so check the summary.

| Opt-in scenario | Needs | Covers |
| --- | --- | --- |
| Administration | `OPERATOR_API_KEY` and [automatic provisioning](../../docs/configuration.md#automatic-tenant-provisioning) | Tenant creation and its recovery, suspension, broker credential reads and rotation, keys, global definitions |
| Isolation | `SECOND_TENANT_API_KEY`, a key of another tenant | Resources of one tenant look missing to another |
| Workflow Execution | SHA-256 worker | A successful run with its nodes, tasks and attempts |
| Scheduled Execution | SHA-256 worker | Two runs of a two-second interval and the history after deletion |
| One-time Execution | SHA-256 worker | The only run of a two-second delay, its completed schedule and the history after deletion |
| Worker Lifecycle | `BROKER_API_URL`, `BROKER_API_USER` and `BROKER_API_PASSWORD` | Completion, retries, fencing, failures, checkpoints and suspensions |

Worker Lifecycle exercises HTTP claim and lifecycle operations and inspects dispatch IDs through the
RabbitMQ management API without acknowledging messages. The scenarios register private fixture
queues; unexpected task notifications fail the test, and a retry ignores the previous dispatch ID.
The real SDK integration tests cover broker acknowledgement. With `make infra-up` its port is `RABBITMQ_MANAGEMENT_PORT` in the
repository's `.env`, the user is `workflow` and the password is `RABBITMQ_PASSWORD`. The
`provisioner` user cannot read queues. `make up` does not publish this API.

To run the whole collection against a disposable stack with its own credentials and
worker, use `make test-bruno`. It needs Docker, Go, Node.js and jq.

### Start a worker

The engine's address and the worker's broker URL depend on how the stack runs.

With `make infra-up` and `make serve`, the broker is published on loopback. Run the
worker on the host:

```sh
WORKFLOW_API_KEY='<tenant-key>' BROKER_URL='<worker-broker-url>' WORKER_ID=bruno-sha256 \
  go run ./sdk/go/examples/sha256-worker
```

With `make up`, only the API is published. The worker broker URL has the address
`el-capitan-rabbitmq:5672`, which resolves only in containers on `dark-platform`, so run
the worker in one:

```sh
CGO_ENABLED=0 GOOS=linux go build -o /tmp/sha256-worker ./sdk/go/examples/sha256-worker
WORKFLOW_API_KEY='<tenant-key>' BROKER_URL='<worker-broker-url>' \
  docker run --rm --network dark-platform --volume /tmp/sha256-worker:/worker:ro \
  --env WORKFLOW_API_KEY --env BROKER_URL --env WORKER_ID=bruno-sha256 \
  --env WORKFLOW_SERVICE_URL=http://el-capitan:8080 \
  --env WORKFLOW_INSECURE_HTTP_ORIGIN=http://el-capitan:8080 \
  --entrypoint /worker el-capitan:dev
```

`make demo` runs its own stack and discards its credentials, so it replaces neither.

## Cleanup

Scenarios delete the schedules they create. If one stops early, list the schedules and
delete those whose name starts with `bruno-`. Deleting a schedule keeps its runs and
releases its creation key.

## Change the collection

Put a request for each operation in **API** and assertions in **Tests**. Give a variable
the narrowest scope that works: a request or folder variable before a runtime variable,
and `Local.yml` only for the address and the two main keys. Capture values in an
after-response script that checks the status. Compare secrets as booleans, because a
failed assertion prints its values.

`go test -run TestBruno .` checks the requests against the OpenAPI contract, variable
scopes, captures and script syntax. It is part of `make check`.
