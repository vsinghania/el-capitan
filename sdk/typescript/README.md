# El Capitan TypeScript SDK

`el-capitan-sdk` is an ESM package for Node.js 22 and later.
It exposes the engine's authenticated HTTP client and RabbitMQ worker. A
consumer can use each independently, alongside workers using the
[Go worker SDK](../go/README.md).

## Installation

The package is distributed as a GitHub release tarball and is not on the npm
registry. After the 0.9.0 release is published, install it with:

```sh
npm install https://github.com/vsinghania/el-capitan/releases/download/typescript-sdk-v0.9.0/el-capitan-sdk-0.9.0.tgz
```

Release 0.4.0 renamed the worker's `concurrency` option and needs a longer
RabbitMQ acknowledgement timeout. When upgrading from an earlier release, follow
the [upgrade steps](../../docs/operations.md#upgrade-workers-to-per-subscription-capacity).

Release 0.7.0 renamed the client, worker and base error, and handlers became
objects. See the [migration guide](../../docs/sdk-0.7-migration.md).

To build from a checkout instead, run `npm ci`, `npm run build` and `npm pack` in
this package directory.

Commit the lockfile and use `npm ci` to verify package integrity on subsequent
installs.

## HTTP client

Use a tenant API key, the engine's HTTPS endpoint for remote use, and
consumer-owned idempotency keys. The [complete client example](examples/client.mjs)
registers task versions and a workflow version, submits tasks and registered
or inline runs, and reads terminal results. The smallest task submission looks
like this:

```typescript
import { ElCapitanClient, ExactJson, LosslessNumber } from 'el-capitan-sdk';

const client = ElCapitanClient.create({
  endpoint: 'https://workflow.example.com',
  api_key: process.env.WORKFLOW_API_KEY!,
  retry: { max_retries: 2 }
});

const { task, created } = await client.tasks.submit({
  idempotency_key: 'sum:order-123',
  definition: { name: 'demo.sum', version: 1n },
  execution_policy: { task_timeout_ms: 90000 },
  input: { numbers: [LosslessNumber.create('9007199254740993'), 2] }
}, { signal: AbortSignal.timeout(3000) });

console.log(ExactJson.stringify({ task, created }));
```

The optional [task timeout](../../api/tasks-v1.md#overall-task-timeout) covers
queueing, execution, recovery and retry backoff from first eligibility.
The schema 13 engine pauses this budget during durable suspension. Schema 12
counts suspension time. SDK 0.2.0 and later support the field on either engine.
Omit the field for older engines. The v0.1.0 client
can read legacy tasks but rejects the new `task_timeout` failure code. The
worker uses the existing assignment deadline.

Each client owns its endpoint and tenant credentials. Creation is synchronous.
Use HTTPS unless the endpoint is loopback. List operations return a bounded
page and the corresponding `next_after_*` field when another page is
available. Pass the cursor and the original filters to advance.

Containers on one machine can reach the engine by name over a private network.
To use plain HTTP there, set `insecure_http_origin` on the client and the worker
to the exact origin of the endpoint:

```typescript
const client = ElCapitanClient.create({
  endpoint: 'http://el-capitan:8080',
  insecure_http_origin: 'http://el-capitan:8080',
  api_key: process.env.WORKFLOW_API_KEY!
});
```

The API key is then sent unencrypted, so never set it for a remote engine. Other
hosts and ports still require HTTPS. The option is unset by default and does not
affect the broker URL.

| Capability | Methods |
| --- | --- |
| `task_definitions` | `register`, `update`, `list`, `listVersions`, `getVersion` |
| `workflow_definitions` | `register`, `update`, `list`, `listVersions`, `getVersion` |
| `tasks` | `submit`, `get`, `list`, `listAttempts` |
| `workflow_runs` | `submit`, `get`, `list`, `listNodes`, `getNode` |
| `suspensions` | `list`, `get`, `resume`, `terminate` |
| `schedules` | `create`, `get`, `list`, `update`, `pause`, `resume`, `delete` |
| `tenants` | `current`, the ID and status of the tenant that owns the API key; `getBrokerCredentials`, its current broker URL, for a key with `can_read_broker_credentials` |

Task definitions register in the authenticated tenant's scope. Use
`scope: 'global'` for discovery and exact references to operator-installed
definitions. Workflow submission takes either an exact `definition` reference
or an `inline_definition` and requires an `input` value.

## Display names

A task or workflow definition can have an optional
[display name](../../api/task-definitions-v1.md#display-names). It needs an engine with
schema 18. Pass `display_name` to `register`, or change it later without a new version:

```typescript
await client.workflow_definitions.update('reports.daily', { display_name: 'Daily report' });
```

`null` removes it, and omitting it in a registration keeps the current one. `display_name`
in responses is the current name, also for older versions and replays, and is absent when
none is set. A tenant cannot change a global definition. Adding a display name to a
registration that was already sent with the same key is a conflict, so use `update`.

## Schedules

A [schedule](../../api/schedules-v1.md) starts a registered workflow on a cron
expression, on a fixed delay or once. It requires an engine with schema 14 or later,
or schema 19 for one-time schedules.

```typescript
const { schedule, created } = await client.schedules.create({
  idempotency_key: 'daily-report-schedule',
  name: 'daily-report',
  definition: { name: 'reports.daily' },
  type: 'cron',
  cron_expression: '0 9 * * *',
  timezone: 'Asia/Kolkata',
  input: {}
});

await client.schedules.update(schedule.id, {
  cron_expression: '0 10 * * *',
  ends_at: null
});
```

Omit `definition.version` to select the latest workflow version for each run.
`interval` and `initial_delay` are Go-style duration strings in whole
milliseconds, such as `30m`. A replayed key returns `created: false` with the
schedule's current state. Deleting a schedule releases its key, so the same
request then creates another schedule.

A one-time schedule needs either `run_at` or `delay`:

```typescript
const { schedule: once } = await client.schedules.create({
  idempotency_key: 'one-off-report-schedule',
  name: 'one-off-report',
  definition: { name: 'reports.daily' },
  type: 'once',
  delay: '30m',
  input: {}
});
```

The engine resolves `delay` with its own clock and returns `run_at`, which `update` can
move. The status becomes `completed` when the run is created. Follow the run itself with
`last_run_id`. SDK 0.8.0 and earlier reject responses that contain a one-time schedule,
including a whole `list` page, so upgrade those clients first.

`update` sends only the properties you supply. `null` removes `starts_at` or
`ends_at`, and stores a JSON null for `input`. `list` returns summaries without
the input. List a schedule's runs with `workflow_runs.list({ schedule_id })`.
Rejections are `APIError` values with a `code` such as `schedule_expired`,
`schedule_completed` or `invalid_workflow_input`.

## Validation

The SDK validates configuration, request options, safe paths and headers,
serializable JSON, numeric precision and payload size and nesting. Local
encoding failures surface as `RequestValidationError` before an HTTP request.
The engine
validates task definition constraints, execution policy ranges, workflow
topology and payloads against registered schemas. Safely serializable data
that violates those business rules reaches the engine and can return
`APIError` where earlier SDK versions returned `RequestValidationError`.

Each capability method prepares its own request and decodes the corresponding
response. The worker uses typed operations for registration and ownership
changes, with strict acknowledgement checks and immutable request bytes for
reconciliation. Tests check both clients and the broker adapter against the
canonical API and notification specifications.

## Numeric values

Versions, numeric version cursors, fencing tokens and checkpoint revisions
use `bigint`. Counts and bounded durations use `number`. Timestamps remain
RFC 3339 strings. Omitted properties remain absent and explicit JSON null
remains `null`.

Payloads accept ordinary JSON values and `LosslessNumber.create(token)`.
Unsafe native integers and non-finite numbers are rejected. On receipt, a
numeric token converts to a native number when its decimal value equals the
value of the number's shortest decimal representation and the number is
either nonintegral or a safe integer. Other tokens become `LosslessNumber`
with their original `source`. Use an explicit lossless value when sending a
specific lexical token. Precision lost to JavaScript arithmetic before an
SDK call is already lost. `ExactJson.stringify(value)` serializes public
models and payloads with their exact JSON numeric values.

## Retries and errors

The SDK attempts an eligible request up to three times by default. Full-jitter
backoff starts at 200 ms and is capped at 2 seconds. Each attempt has a
5-second limit within a 15-second overall operation budget. Valid
`Retry-After` values extend the retry delay when the budget permits. Set
`retry.max_retries` to zero to use one attempt. You can tune the client
timeouts, pass an earlier `timeout_ms` per operation, or pass an `AbortSignal`
that also cancels retry delays.

Reads and durably replayable mutations retry transient failures. Keyed mutations
require the consumer's original idempotency key. Retain the request and key if
the logical operation must survive a process restart. An exhausted HTTP
request can leave a committed mutation, and `diagnostics.outcome_unknown`
reports that possibility. Engine task retry policy governs durable execution
attempts separately.

`task_definitions.update` and `workflow_definitions.update` are never retried, because a
repeat can overwrite a newer display name.

`schedules.create`, `update`, `pause` and `resume` are never retried. A repeat
can recreate a schedule that another client deleted, restart an interval or
undo a concurrent change. When `outcome_unknown` is set, check the current state
with `schedules.get` or `list`, then decide whether to send another change. The
new call is a separate operation, not a replay of the first.

`schedules.delete` is retried because IDs are not reused. If the first deletion
committed, the retry fails with HTTP 404 and `outcome_unknown` set, and the
schedule no longer exists.

The internal `PublicApiClient` and `WorkerApiClient` share a single-attempt
Fetch transport. Public calls use an `OperationBudget` for request preparation,
response handling and eligible retries. Worker calls reconcile within each
operation's replay and ownership limits. The shared `Clock` supplies monotonic
time for deadlines and wall time for public `Retry-After` dates.

The attempt deadline covers response reads and decoding for both success and
error responses. Late responses take the timeout path. Replay eligibility
and the operation budget still govern whether another attempt can run.

`APIError` exposes the HTTP status and a validated engine code when
available. `TransportError` includes connection failures plus the
`RequestTimeoutError` and `RequestCancelledError` subclasses. The package also
exports `ConfigurationError`, `RequestValidationError`, `ProtocolError` and
their common base `ElCapitanSdkError`. HTTP failures expose attempt counts in
`diagnostics.attempts`. A consumer can provide a `logger.debug(fields, event)`
implementation to observe retry status, attempt count and delay.

## Run the examples

Provision a tenant and its RabbitMQ credentials. From the repository root,
set `WORKFLOW_API_KEY`, `BROKER_URL`, and a stable `WORKFLOW_EXAMPLE_ID`.
Optionally set `WORKFLOW_SERVICE_URL` to override the local engine address.

```sh
npm ci --prefix sdk/typescript
npm run build --prefix sdk/typescript
node sdk/typescript/examples/client.mjs register
WORKER_ID=sum-example go run ./sdk/go/examples/sum-worker
```

While the sum worker is running, execute the standalone, registered and
anonymous workflow examples in a second terminal with the same client
environment.

```sh
node sdk/typescript/examples/client.mjs run
```

For a waiting task that accepts a Boolean resume value, supply its exact
suspension ID. The Go handler needs to consume and acknowledge the resume.

```sh
node sdk/typescript/examples/client.mjs resume TASK_ID SUSPENSION_ID true
```

Run `npm test --prefix sdk/typescript` for protocol and client tests or
`make test-typescript-client-integration` for the tarball-installed consumer
against PostgreSQL and RabbitMQ. [SDK development](../../docs/sdk-development.md)

## Run a TypeScript worker

Register a task definition with the engine, provision the tenant's RabbitMQ
credentials, then configure a handler for the exact scope, name and version.
A worker takes its broker URL from its configuration. It can also be the
`broker_credentials.url` that `client.tenants.getBrokerCredentials()` returns.

```typescript
import { ElCapitanWorker, WorkerOutcome } from 'el-capitan-sdk';
import type { DefinitionReference, HandlerOutcome, TaskHandler, WorkerTask } from 'el-capitan-sdk';

class EchoHandler implements TaskHandler {
  readonly definition: DefinitionReference = { name: 'example.echo', version: 1n };

  async execute(task: WorkerTask, signal: AbortSignal): Promise<HandlerOutcome> {
    signal.throwIfAborted();
    await task.checkpoint({ state: { received: true } }, signal);
    return WorkerOutcome.success(task.input);
  }
}

const worker = ElCapitanWorker.create({
  endpoint: 'https://workflow.example.com',
  api_key: process.env.WORKFLOW_API_KEY!,
  broker_url: process.env.BROKER_URL!,
  worker_id: 'processor-1',
  concurrency_per_subscription: 4,
  handlers: [new EchoHandler()]
});

const shutdown = new AbortController();
process.once('SIGTERM', () => shutdown.abort());
await worker.run(shutdown.signal);
```

A handler implements `TaskHandler` for one exact definition version. The scope defaults
to `tenant`. With the optional `expected_content_hash`, the worker does not start
unless the registered contract matches. `execute` can be synchronous or asynchronous.
Pass dependencies to the handler's constructor. To serve two versions of a contract,
register two instances, for example with the definition as a constructor argument. The
worker does not create definitions.

The worker reads the definition and hash once, in `create`, and calls `execute` on the
instance you passed, so `this` and private fields work. Calls on one instance can
overlap when `concurrency_per_subscription` is above one. Keep the state of a single
task in local variables.

Each worker authenticates as one tenant and can run once. Choose a worker ID
unique among that tenant's live workers.

Each handler's subscription has `concurrency_per_subscription` execution slots,
one by default. A worker accepts up to 32 handlers, and handlers multiplied by
that value cannot exceed 64. Idle slots are not shared between subscriptions.
AMQP prefetch equals the slot count, and the SDK acknowledges a notification
only after the assignment ends. While every slot is busy, further notifications
stay in RabbitMQ for other workers.

A ready consumer can start processing while other subscriptions are opening. If
setup fails, RabbitMQ requeues unacknowledged deliveries from the closed session
and the pools drop their pending ones. Reconnect preserves the pools, in-flight
claim reconciliation and valid HTTP ownership. The new session can deliver up to
one prefetch window behind assignments that are still running. Those deliveries
wait unclaimed for a free slot.

Raise the broker's acknowledgement timeout before running long tasks. The
RabbitMQ default is 30 minutes. [Acknowledgement timeout](../../docs/operations.md#rabbitmq-acknowledgement-timeout)

`concurrency_per_subscription` replaces `concurrency`, which was shared by all
handlers. `ElCapitanWorker.create` rejects the old option. A worker with one
handler keeps the same value. With several handlers, choose a value whose
product is the total you want.

Return `WorkerOutcome.success(value)` or `WorkerOutcome.suspend(options)`.
Ordinary exceptions map to retryable handler failure. Throw
`PermanentTaskError` to signal a terminal failure. The engine owns execution
retries and validates the pinned result schema. The SDK sends stable failure
codes and keeps handler exception details local.

Call `task.checkpoint({ state }, signal)` to persist an attempt-owned snapshot.
Checkpoint writes serialize and advance the confirmed revision on acknowledgement.
`CheckpointRejectedError` leaves the revision usable.
`CheckpointUncertainError` prevents another checkpoint or suspension while
allowing ordinary completion under valid ownership. `CheckpointClosedError`
applies after the handler or attempt ends. Claim-time task fields remain
snapshots. A resumed handler receives its persisted checkpoint and
`pending_resume`, including explicit null. Set `consume_resume_input: true`
on a checkpoint or subsequent suspension after applying the input. Use
external-effect idempotency or fencing if processing the same resume input
again could repeat an effect.

Worker HTTP uses operation-specific replay and cancellation. Claims, completion
and suspension have 15-second windows, checkpoints have a 5-second window
plus up to 5 seconds of exact reconciliation while owned, and individual
HTTP requests have a 5-second timeout. Fresh lease estimates are anchored to
the successful request's monotonic send time. The engine is authoritative for
ownership and fencing.

On caller cancellation, the SDK stops claims and broker reconnection, returns
unclaimed deliveries and drains active assignments, which acknowledge on their
original channel. The default drain is
5 seconds and can be configured with `shutdown_drain_ms`. Authentication
rejection aborts active work and rejects `run()` with
`WorkerAuthenticationError`. Start a new instance after replacing credentials.

Lease timers and handlers share the Node.js event loop. Use asynchronous I/O
and consumer-owned worker threads or subprocesses for CPU-intensive work.
Cancellation is cooperative. An expired attempt retains its slot until the
handler exits or final shutdown detaches it. Protect external side effects
with idempotency because the engine can recover an attempt in another worker.

The runnable worker example covers handlers with injected dependencies, two versions of
one contract, failure classification, checkpointing, suspension, and the pinned SHA-256 handler.
Provision the tenant and set `WORKFLOW_API_KEY`, `BROKER_URL`, and optionally
`WORKFLOW_SERVICE_URL` and `WORKER_ID`.

```sh
npm run build --prefix sdk/typescript
node sdk/typescript/examples/worker.mjs register
node sdk/typescript/examples/worker.mjs run
```

Submit `example.process` version 1 with `{"mode":"checkpoint"}`,
`{"mode":"retry"}`, `{"mode":"reject"}`, or `{"mode":"approve"}`. Resume the
approval with the exact suspension ID through the [client example](#run-the-examples).
For the operator-installed global `data.sha256` v1 definition, run
`node sdk/typescript/examples/worker.mjs sha256` and submit
`{"value":"hello"}` against that global definition.

`make test-typescript-worker-integration` installs the npm tarball in an
independent consumer and exercises restricted RabbitMQ credentials,
interoperability and recovery. [Phase 3 evidence](../../docs/d03-phase3-evidence.md)

[Apache License 2.0](LICENSE)
