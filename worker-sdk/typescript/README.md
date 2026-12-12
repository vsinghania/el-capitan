# Workflow Engine TypeScript client

`workflow-engine-worker` is a private ESM package for Node.js 22 and later.
It exposes the engine's authenticated HTTP client. Run task handlers with the
[Go worker SDK](../go/README.md).

```typescript
import { ExactJson, LosslessNumber, WorkflowClient } from 'workflow-engine-worker';

const client = WorkflowClient.create({
  endpoint: 'https://workflow.example.com',
  api_key: process.env.WORKFLOW_API_KEY!,
  retry: { max_retries: 2 }
});

const { task, created } = await client.tasks.submit({
  idempotency_key: 'sum:order-123',
  definition: { name: 'demo.sum', version: 1n },
  input: { numbers: [LosslessNumber.create('9007199254740993'), 2] }
}, { signal: AbortSignal.timeout(3000) });

console.log(ExactJson.stringify({ task, created }));
```

Each client owns its endpoint and tenant credentials. Creation is synchronous.
Use HTTPS unless the endpoint is loopback. List operations return a bounded
page and the corresponding `next_after_*` field when another page is
available. Pass the cursor and the original filters to advance.

| Capability | Methods |
| --- | --- |
| `task_definitions` | `register`, `list`, `listVersions`, `getVersion` |
| `workflow_definitions` | `register`, `list`, `listVersions`, `getVersion` |
| `tasks` | `submit`, `get`, `list`, `listAttempts` |
| `workflow_runs` | `submit`, `get`, `list`, `listNodes`, `getNode` |
| `suspensions` | `list`, `get`, `resume`, `terminate` |

Task definitions register in the authenticated tenant's scope. Use
`scope: 'global'` for discovery and exact references to operator-installed
definitions. Workflow submission takes either an exact `definition` reference
or an `inline_definition` and requires an `input` value.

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

Reads and durably replayable mutations retry transient failures. Mutations
require the consumer's original idempotency key. Retain the request and key if
the logical operation must survive a process restart. An exhausted HTTP
request can leave a committed mutation, and `diagnostics.outcome_unknown`
reports that possibility. Engine task retry policy governs durable execution
attempts separately.

`APIError` exposes the HTTP status and a validated engine code when
available. `TransportError` includes connection failures plus the
`RequestTimeoutError` and `RequestCancelledError` subclasses. The package also
exports `ConfigurationError`, `RequestValidationError`, `ProtocolError` and
their common base `WorkflowSdkError`. HTTP failures expose attempt counts in
`diagnostics.attempts`. A consumer can provide a `logger.debug(fields, event)`
implementation to observe retry status, attempt count and delay.

## Run the examples

Provision a tenant and its RabbitMQ credentials. From the repository root,
set `WORKFLOW_API_KEY`, `BROKER_URL`, and a stable `WORKFLOW_EXAMPLE_ID`.
Optionally set `WORKFLOW_SERVICE_URL` to override the local engine address.

```sh
npm ci --prefix worker-sdk/typescript
npm run build --prefix worker-sdk/typescript
node worker-sdk/typescript/examples/client.mjs register
WORKER_ID=sum-example go run ./worker-sdk/go/examples/sum-worker
```

While the sum worker is running, execute the standalone, registered and
anonymous workflow examples in a second terminal with the same client
environment.

```sh
node worker-sdk/typescript/examples/client.mjs run
```

For a waiting task that accepts a Boolean resume value, supply its exact
suspension ID. The Go handler needs to consume and acknowledge the resume.

```sh
node worker-sdk/typescript/examples/client.mjs resume TASK_ID SUSPENSION_ID true
```

Run `npm test --prefix worker-sdk/typescript` for protocol and client tests or
`make test-typescript-client-integration` for the tarball-installed consumer
against PostgreSQL and RabbitMQ. [SDK development](../../docs/sdk-development.md)

[Apache License 2.0](LICENSE)
