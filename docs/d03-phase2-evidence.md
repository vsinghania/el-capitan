# D0.3 Phase 2 verification

This record uses the SDK paths and repository name at the time of verification.
See the [current distribution identities](decisions/0031-el-capitan-repository-identity.md).

The implementation branch starts at `ee4d61d3a9f23f7c4e5a996291ac66022b09eb9a`,
the D0.3 Phase 1 merge. The server and database contracts carry forward from
Phase 1. The TypeScript package is private and builds to ESM JavaScript and
declarations, with the public HTTP client implemented against the same engine
as the Go client.

## Public operation parity

| Capability | TypeScript | Go |
| --- | --- | --- |
| Task definitions | `task_definitions.register`, `list`, `listVersions`, `getVersion` | `RegisterTaskDefinition`, `ListTaskDefinitions`, `ListTaskDefinitionVersions`, `GetTaskDefinitionVersion` |
| Workflow definitions | `workflow_definitions.register`, `list`, `listVersions`, `getVersion` | `RegisterWorkflowDefinition`, `ListWorkflowDefinitions`, `ListWorkflowDefinitionVersions`, `GetWorkflowDefinitionVersion` |
| Standalone tasks | `tasks.submit`, `get`, `list`, `listAttempts` | `SubmitTask`, `GetTask`, `ListTasks`, `ListTaskAttempts` |
| Workflow runs | `workflow_runs.submit`, `get`, `list`, `listNodes`, `getNode` | `SubmitWorkflow`, `GetWorkflowRun`, `ListWorkflowRuns`, `ListWorkflowNodes`, `GetWorkflowNode` |
| Suspensions | `suspensions.list`, `get`, `resume`, `terminate` | `ListTaskSuspensions`, `GetTaskSuspension`, `ResumeTask`, `TerminateTaskSuspension` |

The root npm entry point exports `WorkflowClient`, its interface, the five
capability interfaces and their domain types, client and request options,
retry and logger types, `ExactJson`, `LosslessNumber`, and the SDK error
hierarchy. Registration and admission return named results with `created`.
Suspension transitions preserve the engine's status, suspension ID and
optional dispatch ID. TypeScript checks registered and inline modes before
sending a workflow submission.

## Modules and decisions

```text
worker-sdk/typescript/
  src/index.ts
  src/client/                  workflow client and composition
  src/{task_definition,workflow_definition,task,workflow_run,suspension}/
                               capability clients, interfaces and types/
  src/transport/               operation routing, Fetch and retry policy
  src/protocol/                generated wire models and schema metadata,
                               token codec and protocol conversion
  src/common/                  errors, configuration and exact JSON values
  tests/                       capability, architecture and retry coverage
  examples/                    runnable public-client example
worker-sdk/go/
  client.go                    public HTTP methods, snapshot and attempt execution
  client_retry.go              options, backoff and transient classification
  client_retry_test.go         parity and retry boundary tests
api/fixtures/http-retry-v1.json shared policy cases
test/integration/              tarball consumer and committed-response loss fixture
```

```text
Application -> WorkflowClient -> capability clients
                               -> operation adapter -> instance Fetch transport
                                                   -> generated OpenAPI metadata
                         Fetch -> validated JSON tokens -> public result
```

The Cortex reference commit `8fcf9ac3dc5722124c1a83405355f6424dba9f51` informed
the module layout, explicit interfaces, factory and constructor injection,
boundary validation, snake_case fields, descriptive method names, explicit
units and import-graph tests. The library takes an optional instance logger.
Both SDKs build independently, and TypeScript can install from the package
tarball with zero runtime dependencies.

The SDK generator emits the operation map, schema constraints and private
wire models from OpenAPI. The runtime mapper applies those constraints to
lossless numeric tokens, validates exact integer syntax and range, preserves
optional field presence, and accepts forward-compatible unmodeled response
fields without returning them. It tracks duplicate decoded keys, enforces
nesting and checks UTF-8. Fetch counts decoded response bytes and cancels
oversize streams. Application schema evaluation and business rules remain
server-owned. [Decisions 68–71](decisions/0027-public-clients-and-http-retries.md)

Both public clients default to two retries, 200 ms initial and 2 s maximum
backoff with full jitter, a 5 s attempt timeout and a 15 s total operation
timeout. They replay an operation snapshot and honor `Retry-After` within
the remaining time. Existing Go worker-specific timing and reconciliation
continue through `workerAPIClient`. A Go caller can inspect
`*workflow.RequestError` for ambiguity and attempt count and continue to
use `errors.As` for `*workflow.APIError`. TypeScript reports machine-readable
API status and code, transport failures, timeout, cancellation and protocol
violations through typed errors. [Go client options](../sdk/go/README.md#public-http-retries)
[TypeScript client options](../sdk/typescript/README.md#retries-and-errors)

## Local verification

Local verification used Go 1.27.4, Node.js 22.23.2, PostgreSQL 18.7 and
RabbitMQ 4.4.1. The integration suites scoped databases and queues to each
fixture and cleaned up their resources. The restart suites used separately
owned containers.

| Command | Result |
| --- | --- |
| `go fmt ./...` in the server and Go SDK modules | Unchanged after formatting. Integration-tagged source also passed `make fmt-check`. |
| `make check` | Server and Go SDK vet, unit tests and builds, TypeScript compilation and tests, and generated drift and license checks. |
| `make test-race` | Server and Go SDK unit suites with the race detector. |
| `go vet -tags=integration,reliability ./...` | Tagged integration source passed vet. |
| `make test-integration` | Live persistence, broker, HTTP, worker and independent Go consumer tests passed. |
| `make test-typescript-client-integration` | Packed, independently installed Node 22 consumer passed live mixed-SDK verification. |
| `make test-workflow-reliability` | Existing Phase 6 live suites passed. |
| `make test-workflow-fault-injection` | Existing process, broker, PostgreSQL and acknowledgement faults passed. The PostgreSQL COMMIT-loss test explicitly disables public retries for its first-response assertion and continues to verify retained-state reconciliation. |
| `make test-phase4-restart` | Retained retry state across PostgreSQL restart passed. |
| `make test-phase2-broker` | Tenant broker permissions and RabbitMQ restart passed. |
| `node --check worker-sdk/typescript/examples/client.mjs` | Example syntax passed. Live consumer scenarios exercise the corresponding public operations. |

The independent TypeScript test installed a tarball offline in a temporary
consumer, resolved ESM and declarations, compared the included Apache license,
and exercised the server with tenant credentials. It registered and inspected
task and workflow definitions, ran standalone tasks and registered and inline
workflows, and checked lists, runtime nodes, tenant isolation and global
access. It exercised maximum-sized task input and output, checkpoint,
suspension request and resume input, including values beyond JavaScript's
safe integer range. A replacement Go worker recovered a resumed task after
the first worker stopped, acknowledged its pending input and finished the
workflow. Termination of a separate suspension skipped the dependent node
and failed its run.

The HTTP proxy dropped committed responses for TypeScript task-definition
registration, task submission and suspension resume, and for Go workflow
definition registration, workflow admission and suspension termination. It
recorded identical URLs, bodies and correlation values for each SDK retry.
The tests checked exact resource identity across Go and TypeScript and counted
one definition version per registration, one standalone task and one logical
workflow run after replay. The resumed task retained two dispatch obligations
and one resumed transition. Termination retained the initial dispatch and one
terminated transition. The live test also recovered from an injected HTTP
503. Unit cases checked persistent failures, cancellation, deadlines,
redirects, certificate errors and authentication retry exclusion.

## Acceptance criteria

| IDs | Result and evidence |
| --- | --- |
| P2.1–P2.3 | Passed locally. SDK guidance, capability contracts, root composition and architecture test. |
| P2.4–P2.9 | Passed locally. All 21 operations exercised by contract tests. Live scenarios cover both definition registries, execution, inspection and interactions. |
| P2.10–P2.12 | Passed locally. Instance isolation, authentication, URL constraints, generated metadata and runtime response validation. |
| P2.13–P2.17 | Passed locally. Exact numeric and application JSON cases, strict JSON and limits, typed and redacted failures, and required consumer keys. |
| P2.18–P2.23 | Passed locally. Both client retry suites, request replay and cancellation tests, shared policy fixture, and existing worker tests. |
| P2.24–P2.27 | Passed locally. Packed TypeScript client and Go workers with PostgreSQL and RabbitMQ, cross-SDK replay and post-commit response loss. |
| P2.28–P2.29 | Passed locally. Installed Node consumer and existing independent Go consumer. |
| P2.30 | Passed locally. TypeScript AST import boundaries and existing Go architecture tests. |
| P2.31 | CI jobs updated. Local equivalents passed. Use the review PR's checks for remote evidence on its current head. |
| P2.32–P2.34 | Passed locally. Existing reliability suites, examples, documentation and this acceptance report. |

The runtime validates the SDK-facing subset of the generated contract.
Compatibility of arbitrary schemas, execution policy and workflow graphs
remains the engine's responsibility. The comprehensive Phase 6 fault suite is
a local milestone check and a [D0.4 release requirement](d01-d02-plan-history.md#d03-sdk-phases).

Review the mapping between documented and emitted numeric fields, the explicit
replay eligibility attached to mutations, and the HTTP-versus-worker deadline
boundaries. Remote CI is tracked separately from the local results above.
