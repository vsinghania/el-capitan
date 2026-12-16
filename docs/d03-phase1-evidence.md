# D0.3 Phase 1 verification

This record uses the SDK paths and repository name at the time of verification.
See the [current distribution identities](decisions/0031-el-capitan-repository-identity.md).

Phase 1 incorporates the D0.2 Phase 6 merge
`a295f7f1bf9f819213d5dfd067eb30cf6782b07f`. The shared integration harness
uses the public SDK and verifies live responses against OpenAPI. Formatting
includes `test/integration`, and the Phase 6 CI, fault-injection and benchmark
targets are included.

## What changed

- The root Go module builds the server. The Go SDK, standard handlers, unit
  tests and examples live under `worker-sdk/go/`. The intentional SDK
  import change is `github.com/vsinghania/workflow-engine/worker-sdk/go`.
  Public Go package names, method signatures and handler interfaces were
  preserved. The server's admin CLI owns its request and response types and the
  built-in definition it installs.
- The SDK owns its RabbitMQ connection and topology declarations, opaque
  identity generation, bounded JSON handling and protocol-level definition
  reference validation. The production Go SDK uses the standard library and
  RabbitMQ client. Test-only JSON Schema validation remains in the SDK's test
  graph. The server links its own persistence, HTTP and broker adapters. Only
  tagged server integration tests consume the SDK through `go.work`.
- `api/openapi.json` covers definition, task, workflow run, interaction and
  worker HTTP operations. `api/schemas/task-ready-v1.json` defines AMQP
  notifications and topology. Shared fixtures cover worker operations, JSON
  null and field presence, errors, boundary integers and terminal workflow
  output.
- The generator produces private Go request and response types for SDK-facing
  HTTP and AMQP, plus TypeScript models and shared routing constants.
  Handwritten Go mappings preserve public SDK values, including optional
  fields, opaque JSON and exact integers. The client retains routing, headers
  and query handling. The TypeScript foundation supplies strict ESM models
  and a lossless numeric codec. The TypeScript client and worker belong to
  later phases.
- The built-in contract integration test compares the installed global SHA-256
  definition with the SDK manifest and handler registration. It checks the
  original v1 hash, identity, policy and canonical schemas.
- The server and SDKs carry Apache License 2.0. The npm package remains
  private. Its pack dry run included the license, compiled JavaScript and
  declarations. [Architecture decision](decisions/0026-sdk-modules-and-protocol.md)
  [Commands and generator mappings](sdk-development.md)

## Local evidence

| Check | Outcome |
| --- | --- |
| `go fmt ./...` for each module and `make check` | Passed with Go 1.27.4 and Node.js 22.23.2. Independent Go vet, unit tests and builds, TypeScript type checking and fixtures, and generated file checks passed. |
| `make test-race` | Passed in both Go modules with workspace resolution disabled. |
| `go vet -tags=integration,reliability ./...` | Passed using workspace resolution for test imports. |
| `make test-integration` | Passed against dedicated PostgreSQL 18.7 and RabbitMQ 4.4.1 services, including live HTTP schema checks and the isolated SDK examples. |
| `make test-phase4-restart test-phase2-broker` | Passed. Existing tests exercised PostgreSQL restart recovery and compatible topology with restricted RabbitMQ credentials. |
| `make test-workflow-reliability` | Passed. The race-enabled suite exercised Phase 6 subprocesses, tenant boundaries, payload limits and composite execution with the extracted Go SDK. |
| `make test-workflow-fault-injection` | Passed. Covered engine restart after suspension and resume commits, broker restart during resume, lost AMQP confirmation, and a lost PostgreSQL commit reply. |
| `make benchmark-workflow` | Passed. All five workloads drained in the local 30.15-second run. Observed throughput ranged from 89.6 tasks/s for the 100-node run to 185.0 tasks/s for standalone tasks, with zero dispatch reconciliations or orchestration retries. |
| Independent Go consumers | Passed, including a focused run started with an empty `GOMODCACHE`. The workflow-runs and planning-worker binaries built in temporary modules with `GOWORK=off`, had no server module in their dependency graphs, and ran against the engine. They verified terminal workflow results, task execution across three workers, checkpointing, external resume and acknowledgement. |
| Built-in SHA-256 contract | Passed. The stored definition matched the SDK policy and canonical schemas, and its hash matched the immutable v1 handler pin. |
| `npm pack --dry-run --json` | Passed. Package inspection included the Apache license. |
| GitHub Actions | Multi-module and generator checks are configured. Run `48543797442` failed when the independent consumer graph attempted to load uncached metadata with `GOPROXY=off`. The fix uses normal Go module resolution. |


## Acceptance status

| Criteria | Status |
| --- | --- |
| P1.1–P1.5, P1.21–P1.22 | Verified locally. SDK extraction, dependency boundaries and independent builds and tests passed. |
| P1.6–P1.8, P1.17–P1.20 | Verified locally. Existing worker coverage, broker compatibility and independent consumers passed. |
| P1.9–P1.16 | Protocol generation, representative HTTP/AMQP fixtures, live response checks, lossless integer handling and optionality checks passed locally. |
| P1.23 | CI workflow updated and equivalent checks passed locally. [PR checks](https://github.com/vsinghania/workflow-engine/pull/10/checks) |
| P1.24, P1.26–P1.27 | License, SDK and contributor documentation, ADR and local evidence are in place. |
| P1.25 | Integrated the merged Phase 6 harness and passed the local consolidated suite. |
