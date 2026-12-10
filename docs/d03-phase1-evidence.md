# D0.3 Phase 1 verification

The implementation is based on the verified D0.2 Phase 5 merge
`a9aaa673fb37f03f27e81e64f96116ce597c611f`. Results here apply to that
baseline. Phase 6 is a separate branch and final acceptance requires its
merged changes and the consolidated reliability suite.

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
- The repository-owned generator produces the Go worker DTOs, error envelope
  and routing constants, plus TypeScript models for SDK-facing HTTP and AMQP.
  The Go consumer HTTP methods retain their existing handwritten JSON
  mappings. The TypeScript package supplies strict ESM models and a codec
  that preserves exact number tokens. The TypeScript client and worker
  implementation belong to later phases.
- The server and SDKs carry Apache License 2.0. The npm package remains
  private. Its pack dry run included the license, compiled JavaScript and
  declarations. [Architecture decision](decisions/0026-sdk-modules-and-protocol.md)
  [Commands and generator mappings](sdk-development.md)

## Local evidence

| Check | Outcome |
| --- | --- |
| `go fmt ./...` for each module and `make check` | Passed with Go 1.27.4 and Node.js 22.23.2. Independent Go vet, unit tests and builds, TypeScript type checking and fixtures, and generated file checks passed. |
| `make test-race` | Passed in both Go modules with workspace resolution disabled. |
| `go vet -tags=integration ./...` | Passed using workspace resolution for test imports. |
| `make test-integration` | Passed against dedicated PostgreSQL 18.7 and RabbitMQ 4.4.1 services, including live HTTP schema checks and the isolated SDK examples. |
| `make test-phase4-restart test-phase2-broker` | Passed. Existing tests exercised PostgreSQL restart recovery and compatible topology with restricted RabbitMQ credentials. |
| Independent Go consumers | Passed. The workflow-runs and planning-worker binaries built in temporary modules with `GOWORK=off`, had no server module in their dependency graphs, and ran against the engine. They verified terminal workflow results, task execution across three workers, checkpointing, external resume and acknowledgement. |
| `npm pack --dry-run --json` | Passed. Package inspection included the Apache license. |
| GitHub Actions | Multi-module and generator checks are configured. A remote CI run on this branch remains unverified. |
| Phase 6 integration | Pending. GitHub main still referenced the Phase 5 baseline when checked. |

## Acceptance status

| Criteria | Status |
| --- | --- |
| P1.1–P1.5, P1.21–P1.22 | Verified on the Phase 5 baseline. SDK extraction, dependency boundaries and independent builds and tests passed. |
| P1.6–P1.8, P1.17–P1.20 | Verified on the Phase 5 baseline. Existing worker coverage, broker compatibility and independent consumers passed. |
| P1.9–P1.16 | Protocol generation, representative HTTP/AMQP fixtures, live response checks, lossless integer handling and optionality checks passed locally. |
| P1.23 | CI workflow updated. Equivalent checks ran locally. Remote execution is pending. |
| P1.24, P1.26–P1.27 | License, SDK and contributor documentation, ADR and local evidence are in place. |
| P1.25 | Pending integration of merged Phase 6. |

When integrating Phase 6, preserve its `test/integration` suites, shared
`internal/integrationtest` harness, and fault-injection and performance
targets. Migrate their SDK imports and the relocated HTTP test helpers. Keep
any SDK access in the shared harness restricted to integration builds and
rerun the consolidated suite. Review the generated ownership and checkpoint
models, the restricted broker integration test and the isolated consumer
dependency graphs alongside the import changes.
