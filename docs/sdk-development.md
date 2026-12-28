# El Capitan SDK development

```text
api/openapi.json                 HTTP operations and schemas
api/schemas/task-ready-v1.json   RabbitMQ notification and topology constants
api/worker-v1.md                 Ownership, replay and delivery behavior
api/fixtures/                   Cross-language protocol examples
sdk/go/                  Go client, worker, private adapters and examples
sdk/typescript/          TypeScript HTTP client, worker, protocol code and examples
```

## Local checks and CI

Use Go 1.27 and Node.js 22 or newer. Run these commands from the repository root.

```sh
npm ci --prefix sdk/typescript
make generate-sdk
make check
make test-race
go vet -tags=integration,reliability ./...
make test-integration
make test-phase4-restart
make test-phase2-broker
make test-workflow-reliability
make test-workflow-fault-injection
make test-typescript-client-integration
make test-typescript-worker-integration
make benchmark-workflow
```

The checked-in `scripts/generate-sdk.mjs` uses Node.js and the repository Go
formatter. It generates Go public response validation from OpenAPI, along
with private worker wire models and shared broker constants. The Go public
client uses its handwritten, JSON-tagged types directly for requests and
responses. The generated validation checks canonical field names, required
fields and scalar constraints before decoding a successful response. The
TypeScript compiler version is pinned in `package-lock.json`.

Go preserves opaque documents as `json.RawMessage`, including explicit null.
Pointers carry presence for optional nested values, times and policy
overrides. Go represents the two workflow submission modes as optional fields
and the SDK checks that exactly one is supplied before encoding. The worker's
suspension outcome decoder checks its separate response union. Lease and
ownership fields are embedded in the worker wire models.

The checked-in model check computes expected files and compares their contents.
CI also runs independent build, vet, unit and race suites for both Go modules,
TypeScript compilation and fixtures, and live server/SDK integration over
PostgreSQL and RabbitMQ. The shared integration HTTP harness checks successful
and error responses against the OpenAPI schemas, including responses without a
decode target. The independent Go consumer test builds
the workflow-runs and planning examples in temporary modules, checks their
dependency graphs and runs them against the engine. The build and graph checks
use `GOWORK=off` and the normal Go module proxy configuration, so a clean
machine can fetch any pinned module metadata it needs.

## Module resolution

```text
server (production) -> PostgreSQL, RabbitMQ and server infrastructure
Go SDK (production) -> RabbitMQ client and Go standard library
Go SDK (tests)      -> JSON Schema validation
TypeScript SDK      -> Node.js Fetch, standard APIs and amqplib
server integration  -> Go SDK public packages through go.work
```

Use `GOWORK=off` for server and SDK builds. The workspace supplies the SDK to
the root integration-tagged tests. Before the first SDK tag, root
`go mod tidy` also considers those test imports and may try to resolve the
unpublished module. Keep SDK dependencies out of the root manifest. For root
dependency maintenance, use and discard a temporary modfile with an explicit
local SDK replacement or wait for a resolvable SDK tag. The repository manifests
contain no local replacements.

## Wire representation

A token-based JSON reader rejects duplicates, bad UTF-8 and excessive depth
before mapping a TypeScript HTTP response. Handwritten TypeScript methods
encode each operation and decode its response with focused checks for field
types, presence, enums, timestamps and integer bounds. Tests compare captured
requests, expected success statuses and AMQP topology with the canonical
specifications. SDK generation only writes Go artifacts. Public amounts can
use native numbers or `LosslessNumber`.
Versions, cursors, fencing tokens and checkpoint revisions use `bigint`.
Milliseconds and counts use safely bounded numbers. Application schemas and
durable business decisions remain server-owned. [TypeScript numeric policy](../sdk/typescript/README.md#numeric-values)

The TypeScript suite inspects the import graph with the TypeScript AST and
checks the public export list. The live target builds and packs the local
package, installs it into a temporary independent ESM project, checks
declaration resolution there, then exercises the real Go engine and Go
workers. Its HTTP proxy drops committed responses for both SDKs and the test
checks replay identities and durable row counts. CI runs this target with
Node.js 22. Local milestone verification also runs the comprehensive Phase 6
fault-injection target. [Phase 2 verification](d03-phase2-evidence.md)

The worker target installs its own tarball consumer, provisions restricted
credentials in a disposable RabbitMQ 4.4.1 container and runs a Go engine
against an isolated PostgreSQL schema. It observes durable resource state
and operation identity across AMQP and HTTP fault boundaries. The existing
client integration remains a separate target. The worker target also saturates a
Go and a Node worker on one queue and lets a short acknowledgement timeout expire
during an assignment. [Phase 3 evidence](d03-phase3-evidence.md)

## Licensing

The root and both SDK directories carry Apache License 2.0. The npm package
file list includes its license. Dependencies are fetched separately. The
Go SDK's production AMQP dependency carries BSD redistribution terms, including
retention of its copyright and disclaimer for binary redistribution.
The server also links dependencies that carry notices, including Prometheus.
When assembling release binaries or images, collect the licenses and notices
for the packages actually linked or bundled. The TypeScript SDK's AMQP
dependency carries an MIT license. The project has no additional
first-party NOTICE content.
