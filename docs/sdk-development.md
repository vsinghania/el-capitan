# SDK development

```text
api/openapi.json                 HTTP operations and schemas
api/schemas/task-ready-v1.json   RabbitMQ notification and topology constants
api/worker-v1.md                 Ownership, replay and delivery behavior
api/fixtures/                   Cross-language protocol examples
worker-sdk/go/                  Go client, worker, private adapters and examples
worker-sdk/typescript/          TypeScript wire models and JSON codec
```

## Local checks and CI

Use Go 1.27 and Node.js 22 or newer. Run these commands from the repository root.

```sh
npm ci --prefix worker-sdk/typescript
make generate-sdk
make check
make test-race
go vet -tags=integration,reliability ./...
make test-integration
make test-phase4-restart
make test-phase2-broker
make test-workflow-reliability
make test-workflow-fault-injection
make benchmark-workflow
```

The checked-in `scripts/generate-sdk.mjs` uses Node.js and the repository Go
formatter. It follows SDK-facing OpenAPI references for Go and TypeScript.
Go HTTP methods map handwritten public values to and from private generated
request and response models. Public JSON tags remain available for callers
that marshal SDK values directly. The client owns HTTP routing, headers and
query serialization, while the worker owns its lifecycle. The TypeScript
compiler version is pinned in `package-lock.json`.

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

Definition versions and cursors, fencing tokens, checkpoint revisions and
duration fields are carried as JSON numeric tokens. The TypeScript decoder
uses the original numeric token from `JSON.parse`, and the encoder uses
`JSON.rawJSON`. This retains decimals, large integers and exponent forms in
application inputs and outputs. `toInt64()` validates signed integer syntax
and bounds before converting to `bigint`. Property presence distinguishes a
missing field from explicit null, zero, false, or an empty object or array.
Timestamps stay RFC 3339 strings in TypeScript and decode as `time.Time` in Go.

Keep body limits and exact field semantics in the canonical contracts. The
server validates requests and remains authoritative for task policy, schema
compatibility and ownership. The TypeScript foundation leaves duplicate
member rejection, document depth, schema validation and endpoint body limits
to the future transport implementation.

## Licensing

The root and both SDK directories carry Apache License 2.0. The npm package
file list includes its license. Dependencies are fetched separately. The
Go SDK's production AMQP dependency carries BSD redistribution terms, including
retention of its copyright and disclaimer for binary redistribution.
The server also links dependencies that carry notices, including Prometheus.
When assembling release binaries or images, collect the licenses and notices
for the packages actually linked or bundled. The project has no additional
first-party NOTICE content.
