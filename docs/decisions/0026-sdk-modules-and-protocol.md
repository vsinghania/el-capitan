# ADR 0026 — Independent SDK modules and canonical protocol

[ADR 0031](0031-el-capitan-repository-identity.md) records the release identities.

**Status:** Accepted

The server and SDKs live in one repository. The server retains
`github.com/vsinghania/workflow-engine`. The Go SDK uses
`github.com/vsinghania/workflow-engine/worker-sdk/go` and keeps the public package
name `workflow`. The module path is provisional until release branding is
decided. The TypeScript SDK lives in `worker-sdk/typescript` and uses the
provisional npm version `0.1.0` under the name `workflow-engine-worker`.
Each SDK combines client and worker capabilities and owns its dependencies.

Go and TypeScript SDKs will offer equivalent capabilities and execution
guarantees through idiomatic public interfaces. Server, Go and npm artifacts
will be distributed independently at synchronized semantic versions.
Go SDK releases will use the nested-module tag prefix `worker-sdk/go/`.
The server and both SDKs use Apache License 2.0.

OpenAPI and JSON Schema own the wire contracts. The worker protocol text
describes lease, checkpoint, replay and acknowledgement behavior. Generate private Go worker wire models during development and verify the
committed output in CI. TypeScript writes HTTP operations, response decoders
and AMQP topology directly and verifies them against the specifications in
tests. The Go public client uses its handwritten JSON-tagged models directly
and validates success envelopes against generated OpenAPI constraints. This
keeps the client's API types and the SDK's JSON fields in one place while
preserving strict response validation. The server keeps its own mappings from
transport to domain types.
Tests keep both broker adapters aligned with the canonical notification schema.

SDK-private adapters handle RabbitMQ, identifiers and bounded JSON.
The engine build has no SDK dependency. The Go workspace resolves the SDK
for server integration tests before a release exists. Independent builds and
consumers use normal Go module resolution.

The TypeScript target is Node.js 22 or newer, strict TypeScript, ESM,
compiled JavaScript and declarations. Native Fetch and an AMQP client will
support the HTTP client and worker in their respective implementation phases.
Numeric wire tokens are preserved as text until the transport interprets
them. This keeps the existing JSON representation for `int64` identifiers,
revisions and arbitrary application payloads.
