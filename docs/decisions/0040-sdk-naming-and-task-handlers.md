# ADR 0040 — SDK product names and task handler interface

Accepted. Changes the public names in [ADR 0026](0026-sdk-modules-and-protocol.md),
[ADR 0027](0027-public-clients-and-http-retries.md) and
[ADR 0031](0031-el-capitan-repository-identity.md). The HTTP API, worker protocol and
execution behavior stay.

## Context

The SDKs used "workflow" both for the product and for the workflow domain. In
TypeScript, `WorkflowClient` sat beside `WorkflowDefinitionClientInterface`. The Go
package was `workflow`, under an import path that ends in `go`, so most consumers wrote
an alias. Handlers were functions in a registration record. A handler with
dependencies needed a closure, and its contract was declared somewhere else.

## Decision

**Product names say El Capitan.** TypeScript exports `ElCapitanClient`,
`ElCapitanClientInterface`, `ElCapitanWorker` and `ElCapitanSdkError`. The Go package is
`elcapitan`, with `NewClient` and `NewWorker` as before. Workflow definitions, runs and
schedules keep their names. The Go module path, the npm package name and wire fields do
not change.

**A handler is an object that declares its contract.** `TaskHandler` has the exact
definition, an optional content hash and an execute method. The worker takes a list of
them. One instance serves one exact version.

**The worker takes a snapshot of the metadata and keeps the instance.** It reads the
definition and hash once, before any network activity, so a later change cannot move a
handler to another queue. It never copies the instance, because a copy would lose
prototype methods and private fields. TypeScript binds the execute method once.

**Go metadata is one method.** `Metadata()` returns a struct, so a new optional field
does not break existing handlers. A nil handler, including a typed nil pointer or
function, is rejected at construction, since it would otherwise fail on every task.

**No aliases for the old names, and no function form.** Before 1.0 one clear break costs
less than two ways to register a handler. The
[migration guide](../sdk-0.7-migration.md) shows each change.

## Consequences

- This is a breaking release of both SDKs. Older SDK versions keep working with the same
  engine and can share queues with new workers.
- Calls on one instance can overlap. Previously a closure had the same property, but an
  object invites per-task fields, so the documentation warns about them.
- Consumers write a small type even for a one-line handler.
