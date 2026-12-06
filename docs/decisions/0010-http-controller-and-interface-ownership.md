# ADR 0010: HTTP controller placement and interface ownership

- Status: Accepted
- Date: 2026-12-05

## Decision

Group HTTP controllers by capability under `internal/httpserver`. The `jobs`
package owns the job routes, request and response DTOs, validation at the HTTP
boundary, and error translation. The root HTTP server owns shared middleware,
operational endpoints, and route composition. Command wiring supplies the job
controller to the server through `httpserver.IRoutes`.

Place interfaces with the stable package that defines their meaning. The job
service owns `job.IService`, which describes submission and inspection using
the capability's domain types. The job controller uses that contract. A caller
may define a local interface for a specific subset when it needs one.

The core service owns repository guarantees such as atomic job acceptance.
Adapters implement those contracts. The HTTP server owns transport contracts
such as Chi route registration. Command wiring connects the implementations.

## Consequences

The package tree groups HTTP code in one place and keeps domain code independent
of the transport. This refines the controller placement and interface ownership
rules in [ADR 0005](0005-capability-first-organization.md). Domain model file
placement is defined in [ADR 0011](0011-domain-model-files.md).
[ADR 0012](0012-capability-private-packages.md) refines controller package placement.
