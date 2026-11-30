# ADR 0002: Service product and consumer boundary

- Status: Accepted
- Date: 2026-11-30

## Context

The project plan described a reusable engine but left its product form open. It proposed Go workers accessing engine-owned persistence through adapters and deferred a worker protocol to D0.2. Before selecting architecture, we need a clear consumer boundary and first-release scope.

The intended product starts with durable single-task jobs and grows into multi-task workflows. It must develop and release independently of its consumers.

## Decision

- Build an independently deployed execution service with a Go handler/worker SDK. An embedded engine library is outside the initial scope.
- Applications submit and inspect jobs through the service API. Consumer-owned workers communicate through a versioned worker contract. Consumers do not access execution tables, connect to the execution store or import engine internals.
- The service owns durable state, compatible dispatch, ownership checks, retry scheduling, deadlines, recovery, authoritative outcomes and operational telemetry.
- The SDK handles worker communication, heartbeats, handler invocation, cancellation signalling and result reporting. The service retains authoritative execution decisions.
- Consumers own task implementations, versioned input/output definitions, submission decisions, worker deployment and capacity, external credentials and external-effect idempotency.
- Consumers configure retries and attempt timeouts per registered task type, subject to service defaults and operator-enforced limits. Per-job overrides are outside D0.1.
- Target a local, trusted setup with one consuming application and multiple worker processes for D0.1. Authentication, worker authorization, caller isolation and shared deployment are outside this release and must be designed before shared use.
- Include the versioned worker communication contract, Go SDK and dispatch restricted to supported task types in D0.1. Additional language SDKs follow later using that contract.
- Start with durable jobs, then add task dependencies, sequential execution, fan-out and fan-in. Scheduling, events, approvals, cancellation APIs, manual reruns, artifacts and an operator UI remain future candidates.

Execution is at least once with bounded attempts. Submission deduplication and authoritative result commitment do not guarantee exactly-once external effects. Attempt timeouts end execution authority and signal cancellation; they cannot forcibly terminate arbitrary Go handler code.

## Alternatives considered

- **Embedded Go library:** lets consumers assemble the engine within their applications, but makes runtime integration and operation part of each consumer and does not establish the chosen independent service boundary.
- **Both embedded and service modes:** offers flexibility, but expands supported contracts, wiring, documentation and verification before a demonstrated need. It is outside the initial scope.

## Consequences

The worker protocol moves from D0.2 to D0.1. Cross-language implementations remain later work. All execution-store access and recovery belong to the service; external workers use the SDK and protocol. A standalone consumer example must demonstrate this boundary without database credentials or table access.

Consumer handlers must cooperate with cancellation and protect external effects against repetition. The SDK must account for handlers that continue running after cancellation when tracking available capacity.

This decision fixes product scope and responsibilities, not implementation mechanisms. Persistence, polling, client/worker transports, wire formats, task-definition registration and submission validation mechanics, policy evolution and SDK packaging remain architecture decisions. PostgreSQL and HTTP/JSON remain proposals until separately adopted. No runtime capability is implemented or verified by this ADR.
