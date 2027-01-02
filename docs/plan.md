# El Capitan roadmap

El Capitan is an independently deployable Go service for durable tasks and
tenant-scoped DAG workflows. Consumers own handler code and deploy workers
using the public Go or TypeScript SDK. The HTTP API and worker protocol are
versioned separately from engine and SDK releases.

## Implemented

- Versioned task registry, standalone tasks, registered and inline DAGs, and
  tenant-scoped admission and inspection.
- PostgreSQL-backed retries, transactional dispatch outbox, leased and fenced
  execution, and worker crash recovery.
- Cron, fixed-delay and one-time workflow schedules.
- Checkpointing, suspension, external resume, and terminal run processing.
- Independent Go and TypeScript clients and workers, local Compose deployment,
  and operational metrics.

See [architecture](architecture.md) for current boundaries and
[reliability testing](reliability.md) for verified behavior.

## Known limitations

Durable history grows with use. Queue reconciliation can amplify very long
backlogs. Benchmarks and failure tests cover a single-host test environment.
See [known limitations](known-limitations.md) for the observed impact.

## Planned enhancements

The public release work prepares distribution and makes onboarding repeatable.
Operational follow-ups include history retention, better backlog diagnostics,
and tenant admission controls. Scope and acceptance criteria belong in the
implementation work for each enhancement.

## Longer-term candidates

- Event-driven workflow triggers.
- Workflow cancellation, conditional or dynamic DAGs, and nested workflows.
- Artifact references, tenant quotas and rate limits, and an operator dashboard.
- Additional worker SDKs and Kubernetes deployment guidance.

The [historical D0.1 and D0.2 plan](d01-d02-plan-history.md) records the original
milestone scope and acceptance criteria. [ADRs](decisions/) record adopted
decisions and preserve the context in which they were made.
