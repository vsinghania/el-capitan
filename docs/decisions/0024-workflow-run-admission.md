# ADR 0024 — Durable workflow run admission

**Status** Accepted in D0.2 Phase 4.

## Decision

A tenant submits an exact registered workflow version or an inline declaration.
Both modes use the workflow definition capability's DAG, schema and mapping
rules. Anonymous workflows have a content hash and no registry version. The
registered run also retains its tenant-owned version reference.

Admission fingerprints the normalized declaration and canonical input, then
looks up any committed tenant-scoped key before resolving engine policy. A new
run pins each task definition, applies node overrides to the immutable task
defaults and validates the result against the current limits. The task row
holds the effective policy for the lifetime of the run.

The runtime graph is eager. Runs own workflow input, schemas and output mapping.
Nodes own their input mappings and each node has a distinct logical task ID.
Edges refer to runtime node IDs. Task state and pinned task contracts live on
the task and definition version respectively. Composite foreign keys carry
tenant and run identity through the graph. Deferred constraints check the
node-to-task and task-to-outbox relationships at commit.

The admission repository inserts the run, complete graph, tasks and initial
dispatch obligations in one PostgreSQL transaction. Only roots with valid
mapped input enter `queued`. Dependent tasks start `blocked` with SQL NULL
input, no dispatch and zero attempts. A resolved JSON null is stored as JSON.
Deterministic root preparation failures create failed zero-attempt tasks and
terminal events. Storage and unexpected validation errors abort the request.
RabbitMQ availability has no bearing on the commit.

PostgreSQL produces `task_terminal` events with an after-row trigger on terminal
inserts and status transitions of workflow-owned tasks. This centralizes event
production across completion, recovery, suspension resolution and admission.
Event uniqueness is enforced per logical task. The event foreign key references
the immutable runtime node and carries the tenant, run and task identities.
Execution can finalize while another transaction holds a run lock. A future
processor can lock the run before affected tasks and should read graph identity
without exclusive node locks.

## Consequences

Phase 4 writes pending events and maintains indexes for global and per-run
discovery. A run stays `running` after all executable roots finish. Phase 5
will process events, activate eligible dependents, propagate dependency failures
and compute workflow output and terminal state.

Migration 10 upgrades schema 9 in place. Existing task rows remain standalone.
Registry hashes, execution history and credentials retain their existing
values. A migration that removes these new tables could discard admitted work,
so the down migration is disabled.
