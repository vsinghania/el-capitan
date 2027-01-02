# ADR 0034 — Workflow scheduling

Accepted. Extends [workflow run admission](0024-workflow-run-admission.md) and
relies on [workflow orchestration](0025-durable-workflow-orchestration.md) for
terminal run timestamps. Extended by [one-time schedules](0042-one-time-schedules.md).

## Decision

`internal/schedule` owns cron and fixed-delay schedules. It decides when a
registered workflow starts and creates an ordinary run. Orchestration, dispatch,
execution and the worker protocol have no scheduling behavior. A standalone
task is scheduled through a workflow with one node.

Every server process runs one `Scheduler`. It owns two polling loops, each in
its own file, and joins them on shutdown.

| Loop | Work |
| --- | --- |
| Trigger | Expires ended schedules, then evaluates due schedules. |
| Reconciliation | Restarts the delay of interval schedules whose last run finished, and samples the active count. |

Discovery reads bounded, indexed candidates without locks. Each candidate is
then loaded and processed in its own transaction, so a failure affects one
schedule. There is no leader election and no schedule state in memory.

## Transaction and locking

The scheduler resolves the workflow version and validates input before opening
the transaction. Definition versions are immutable. This keeps the transaction
short and avoids holding one pooled connection while waiting for another.

The transaction locks the schedule with `FOR UPDATE SKIP LOCKED`, then reads the
row and PostgreSQL's clock. It rechecks the status, due time, retry time, window
and overlap. It discards the prepared run if the workflow reference or input changed
in the meantime. The run, nodes, tasks, dispatch records and advanced schedule
commit together. Management operations take the same row lock and wait for it.
Lock order is schedule, then run inserts. Completion reads take no run lock.

A unique index on `(schedule_id, scheduled_at)` is the final guard against a
repeated occurrence. If it conflicts, the schedule adopts the existing run.

Creation locks the tenant row with `FOR NO KEY UPDATE` while it counts
schedules. Concurrent requests cannot exceed the limit, and foreign key checks
from other tenant work do not wait.

`IAdmissionWriter` lets another capability's adapter join run admission to its
own transaction. Submission uses the same insert path.

## Timing state

`next_run_at` is the durable due time. It is null while an interval schedule
waits for `last_run_id`. `activated_at` separates an initial run that is still
pending from an interval that has already activated, so the initial delay
applies once. `retry_at` and `trigger_failure_count` hold backoff after a
failed or deferred trigger. Discovery orders by the later of the due and retry
times, so a failing schedule cannot stay ahead of healthy ones.

Backoff binds every replica. A stale candidate is dropped before preparation if
it is no longer due, and the locked transition checks `retry_at` again. A failure
is recorded after its transaction rolls back, by a conditional update that
matches the due time, `updated_at` and failure count of the attempted row. Saved
transitions replace `updated_at` and reset backoff. Deferrals only raise the
count. A failure that lost to newer state is discarded and not reported.

A null `next_run_at` means reconciliation is pending, which includes a run that
has already finished. Changing the interval therefore reads the last run under
the schedule lock. An unfinished run keeps the wait. Otherwise the new interval
starts at the update, or at a completion that raced past it. Other changes leave
the completion to reconciliation. Cron timing is validated on every change,
including while paused.

An occurrence whose lag equals the misfire grace is on time. The grace is one
minute by default and must be at least twice the trigger interval. Beyond it,
`skip` advances and `fire_once` uses the most recent missed occurrence.
Occurrences that are due together coalesce, including timely ones when the
grace spans several. Backoff is capped at half the grace so a cron occurrence
gets more than one attempt.

Expiry is terminal. Resuming an activated interval schedule before its first
run starts a full interval.

`github.com/robfig/cron/v3` v3.0.1 computes occurrences. The adapter accepts
only the standard five-field alphabet and embeds the timezone database.

## Provenance and retention

`workflow_runs.schedule_id` has no foreign key, so provenance survives deletion
of the schedule. Scheduled runs have no submission key. A check constraint
requires exactly one of the two identities.

`workflow_schedules.last_run_id` does have a foreign key to its run. The engine
has no retention process today. A future one must skip runs that a schedule
references, because removing one would stall the interval. A missing run is
reported as an error and never treated as completion.

## Adaptations to this engine

- The API identifies a workflow by definition name and optional version, as
  other endpoints do. An omitted version selects the latest.
- Creation requires `Idempotency-Key`, as other create operations do.
- Runs are `running`, `succeeded` or `failed`. Every nonterminal task state,
  including suspension, keeps its run `running`.
- The engine has no run quotas yet. `workflowrun.ErrAdmissionLimited` is
  reserved for them. The scheduler defers on it without pausing.
- Telemetry uses the existing Prometheus metrics and structured logs.

## Consequences

Start times depend on the polling interval and load. The active gauge is a
database total reported by each replica, so aggregate it with `max`. A coalesced
skip or catch-up counts as one decision. The schema change requires a
[coordinated upgrade](../configuration.md#upgrade-to-schema-14).
