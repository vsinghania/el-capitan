# ADR 0032 — Overall task timeout

Accepted. Extends [execution recovery](0015-durable-execution-lifecycle.md),
[task suspension](0023-durable-task-suspension.md) and
[workflow orchestration](0025-durable-workflow-orchestration.md).

## Decision

An optional `task_timeout_ms` bounds time from first eligibility. A task can
wait for dependencies before that point. Queue time, attempts, retry delays
and recovery consume the same budget. The effective policy is fixed at admission.

Schema 13 changes the original decision to count suspension. A valid worker
can suspend only before its attempt and task deadlines. The task retains its
absolute deadline as an accounting anchor while suspended. Only the optional
suspension timeout can expire the wait. This lets a task wait for external
input without spending the time reserved for execution.

Migration 12 adds a nullable duration to definitions and tasks and a nullable
absolute deadline to tasks. A PostgreSQL trigger sets the deadline when the
task first enters `queued`. That transaction also creates its first dispatch.
This covers standalone admission, workflow roots and dependency activation
with a single database clock. Retries retain the deadline.
Existing tasks and definitions keep null values.

On resume, PostgreSQL time is sampled once under the task lock. The engine
adds the interval from `suspended_at` to that timestamp to the stored deadline.
Equivalently, the new deadline is the resume time plus the budget remaining
at suspension. This preserves timestamp precision even for very long waits.
The adjustment, input and dispatch commit together. Exact replay returns
the stored dispatch before any adjustment. Each subsequent wait uses its
own suspension record.

The task row lock serializes claims, recovery, completion and interactions.
A new attempt's deadline is the minimum of its normal deadline and the task
deadline. The existing lease and heartbeat protocol carries that limit.
Replaying an already committed operation preserves its outcome.

## Recovery and dispatch

The recovery scan merges indexed due attempts with due queued and retrying
tasks under one batch limit. Running tasks use the capped lease index.
Migration 13 removes suspended tasks from the overall deadline index. Each
candidate is locked and rechecked against its current state and database time.
An active task that reaches its deadline fails with `task_timeout`. A running
attempt retains its expiry reason. The separate suspension scan fails overdue
waits with `suspension_timeout`.
The existing terminal event drives workflow failure and descendant skipping.

A publisher skips expired dispatches. Expiry retires the current queued
dispatch and clears any reservation. A publication already in flight can
still arrive, so the claim checks eligibility under the task lock. The
worker's cancellation signal is cooperative. External effects still require
consumer idempotency or fencing.

## Compatibility

Omitting the field preserves the prior policy encodings and workflow hash
tuples. New clients can use legacy servers with the field omitted. The new
field and failure code require schema 12 or later and a timeout-aware public
client. Pausing requires the schema 13 engine. The worker protocol stays at v1.
See the [API](../../api/tasks-v1.md#overall-task-timeout) and
[migration instructions](../configuration.md#upgrade-to-schema-13).
