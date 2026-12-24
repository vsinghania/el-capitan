# ADR 0032 — Overall task timeout

Accepted. Extends [execution recovery](0015-durable-execution-lifecycle.md),
[task suspension](0023-durable-task-suspension.md) and
[workflow orchestration](0025-durable-workflow-orchestration.md).

## Decision

An optional `task_timeout_ms` bounds elapsed time from first eligibility.
A task can wait for dependencies for an arbitrary duration before that point.
Queue time, attempts, retry delays, recovery and suspension all consume the
same budget. The effective policy is fixed at admission.

Migration 12 adds a nullable duration to definitions and tasks and a nullable
absolute deadline to tasks. A PostgreSQL trigger sets the deadline when the
task first enters `queued`. That transaction also creates its first dispatch.
This covers standalone admission, workflow roots and dependency activation
with a single database clock. Retries and resumes retain the deadline.
Existing tasks and definitions keep null values.

The task row lock serializes claims, recovery, completion and interactions.
A new attempt's deadline is the minimum of its normal deadline and the task
deadline. The existing lease and heartbeat protocol carries that limit.
Replaying an already committed operation preserves its outcome.

## Recovery and dispatch

The existing recovery scan merges indexed due attempts with due queued,
retrying and suspended tasks under one batch limit. Running tasks use the
capped lease index. Each candidate is locked and rechecked against database
time. A task that reaches its deadline fails with `task_timeout`. A running
attempt retains its expiry reason. A waiting suspension closes as expired,
with `suspension_timeout` taking precedence when its own expiry came first.
The existing terminal event drives workflow failure and descendant skipping.

A publisher skips expired dispatches. Expiry retires the current queued
dispatch and clears any reservation. A publication already in flight can
still arrive, so the claim checks eligibility under the task lock. The
worker's cancellation signal is cooperative. External effects still require
consumer idempotency or fencing.

## Compatibility

Omitting the field preserves the prior policy encodings and workflow hash
tuples. New clients can use legacy servers with the field omitted. The new
field and failure code require schema 12 and a timeout-aware public client.
The worker protocol stays at v1. See the [API](../../api/tasks-v1.md#overall-task-timeout)
and [migration instructions](../configuration.md#upgrade-to-schema-12).
