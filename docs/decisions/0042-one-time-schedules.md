# ADR 0042 — One-time workflow schedules

Accepted. Extends [ADR 0034](0034-workflow-scheduling.md). Cron and interval schedules keep
their behavior.

## Context

A consumer that wanted one later run had to keep its own timer, submit a workflow that
sleeps, or create a cron schedule with a narrow window and delete it afterwards. The first
two are not durable or hold a run open. The third can miss its only occurrence.

## Decision

**`once` is a third schedule type.** It uses the same routes, table, due index, row lock and
admission transaction. Creating the run and completing the schedule commit together, so a
rollback leaves the occurrence due and no later poll can find it again.

**The stored time is absolute.** `run_at` holds the planned time in every state. A client
can send `delay` instead, on creation only. The creating transaction adds it to PostgreSQL's
clock once. Responses never contain the delay, and neither a replay nor an edit restarts it.

**`completed` means that the run exists.** It is terminal and says nothing about the run's
outcome. It is separate from `expired`, which means that a schedule ended without regard to a
run. Changes return 409 `schedule_completed`, also when the requested workflow version or input
is invalid and when the schedule completes during the request. Reconciliation ignores these schedules.

**A late occurrence always fires.** The misfire grace, overlap and window settings are
rejected, because skipping the only occurrence would lose the work. Downtime, tenant
suspension and backoff delay the run. Resuming an overdue schedule starts it on the next poll,
since the explicit resume asks for it. A client that no longer wants the run deletes the
schedule or moves `run_at`.

**Only a new time must be in the future.** Creation and a PATCH that changes `run_at` check
this under the lock. A PATCH of other members keeps an overdue time, and a PATCH that repeats
the stored time changes nothing.

**The fingerprint covers the requested timing.** It contains either the normalized time or
the delay in milliseconds, each with its kind. The resolved time is left out, because it
depends on when the request arrived. A time and a delay therefore conflict even if they meet
at the same instant. Fingerprints of cron and interval schedules keep their exact bytes.

**Constraints enforce the lifecycle.** An active one-time schedule has `next_run_at` equal to
`run_at` and no run. A completed one has a run and no due or retry time. The unique
`(schedule_id, scheduled_at)` index stays the last guard.

## Consequences

- Completed schedules count toward the tenant's limit until they are deleted. The engine
  does not delete them, because that would also release their creation keys.
- Both SDKs up to 0.8.0 reject a response with the new values, including a whole list page.
  See the [schema 19 notes](../configuration.md#upgrade-to-schema-19).
- The down migration refuses to run while one-time schedules exist.
- Start times still depend on polling and load. The lag metric includes time spent paused,
  suspended or stopped, because it is measured from `run_at`.

## Alternatives

- Expiring the schedule after its run: clients could not tell a fired schedule from one that
  ended unused.
- Completing when the run finishes: this needs reconciliation and duplicates the run's status.
- A misfire option: no consumer needs it, and it can be added later.
- Storing the delay: a response would show a value that no longer means anything.
