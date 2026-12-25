# ADR 0033 — Independent execution lifecycle loops

Accepted. Extends [execution recovery](0015-durable-execution-lifecycle.md)
and [task suspension](0023-durable-task-suspension.md).

## Decision

The server starts and joins the dispatch publisher, execution lifecycle service
and workflow orchestration service. The lifecycle service owns and joins four
concurrent loops for recovery, retry activation, dispatch reconciliation and
suspension expiry. They share the caller's cancellation context. Each loop
runs its own repository operation immediately at startup, bounds each scan
to five seconds and waits its configured interval after the scan finishes.

Separate repository operations keep each candidate query beside its checks under
the task lock. Recovery, retry activation and reconciliation require the current
dispatch. Suspension expiry checks the active suspension instead. Each candidate
commits independently so a failed transaction leaves other committed transitions
available to the observer.

## Consequences

Recovery and suspension expiry have independent polling intervals. Both default
to one second. Operators who tuned recovery polling can set
`EXECUTION_SUSPENSION_EXPIRY_INTERVAL` to match it. Polling affects how soon the
engine records an expiry. PostgreSQL time decides whether a resume is still valid.
