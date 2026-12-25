# ADR 0033 — Independent execution lifecycle loops

Accepted. Extends [execution recovery](0015-durable-execution-lifecycle.md)
and [task suspension](0023-durable-task-suspension.md).

## Decision

The server starts and joins recovery, retry activation, dispatch reconciliation
and suspension expiry individually. Each loop calls its own repository operation
immediately on startup and waits its configured interval after a scan finishes.
The loops share the server's cancellation context and a five-second scan timeout.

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
