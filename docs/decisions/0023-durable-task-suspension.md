# ADR 0023 — Durable task suspension and checkpointing

## Decision

Tasks retain their logical identity across retries and interactions. A claim
allocates the next attempt number and fencing token. Only retryable handler
failures, lease losses and execution timeouts consume the execution failure
budget. Retry backoff uses that failure count. Suspension has a separate
budget snapshotted at admission.

Store the latest application checkpoint and its revision on the task. A
checkpoint is a fenced compare-and-set against that revision. Retain its latest
operation identity and fingerprint for replay. Suspension atomically writes a
new checkpoint, copies an immutable snapshot to suspension history, and ends
the attempt. The history retains each request, applicable dynamic schema and
external input. An attempt retains the outcome of its suspension request so it
can be replayed after the lease or task has ended.

A consumer addresses an exact suspension. Resume commits its input and a new
outbox obligation and queues the same task. PostgreSQL serializes resume,
termination and expiration using the task row lock and decides expiration
using its clock after locking. Fresh operations cannot win at or after the
expiration instant. Committed resume and termination replays remain valid.
A shared indexed scan materializes expired waits as task failures. The
suspension timeout alone governs expiry during the wait. On schema 13,
resume carries forward the remaining [overall task budget](0032-task-timeout.md)
in the same transaction as the new dispatch.

Resume input is delivered until an independent checkpoint or another suspension
atomically acknowledges it. An unacknowledged input remains in history, including
when a task finishes. A new suspension requires explicit acknowledgement of
any earlier pending input. PostgreSQL composite foreign keys protect task,
attempt, dispatch and suspension identities within their tenant.

The Go worker accepts explicit success, error or suspension outcomes. Copies of
one task value share a revision manager. The SDK serializes checkpoint operations,
retries the same request when a response is uncertain, and waits for outstanding
checkpoint operations before sending a terminal outcome. A suspension
requires a known revision. Once checkpoint requests have drained, a valid
owner can complete successfully or with a failure even if checkpoint
reconciliation could not determine the revision.
The worker reconciles a sent suspension using a bounded worker-lifecycle context.

## Consequences

The worker releases its slot and no longer renews the suspended attempt.
Resume is independent of RabbitMQ availability. Replacement workers get the
original task input and current checkpoint. External effects are still
at-least-once and require consumer idempotency. Consumers own human identity,
authorization and the interpretation of requests and responses.

Migration 9 keeps the preceding schema and changes the task definition contract
hash. Upgrade the engine and SDK together. The migration runner stops before
applying schema 9 to a database containing versions with the old hash.

[Task interaction contract](../../api/tasks-v1.md#suspensions)
