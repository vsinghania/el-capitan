# ADR 0025 — Durable workflow orchestration

## Status

Accepted for D0.2 Phase 5.

## Event ownership and synchronization

A terminal workflow task transition and its `task_terminal` event commit
together. The PostgreSQL trigger produces one event per logical workflow task,
including a skipped task. A shared engine processor discovers due events in
bounded batches without locking them. It processes each event in a separate
transaction, using the persisted execution tenant and run identity.

The processor takes `FOR NO KEY UPDATE SKIP LOCKED` on the workflow run,
then locks and revalidates the exact event. It acquires affected task locks in
ascending task ID order, followed by new outbox writes. Execution continues
to lock individual tasks. The event trigger's foreign key references the
immutable runtime node, and execution acquires no orchestration lock.
The run lock's strength also allows foreign-key key-share locks. The
processor acknowledges each event in the transaction that commits its
task transitions, dispatches and workflow outcome.

## Dependency evaluation

Runtime edges and task statuses determine eligibility. A blocked successor
can activate once all direct predecessors are persisted as succeeded, even
if predecessor events arrive in a different order. The processor reads the
bounded graph and statuses, and loads result documents only when a mapping
references them. It resolves inputs using the original run input, validates
against the pinned definition and preserves the admitted execution policy.
Activation keeps the logical task ID, persists the immutable input and
creates the initial outbox dispatch. A worker claim starts the first
attempt. The existing publisher delivers the dispatch after commit.

Missing paths, invalid traversal, excessive mapping expansion and schema
violations are deterministic preparation failures. They terminate the
affected task with zero attempts. A terminal task failure or skip propagates
to all reachable blocked descendants. Skipped tasks consume no execution
or suspension budget. Independent branches keep executing. An unexpectedly
active descendant is an invariant violation and keeps the event retryable.

## Run finalization

All declared nodes contribute to the run outcome. The run remains running
while any task is nonterminal, including a suspended task or one waiting
to retry. Once every task is terminal, a failed or skipped task produces
`task_failed`. If every task succeeded, the processor resolves the run's
snapshotted output mapping, enforces a 64 KiB document limit and validates
the run's snapshotted output schema. Mapping and schema failures produce
`output_mapping_failed` and `invalid_workflow_output` respectively.
Task results remain available. A guarded update persists the terminal
status, timestamp and result or error. Later events for that run are
acknowledged without changing its outcome.

## Durable retry and tradeoffs

An infrastructure or invariant error rolls back the event transaction.
A short separate write records a sanitized classification and the next
eligible time using PostgreSQL time and capped exponential backoff with
full jitter. It checks the retry generation and pending state before
updating. Retrying has no attempt budget. If the retry write fails,
the event remains discoverable. Application failures and skips are
committed outcomes and acknowledge their triggering event normally.

Discovery, each event transaction and each retry write have independent
deadlines. A timed-out event transaction rolls back any uncommitted work.
Its retry write starts with a fresh deadline and applies the same generation
and pending-state guards. When a commit result is uncertain, the persisted
event acknowledgement determines whether any work remains. A timed-out
retry write leaves the event pending. Service shutdown cancels all three
operations and skips retry writes for interrupted event transactions.

Replicas can discover the same candidates. An event on a busy run can appear
in repeated batches until the run unlocks. A large backlog from busy runs
can delay discovery of later candidates. Monitor the bounded backlog, oldest
event age and contention before changing scheduling. Internal events stay in
PostgreSQL. RabbitMQ continues to carry ready-task notifications.

[Phase 4 admission](0024-workflow-run-admission.md) · [Configuration](../configuration.md)
