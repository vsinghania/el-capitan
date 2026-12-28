# ADR 0028 — TypeScript implementation of the durable worker protocol

Status accepted for D0.3 Phase 3. The engine routes and database contract
continue to use worker protocol v1. The existing SDK module and public retry
decisions apply. [ADR 0035](0035-late-acknowledgement-and-subscription-capacity.md)
supersedes the shared execution pool, the settlement order and the shutdown
handling of deliveries described here. [Worker protocol](../../api/worker-v1.md) [ADR 0027](0027-public-clients-and-http-retries.md)

## Session and attempt lifetimes

A worker instance registers exact capabilities over authenticated HTTP.
Validated subscriptions authorize the adapter to declare the existing
RabbitMQ topology. The adapter uses manual settlement on original channels.
One fixed execution pool spans all subscriptions and reconnects. Per-consumer
prefetch bounds delivery backlog, and a slot spans the claim and its
assignment until the SDK finishes the lifecycle. [AMQP adapter reference](https://amqp-node.github.io/amqplib/channel_api.html#channel_prefetch)

Each consumer forwards deliveries as soon as it is active. The execution pool
holds all pending SDK deliveries. A failure while opening a later subscription
closes the incomplete session so RabbitMQ can handle its unacknowledged
deliveries. The pool drops pending deliveries from that session. A claim already
sent can still reconcile, and an assignment with valid ownership continues to
execute. Reconnection keeps the same pool and concurrency limit.

Intake, broker session, worker execution and assignment ownership use
distinct cancellation signals. A broker reconnect leaves valid HTTP
ownership in effect. The SDK cancels consumers and returns outstanding
deliveries on graceful or authentication shutdown. The socket has an
explicit cancellation boundary for stalled AMQP RPCs. The caller owns
process signals and any handler isolation.

## Ownership and replay

The worker API exposes typed methods for registration, claim, renewal,
checkpoint, completion and suspension. Each operation defines its endpoint
and acknowledgement. Handwritten decoders validate strict response envelopes.
Assignment ownership, lease and deadline invariants stay with the lease
implementation. The worker shares the single-attempt HTTP transport,
monotonic clock and cancellation budgets with the public client. Its own
retry loop reconciles within the operation budget and applicable ownership
window. Checkpoint, completion and suspension preparation retain immutable
bytes. Checkpoint reconciliation can reuse the same prepared request under
a new cancellation scope.
Lease durations are anchored to a monotonic request-send observation and
checked before new durable work, including after an event-loop delay.
Completion and suspension reconciliation can outlive the original lease
under a separate window bounded by final worker shutdown.

Checkpoint writes serialize per attempt and update the confirmed revision
on a validated acknowledgement. A missing acknowledgement or conflicting
revision can close the checkpoint sequence without forbidding ordinary
completion from a valid owner. A finalized suspension ends the attempt.
The next handler explicitly acknowledges pending resume input through a
checkpoint or a further suspension.

## Language-specific behavior

Ordinary JavaScript exceptions represent retryable handler failures. A
`PermanentTaskError` maps to the existing permanent-failure code.
The Go panic failure code remains available on the wire for Go workers.
A permanently incompatible registration response or definitive registration
HTTP error ends initialization. Interrupted, transient responses can be
retried until caller cancellation. Consumer work that ignores cancellation
can outlive the SDK, so the slot stays occupied until the handler settles or
the worker enters final shutdown.
