# ADR 0035 — Late acknowledgement and subscription capacity

Accepted. Supersedes the shared execution pool, settlement order and shutdown
handling in [ADR 0028](0028-typescript-worker-execution.md), and the
acknowledgement point in [ADR 0003](0003-persistence-and-dispatch.md). Applies to
the Go and TypeScript SDKs.

## Context

Workers acknowledged a notification once its claim committed. Each
acknowledgement gave the consumer a new delivery while the handler was still
running, so a saturated worker held work it could not start. Another worker with
a free slot could not receive it. With long and variable attempts, that delay had
no useful bound.

One pool also served every definition, so one busy definition could take the
capacity that others needed.

## Decision

A claimed notification stays unacknowledged until the attempt's lifecycle ends:
claim, handler, outcome, cleanup, ACK, slot release. The
[worker protocol](../../api/worker-v1.md#rabbitmq-delivery) lists the settlement
for every case. RabbitMQ provides backpressure only. PostgreSQL still decides
ownership, retries, deadlines and recovery, and the engine does not change.

Each subscription has a fixed number of slots, and its consumer prefetch is the
same number. A worker is limited to 64 slots in total. Slots last for the
worker's lifetime, so a reconnect cannot raise the number of running
assignments.

Shutdown cancels consumers, returns unclaimed notifications one by one and keeps
the channel open while assignments drain. A delivery is settled only on its own
channel. The connection closes one second after the drain period even if a
settlement is blocked, and lease recovery then owns any open attempt.

The acknowledgement timeout is a broker policy, not part of the Compose service.
Changing the service would recreate the container under a new node name and leave
its users and queues behind. [ADR 0037](0037-local-broker-deployment.md) later made
the node name stable.

The option was renamed and has no alias, because the old name would silently
multiply capacity for workers with several handlers.

## Consequences

- An attempt can outlast RabbitMQ's 30-minute default acknowledgement timeout.
  Operators must raise it first.
  [Acknowledgement timeout](../operations.md#rabbitmq-acknowledgement-timeout)
- After a reconnect, a consumer can hold up to one prefetch window behind
  assignments from the lost connection. Avoiding this would need dynamic QoS or
  delay the reconnect until old attempts end. The bounded exception is simpler.
- A lost connection redelivers notifications for assignments that are still
  running. Their claims return 204 and the notifications are acknowledged.
- An idle subscription's slots stay unused while another is saturated.
- Workers from earlier releases can share queues with new ones, but they still
  hold extra notifications.

## Alternatives

- Requeue when full: causes a redelivery loop and uses the quorum delivery limit
  or broker capacity.
- Channel-wide prefetch: lets one subscription use another's capacity.
- Broker redelivery for retries: bypasses attempt history, backoff and fencing.
- A quorum queue argument for the timeout: existing queues would reject the
  changed declaration.
