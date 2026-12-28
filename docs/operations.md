# El Capitan operations

PostgreSQL is the source of truth for accepted tasks, pending dispatches and
workflow events. Use readiness, metrics and authenticated inspection together.

| Signal | Interpretation |
| --- | --- |
| `/readyz` and HTTP 503 | Readiness checks PostgreSQL. Unavailable registry or worker authentication requests appear as HTTP 503. Database recovery should return readiness and allow requests and background loops to reconnect. |
| Submission failures | Inspect `workflow_http_requests_total` for task and workflow submission route/status. `workflow_submissions_total` tracks accepted standalone submissions and exact replays. Check API error codes for conflicts, schema issues and persistence errors. |
| `workflow_publisher_ready` | A zero sample means this process has no active, unblocked publisher session. Review publisher interruption and deferred-publication warnings and check RabbitMQ availability. HTTP readiness is independent of this gauge. |
| `workflow_pending_publications` and `workflow_reconciled_queued_age_seconds` | Unpublished backlog and reconciled queue age are sampled on the reconciliation scan. The pending count caps at 1,000. Sustained queue age with a healthy publisher can indicate worker capacity, capability or queue permission issues. |
| `workflow_execution_events_total` and attempt history | Check claim, retry scheduling/activation, lease expiration and deadline outcomes alongside the persisted attempt and task counters. Heartbeat rejection is counted. Stale completions and unresolved worker outcomes also appear in structured logs. |
| Checkpoints and suspensions | Inspect execution events `checkpoint_accepted`, `task_suspended`, `task_resumed` and `task_terminated`. The checkpoint accepted counter includes exact replays. Compare checkpoint revision, pending resume and history to distinguish replay from a new durable update. |
| `workflow_orchestration_pending_events` and `workflow_orchestration_oldest_pending_event_seconds` | Pending count caps at 1,000. Oldest age includes events scheduled for retry. Check both when a run remains running after its tasks complete. |
| `workflow_orchestration_events_total` | Check `processing_failed`, `retry_write_failed`, `run_lock_contended`, `processed` and terminal run outcomes. Some contention is expected with replicas. Use the duration histogram and age together to diagnose prolonged contention or degraded PostgreSQL. |
| `workflow_execution_scan_errors_total` and scan lag | Inspect repeated scan failures and due-candidate age when expired leases, eligible retries or overdue suspensions remain visible. |
| `workflow_schedule_decisions_total` | Trigger decisions by outcome. A coalesced skip or catch-up counts once. Watch `misfire_skipped` for scheduler outages or saturation and `paused_by_failure` for schedules that need correction. |
| `workflow_schedule_lag_seconds` | Delay from the intended time to run creation. Sustained growth means due schedules exceed trigger capacity. Check poll duration, then raise the batch size or add replicas. |
| `workflow_schedule_failures_total` and `workflow_schedule_poll_errors_total` | Failed triggers by category and failed discovery by loop. `storage_unavailable` and `operation_timeout` retry with backoff. |
| `workflow_schedule_poll_duration_seconds` | Its count should keep increasing for both the `trigger` and `reconciliation` loops. |
| `workflow_schedule_events_total` | Expiries, interval restarts and admission deferrals. |
| `workflow_schedules_active` | Database total sampled by every replica. Aggregate with `max`, not `sum`. |

When a schedule stops creating runs, read it through the API. `paused` with a
`last_error` needs a correction and a resume. `active` without `next_run_at` is
waiting for `last_run_id` to finish, so inspect that run. Logs carry the tenant,
schedule and run IDs for each decision.

After a lost task submission, completion, suspension or resume response,
reconcile through the supported API and replay with the original identity and
payload. A waiting suspension normally has no active lease or consumer slot.
On schema 13, `task_timeout_ms` pauses during a durable wait. Check the
suspension's own expiry for `suspension_timeout`. If a resumed task remains
queued, its remaining task budget is running. Inspect the publisher first, then the
registered definition version and RabbitMQ queue authorization.

API key revocation applies at the next authenticated HTTP request. The Go and TypeScript SDK workers
stop on a definitive credential rejection. Claimed work may recover after
its existing lease expires and consume one lost-attempt failure. Broker
credentials remain separately managed in RabbitMQ. Coordinate broker
permission changes or connection termination there when immediate broker
access removal is required.

## RabbitMQ acknowledgement timeout

Workers acknowledge a notification after its attempt ends, and task heartbeats
do not extend RabbitMQ's acknowledgement timeout. The default is 30 minutes. On
expiry RabbitMQ requeues the notification and cancels the consumer or closes its
channel. The attempt continues and the worker reconnects, but the subscription
is interrupted.

Set the timeout above twice the longest supported attempt plus a margin. A
notification received during a reconnect can wait for one attempt before its own
starts. With the default `MAX_ATTEMPT_TIMEOUT` of one hour, use three hours
(10,800,000 ms). Tasks keep the attempt timeout they were admitted with, so use
the largest value still in the database if the limit was lowered. Raise the
broker timeout before raising `MAX_ATTEMPT_TIMEOUT`. Keep the timeout enabled so
that it still exposes stuck consumers.

Compose sets `consumer_timeout = 10800000` for the whole development node. On a
shared broker, a broker administrator applies a policy to the ready queues. It
covers existing queues and queues declared later. Add `-p <vhost>` to each
command for a virtual host other than `/`.

First, look for a policy that already matches these queues:

```sh
rabbitmqctl list_policies
rabbitmqctl list_queues name type policy effective_policy_definition
```

If no policy matches `workflow.v1.ready.*`, add one:

```sh
rabbitmqctl set_policy --apply-to quorum_queues el-capitan-worker-ack-timeout \
  '^workflow[.]v1[.]ready[.]' '{"consumer-timeout":10800000}'
```

RabbitMQ applies only the highest-priority matching policy to a queue. If one
already matches, set it again with its existing pattern, priority and definition
plus the `consumer-timeout` key. RabbitMQ 4.4 rejects this key in operator
policies. Run the `list_queues` command again and check that every ready queue
shows the timeout before starting the workers.

The setting needs an administrator. Worker and publisher accounts do not, and
the engine and SDKs neither set nor check it.
[RabbitMQ acknowledgement timeout](https://www.rabbitmq.com/docs/consumers#acknowledgement-timeout)

A draining worker stops receiving work at once, but RabbitMQ counts its consumer
until the held notifications are acknowledged. Unacknowledged messages on a
ready queue are normally assignments in progress.

## Upgrade workers to per-subscription capacity

The engine, database and wire protocol do not change, and old and new workers
can share a queue. Old workers still prefetch extra notifications until they are
replaced.

1. Raise the acknowledgement timeout and check it on every ready queue.
2. Rename `Concurrency` to `ConcurrencyPerSubscription`, or `concurrency` to
   `concurrency_per_subscription`. Check that handlers multiplied by this value
   give the intended total, at most 64.
3. Replace workers gradually.

To roll back, restore the previous SDK and option. The longer broker timeout can
stay in place.

Changing the Compose broker configuration makes `make infra-up` recreate the
container. The container gets a new hostname, so RabbitMQ starts an empty node
in the retained volume. The engine publishes unclaimed dispatches again, but
tenant users and permissions must be
[provisioned again](../api/administration-v1.md#provision-rabbitmq-workers). To
keep the current node, leave the container running and use the policy above with
`docker compose exec rabbitmq` in front of each command.

## Metrics and storage

Metrics use bounded route, outcome and operation labels. Use task, attempt,
worker and workflow identifiers in correlated logs. Task details and
suspension history can contain sensitive application data. Keep those API
responses within the authenticated consumer boundary.

Track database storage, backup and restore times, and the volume of tasks,
attempts, events, outbox records and interactions. El Capitan retains durable
history and replay records. Size storage for continued growth and review
retention requirements before introducing a separate archival policy.

[Configuration](configuration.md) describes TLS, intervals and limits.
[Reliability evidence](reliability.md) lists the tested failure boundaries.
