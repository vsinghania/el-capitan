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
| `workflow_schedule_lag_seconds` | Delay from the intended time to run creation. A one-time schedule that was paused, or whose tenant was suspended, reports that time too. Sustained growth means due schedules exceed trigger capacity. Check poll duration, then raise the batch size or add replicas. |
| `workflow_schedule_failures_total` and `workflow_schedule_poll_errors_total` | Failed triggers by category and failed discovery by loop. `storage_unavailable` and `operation_timeout` retry with backoff. |
| `workflow_schedule_poll_duration_seconds` | Its count should keep increasing for both the `trigger` and `reconciliation` loops. |
| `workflow_schedule_events_total` | Expiries, interval restarts and admission deferrals. |
| `workflow_schedules_active` | Database total sampled by every replica. Aggregate with `max`, not `sum`. |

When a schedule stops creating runs, read it through the API. `paused` with a
`last_error` needs a correction and a resume. `active` without `next_run_at` is
waiting for `last_run_id` to finish, so inspect that run. `completed` is the normal
end of a one-time schedule, and `last_run_id` shows its run. Logs carry the tenant,
schedule and run IDs for each decision.

Completed one-time schedules stay until their tenant deletes them, and count toward
`SCHEDULER_MAX_SCHEDULES_PER_TENANT`. A tenant that creates many of them and gets
`schedule_limit_reached` should delete the completed ones. Raise the limit only if
it needs more at the same time. Deletion keeps the runs but releases the creation key,
so a late retry of that creation makes a new schedule.

After a lost task submission, completion, suspension or resume response,
reconcile through the supported API and replay with the original identity and
payload. A waiting suspension normally has no active lease or consumer slot.
On schema 13, `task_timeout_ms` pauses during a durable wait. Check the
suspension's own expiry for `suspension_timeout`. If a resumed task remains
queued, its remaining task budget is running. Inspect the publisher first, then the
registered definition version and RabbitMQ queue authorization.

API key revocation applies at the next authenticated HTTP request. The Go and TypeScript SDK workers
stop on a definitive credential rejection. Claimed work may recover after
its existing lease expires and consume one lost-attempt failure. Broker access is
separate. [Rotate the broker credentials](../api/administration-v1.md#rotate-broker-credentials)
to end it immediately.

## Tenant provisioning failures

Creation and rotation are safe to repeat. Repeat the request before
investigating, then use the error code.
[Response codes](../api/administration-v1.md#provision-a-tenant)

- `GET /v1/admin/tenants` shows tenants left in `provisioning` and broker users
  with `change_pending`. Nothing finishes them in the background. Repeat the
  creation with its original `Idempotency-Key`, or the rotation.
- Logs name the tenant and the failed management operation with its status, for
  example `create user: status 401`. They contain no credentials.
- An interrupted attempt can leave a RabbitMQ user behind. The next attempt
  deletes it. RabbitMQ can also apply a request late and create such a user
  again. Its password was never returned or committed, so it gives no access. To
  find leftovers, compare `rabbitmqctl list_users` with the `broker.username` of
  each tenant, and delete the others that start with `wfe-tenant-`.
- `workflow_administration_total` counts operations by outcome.
- If the original `Idempotency-Key` is lost, read it from
  `tenant_creations.idempotency_key` in PostgreSQL. It is not a secret.

During a RabbitMQ management outage existing tenants keep working. Only creation
and rotation fail.

## Broker credential read failures

A tenant reads its broker URL with `GET /v1/tenants/me/broker-credentials`.
[Response codes](../api/administration-v1.md#read-broker-credentials)

- `broker_credentials_pending` lasts until the unfinished rotation succeeds. If the
  tenant shows `change_pending` and nobody is rotating it, repeat the rotation.
- `broker_credentials_not_stored` needs one rotation. The tenant has no engine-managed
  user yet, or its password was issued before schema 17.
- `internal_error` with the log event `broker credential read failed` and
  `stored broker credentials cannot be decrypted` means that the replica has another
  `BROKER_CREDENTIALS_ENCRYPTION_KEY` than the one that stored the password. Restore the
  key, or rotate the tenant's credentials if it is lost.

The event `broker credential read processed` records `tenant_id`, `api_key_id` and the
`outcome` of each read. Logs never contain the URL.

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

The deployment owns this timeout as one RabbitMQ policy per virtual host:

| Property | Value |
| --- | --- |
| Name | `el-capitan-worker-ack-timeout` |
| Pattern | `^workflow[.]v1[.]ready[.]`, the ready queues of every tenant and definition version |
| Applies to | `quorum_queues` |
| Definition | `consumer-timeout` above twice `MAX_ATTEMPT_TIMEOUT`. Other keys are allowed. |
| Priority | Higher than every other policy for queues in the virtual host. 100 when the script creates it. |

RabbitMQ applies only the highest-priority matching policy to a queue. Because this
one matches every ready queue and outranks the rest, it also applies to queues that
are declared later. No other policy's pattern has to be examined.

`scripts/worker-ack-timeout.sh` installs the policy or confirms it, and is safe to
repeat. The broker keeps running, and its users, permissions, queues and
messages stay in place. The Compose service `broker-init` runs it with
`MAX_ATTEMPT_TIMEOUT` from `.env` before the engine starts, so `make up`,
`make infra-up` and `make demo` need no extra step.

On a shared broker, a broker administrator runs it where `rabbitmqctl` is
available. The optional arguments are the virtual host, `/` by default, and the
timeout in milliseconds. Without a timeout the script uses three times
`MAX_ATTEMPT_TIMEOUT`, but at least three hours. It rejects a timeout that is not
longer than twice `MAX_ATTEMPT_TIMEOUT`. Pass the engine's value if it differs from
the default of one hour.

```sh
MAX_ATTEMPT_TIMEOUT=90m sh scripts/worker-ack-timeout.sh /
```

The script never shortens a longer timeout or changes another policy. It fails
without changing anything in these cases:

| Failure | Resolution |
| --- | --- |
| Another queue policy has the same or a higher priority, even for unrelated queues. | Lower its priority below 100, or raise the priority of `el-capitan-worker-ack-timeout`. |
| Another policy applies to the ready queues now. | Create `el-capitan-worker-ack-timeout` by hand with that policy's settings plus `consumer-timeout`. |
| `el-capitan-worker-ack-timeout` needs a change but has other settings, or has another pattern or queue type. | Correct it by hand and keep its other settings. |

If the other policies of a shared virtual host cannot rank lower, use a separate
virtual host for El Capitan. Operator policies do not interfere, because
RabbitMQ 4.4 rejects `consumer-timeout` in them. Nothing watches the policies
afterwards. Run the script again after changing any policy.

Run these commands before the change to look for other policies, and afterwards
to check every ready queue. Add `-p <vhost>` for another virtual host.

```sh
rabbitmqctl list_policies
rabbitmqctl list_queues name type policy effective_policy_definition
```

**Set the policy before starting the workers.** RabbitMQ gives a consumer its
timeout when it subscribes. A connected worker keeps the old value until it
reconnects, even though the queue shows the new policy. Restart workers that
were already connected.

The setting needs an administrator. The engine never sets it, but it refuses to
create a tenant while the policy does not meet the contract above. The API returns
`broker_policy_missing`, and the engine log names the policy and the reason.
[RabbitMQ acknowledgement timeout](https://www.rabbitmq.com/docs/consumers#acknowledgement-timeout)

A draining worker stops receiving work at once, but RabbitMQ counts its consumer
until the held notifications are acknowledged. Unacknowledged messages on a
ready queue are normally assignments in progress.

## Upgrade workers to per-subscription capacity

The engine, database and wire protocol do not change, and old and new workers
can share a queue. Old workers still prefetch extra notifications until they are
replaced.

1. Raise the acknowledgement timeout and check it on every ready queue. Do this
   before any new worker connects.
2. Rename `Concurrency` to `ConcurrencyPerSubscription`, or `concurrency` to
   `concurrency_per_subscription`. Check that handlers multiplied by this value
   give the intended total, at most 64.
3. Replace workers gradually.

To roll back, restore the previous SDK and option. The longer broker timeout can
stay in place.

For the development stack, run `make infra-up`. It raises the timeout and keeps
tenant users, permissions and queued messages. A broker from release 0.5.0 or
earlier is [replaced once](configuration.md#upgrade-a-broker-from-release-050-or-earlier).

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
