# ADR 0015 — Durable execution lifecycle

Accepted for D0.1 Phase 4. Extends ADRs 0003, 0013 and 0014.

## State and ownership

Admission, retry activation and claim run in separate transactions. Admission
and retry activation each write one current outbox dispatch with the task state.
Only that dispatch can create an attempt. Claim consumes one attempt and assigns
its number as the fencing token. Claim replay needs the original worker and
request IDs and a still-valid attempt.

All execution mutations lock the task first. Authority is sampled with
PostgreSQL `clock_timestamp()` after the lock. Heartbeats renew up to the fixed
attempt deadline and cannot shorten an existing lease if service settings
change. A deadline takes precedence when both clocks expire. Completions with a
matching committed fingerprint replay successfully across subsequent attempts.

Jobs and tasks transition together from queued to running, then to succeeded,
failed or retry_wait. An attempt records succeeded, failed, lease_expired or
timed_out. Retry decisions use the acceptance-time policy snapshot. Retryable
failures and expiry persist eligibility using whole-millisecond full jitter,
uniformly selected from zero through the capped exponential delay inclusive.
The first retry uses the base delay. Exhaustion is visible as `attempts_exhausted`
on the job, with the original reason retained on the attempt. A retry creates
a fresh dispatch but leaves attempt creation to the claimant.

## Dispatch reconciliation

PostgreSQL sweepers repair confirmed but unclaimed current dispatches after a
stale-age threshold. They reset the existing publication marker while retaining
the last confirmation, replay count and next cooldown anchor. Each replay uses
the same dispatch and existing reservation fence. Replays increase cooldown
exponentially up to eight times the configured stale age. Each instance considers
a bounded batch per scan. Long backlogs can accumulate duplicates at that
bounded rate until workers claim them.
Execution locks task before outbox. The publisher owns outbox-only transactions.

A backlog can resemble a lost notification. Reconciliation may duplicate
legitimate queued deliveries, including after a quarantine. Delivery repair
depends on eventual infrastructure availability and compatible worker capacity.
There is no broker-specific quarantine consumer.

## Upgrade and protocol

Stop Phase 3 service and workers before applying migration 4. Upgrade the
service and worker SDK together. The v1 AMQP envelope and existing HTTP paths
are unchanged. Workers now use server-relative claim/heartbeat timing. A Phase 3
worker cannot renew ownership. Legacy `handler_failed` remains permanent and
preserves existing completion fingerprints. New SDKs use `retryable_failure`
for unclassified errors, `permanent_failure` for explicit permanent errors,
`invalid_result` for invalid output and `handler_panicked` for panics.

The migration retains each task's original outbox dispatch and verifies the
Phase 3 state relationship. Existing attempts receive their original deadline as
lease expiry. Existing owners never gain time past their original deadline.
Migration rollback is refused because Phase 3 cannot represent the durable
lifecycle state. Keep a database backup for a coordinated pre-upgrade restore.
