# ADR 0013: Named dispatch and worker ownership

- Status: Accepted
- Date: 2026-12-06
- Phase: D0.1 phase 3

## Decision

The [worker protocol](../../api/worker-v1.md) defines the v1 wire format and
failure semantics. Worker registration is stateless. Each process supplies a
distinct worker ID and declares its supported types. The service checks those
types against the durable definition registry, including types removed from
admission configuration. A claim always presents the notification's task type.

The service reserves unpublished outbox rows for a bounded interval, then
publishes outside the database transaction. It marks delivery only after a
positive RabbitMQ confirm with no mandatory return. RabbitMQ sends returns before
confirms for unroutable mandatory publications. See [RabbitMQ publisher confirms](https://www.rabbitmq.com/docs/confirms). Reservation tokens fence
markers written by an earlier publisher. Failure between confirmation and marking
can produce duplicate notifications. PostgreSQL serializes claims on the named
task and permits one attempt per dispatch.

A stable request ID makes a lost claim response replayable while its attempt
remains current and unexpired. Worker ID, attempt ID and fencing token jointly
identify ownership. Completion is atomic with the task and job transition. An
identical completion can be replayed after commit, including after its deadline.
A fresh completion must pass the ownership and database-time checks.

Phase 3 uses the accepted attempt timeout as a fixed ownership window. Handler
errors end the job with a fixed public error code. Phase 4 adds renewable leases,
retry classification and scheduling, expired-attempt recovery and reconciliation
of stranded dispatches. Phase 3 can leave work running after a worker dies.

The schema upgrade preserves accepted jobs and their outbox entries. Deploy
with the old executable stopped, run the explicit migration, then start the
new service. Rollback to phase 2 after execution would discard attempt history
and is blocked by the down migration once any attempt exists.

[ADR 0015](0015-durable-execution-lifecycle.md) extends the ownership contract
with renewable leases, retry classification, recovery and reconciliation.
