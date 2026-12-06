# ADR 0014: Publishing transport boundary

- Status: Accepted
- Date: 2026-12-07

## Decision

The dispatch publisher owns the outbox loop. It reserves the next record,
sends a task-ready notification through `IPublishingTransport`, and records
publication only after the active session confirms delivery. A failed or
uncertain send leaves the reservation available for replay after expiry.
The reservation token stays in dispatch persistence.

A publishing transport opens a session for the registered task types. The
session reports readiness, confirms deliveries, signals when it closes, and
owns its connection resources. The publisher owns the retry interval and
closes each session before reconnecting.

The dispatch factory assembles the publisher with the private PostgreSQL and
RabbitMQ adapters. The RabbitMQ adapter under `dispatch/internal/rabbitmq`
owns dispatch topology, task-ready message encoding, flow control and publisher
confirms. It uses the shared AMQP connection and channel operations in
`platform/rabbitmq`. The Go worker SDK uses those same low-level operations.
The executable starts and joins the publisher. Admission and health checks
receive its readiness through their existing interfaces.

## Consequences

The publishing loop can be tested with a transport substitute. RabbitMQ remains
the deployed provider, and the Go worker SDK continues to consume its v1
notifications. Another provider would need an adapter and a corresponding
worker consumption path.
