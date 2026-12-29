# ADR 0037 — Local broker deployment

Accepted. Extends [ADR 0029](0029-development-compose-server.md) and replaces the
local broker setup of [ADR 0035](0035-late-acknowledgement-and-subscription-capacity.md)
and [ADR 0036](0036-tenant-provisioning.md).

## Context

Tenant provisioning needs the RabbitMQ Management API. To leave existing
development brokers untouched, a second container forwarded the management port and
`make infra-up` changed the running broker with `docker exec`. A plain
`docker compose up` did neither, so its engine could accept workers without the
acknowledgement timeout they need.

Recreating a broker container used to lose its data. RabbitMQ stores data under
the node name, which contained the container ID.

## Decision

**One broker service.** It runs the official management image at the same RabbitMQ
version. The engine calls the Management API over the private project network.

**A stable node name.** The service has a fixed hostname. Its entrypoint keeps the
node name of a volume that an earlier release wrote, so users, queues and messages
survive the one-time replacement of the container. It refuses to start if the volume
holds several nodes, because starting either would hide the data of the other. The
operator then selects one with `BROKER_NODE_HOST`. A name that a used volume does not
contain is rejected for the same reason.

**Initialization is a service.** `broker-init` runs once per start, creates the
management identity and installs the
[ready queue policy](../operations.md#rabbitmq-acknowledgement-timeout). The engine
starts only after it succeeded. `make infra-up` and `make demo` use the same service.

**Nothing published by default.** Workers of other products connect to
`el-capitan-rabbitmq:5672` on the external Docker network `dark-platform`.
`compose.host.yaml` selects the other mode: AMQP and management on loopback, for
processes on the host, and no membership in `dark-platform`. Development
infrastructure, tests and the demo use it.

## Consequences

- `docker compose up` needs the `dark-platform` network. `make up` creates it.
- Changing between the two modes recreates the broker container and keeps its data.
- The engine no longer starts in Compose while the broker is down. A running engine
  still tolerates broker outages.
- The Management API listens on every network of the broker, so containers on
  `dark-platform` can reach it. Only the engine has credentials for it.
- The broker containers mount `scripts/` from the checkout, which must stay in place
  for a restart.

## Alternatives

- Enabling the plugin in the running container, as before: the change is lost when
  the container is replaced, and the port still needs a forwarder.
- Pinning the old container ID as the hostname in `.env`: a plain
  `docker compose up` without that step would start an empty broker.
- Renaming the stored node: quorum queues contain the node name.
