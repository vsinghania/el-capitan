# ADR 0038 — Shared platform network

Accepted. Extends [ADR 0029](0029-development-compose-server.md) and
[ADR 0037](0037-local-broker-deployment.md).

## Context

Several products run on one host, each with its own Compose project. They call the
engine over HTTP, and their workers consume from its broker. Host ports are a poor
contract for that. They collide, and `127.0.0.1` means something else in a container.

## Decision

**Two names on `dark-platform`.** Other products reach the engine at
`el-capitan:8080` and the broker at `el-capitan-rabbitmq:5672`. The broker is the only
backing service there, because workers connect to it directly with the restricted
credentials of their tenant. PostgreSQL, migrations and initialization stay on the
project's network.

**One published port.** `compose.yaml` publishes only the engine's HTTP port, on
loopback. `compose.host.yaml` adds loopback ports for PostgreSQL and the broker and
takes everything off `dark-platform`. Development on the host, tests and the demo use
it, so they never claim the shared names.

**Private names for backing services.** Docker answers to a Compose service name on
every network of the container, and a name can exist on several of them. With another
product's `postgres` on `dark-platform`, the engine resolved that one instead of its
own. It therefore uses `el-capitan-private-postgres` and `el-capitan-private-rabbitmq`.

**Failures stay visible.** Long-running services restart unless stopped. `migrate` and
`broker-init` never restart, so their failure stops the start of the engine.

**Deleting data needs a person.** `make down` keeps the volumes. `make reset` deletes
them after the project name is typed in a terminal. Neither touches `dark-platform`.

## Consequences

- PostgreSQL is no longer published by `docker compose up` alone. Use `make infra-up`
  or `make db-up`.
- Traffic on `dark-platform` is not encrypted. Every container on it can reach the
  engine, AMQP and the Management API, and needs credentials for each.
- The SDKs reject plain HTTP to `el-capitan`, since it is not a loopback address.
  Release 0.6.0 adds an option, off by default, that permits one exact origin.
  Set it to `http://el-capitan:8080` in the [TypeScript](../../sdk/typescript/README.md#http-client)
  or [Go](../../sdk/go/README.md#http-client) SDK.
- The Compose service names also resolve on `dark-platform`. The engine service is
  now `el-capitan`; the broker's generic `rabbitmq` name also resolves there but
  is not a cross-product contract.

## Alternatives

- The engine service initially retained its old name for compatibility. The later
  rename to `el-capitan` updates the scripts and documentation and requires stopping
  the previous Compose project before starting the renamed stack.
- Joining the networks of the other projects: each product would need to know the
  others' projects.
