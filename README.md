# El Capitan

An open-source, durable, multi-tenant workflow orchestration engine for distributed tasks and DAG-based workflows. Run the Go server and scale your Go and TypeScript workers independently.

[![CI](https://github.com/vsinghania/el-capitan/actions/workflows/ci.yml/badge.svg)](https://github.com/vsinghania/el-capitan/actions/workflows/ci.yml) [![Apache 2.0](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)

## Why El Capitan?

El Capitan coordinates tasks that need to survive worker crashes, delayed dependencies, and temporary infrastructure failures. Your workers supply the business logic. The server stores which steps are ready, who owns each attempt, and what to do after a failure. One workflow can use handlers written in both Go and TypeScript.

- Submit standalone tasks or DAGs from immutable, versioned task contracts. Register workflow definitions or submit an inline graph.
- Schedule workflows with cron, fixed-delay intervals or a single time or delay. Runs use the same execution path and history as submitted workflows.
- Isolate task and run state by tenant. Authenticate HTTP calls and scope RabbitMQ worker credentials to tenant queues.
- Admit work and record pending dispatch in a single PostgreSQL transaction. Publish notifications through a transactional outbox.
- Use leases, heartbeats, and fencing for ownership. Persist retry eligibility, checkpoints, suspensions, and external resume input.
- Inspect tasks, attempts, runs, and suspensions over HTTP. Use health, readiness, metrics, and structured logs to operate the service.

## Architecture

```mermaid
flowchart LR
    Client["Go / TypeScript clients"] -->|Authenticated HTTP| Engine["El Capitan server"]
    Engine <--> DB[("PostgreSQL")]
    Engine -->|Confirmed outbox notifications| MQ["RabbitMQ"]
    MQ --> Workers["Your Go / TypeScript workers"]
    Workers -->|Claim, renew, checkpoint, complete| Engine
```

PostgreSQL holds the authoritative workflow and attempt state. RabbitMQ delivers task notifications. The server validates definitions, advances DAGs, and recovers work. SDK clients register, submit, and inspect. Consumer-owned workers claim tasks and run handlers.

## Quick start

From a checkout, install Docker with Compose v2, Go 1.27.5 or later, Node.js 22 or later, npm, make, and OpenSSL. Then run:

```sh
make demo
```

The demo builds the server, starts PostgreSQL and RabbitMQ, migrates the database, and waits for readiness. It generates local credentials, creates a demo tenant with restricted RabbitMQ permissions, and runs this workflow:

```text
                      Validate input (Go)
                      /                 \
          Process data (Go)         Generate checksum (TypeScript)
                      \                 /
                     Aggregate results (Go)
```

The final output includes the uppercase text and the SHA-256 digest of the original input. Every run creates a fresh tenant and workflow run. The demo shuts down its workers and disposes of per-run credentials when it finishes. The containers only expose loopback ports. The host Go and Node.js toolchains build and run the sample workers.

The demo keeps its database and broker volumes. Use `make demo-stop` to stop its Compose project and retain the data. Override `DEMO_HTTP_PORT`, `DEMO_POSTGRES_PORT`, or `DEMO_RABBITMQ_PORT` if ports 8089, 54339, or 56739 are in use. The demo stores its local infrastructure credentials in the ignored `.env.demo` file.

For a development server without the sample workflow, run `make env up`. Containers of other products reach it at `el-capitan:8080` and its broker at `el-capitan-rabbitmq:5672` on the Docker network `dark-platform`. `make down` stops it and keeps the data. To run the engine or workers on the host instead, use `make env infra-up`. See the [configuration guide](docs/configuration.md#run-the-server-in-docker-compose).

## SDKs

| SDK | HTTP client and worker |
| --- | --- |
| Go | [Go SDK and runnable examples](sdk/go/README.md) |
| TypeScript | [Node.js ESM SDK and runnable examples](sdk/typescript/README.md) |
| HTTP | [OpenAPI](api/openapi.json) and [worker protocol v1](api/worker-v1.md) |

Both SDKs implement the same public contracts. The guides cover installation
from a checkout and from a release.

SDK 0.9.0 adds one-time schedules, which need an engine with
[schema 19](docs/configuration.md#upgrade-to-schema-19), and display names for definitions,
which need [schema 18](docs/configuration.md#upgrade-to-schema-18). Upgrade every client that
reads schedules before you create a one-time schedule. SDK 0.7.0 renamed the client and
worker types and turned task handlers into objects. To upgrade from an earlier version,
follow the [migration guide](docs/sdk-0.7-migration.md). Reading a
tenant's broker credentials needs an engine with
[schema 17](docs/configuration.md#upgrade-to-schema-17). The lookup of the tenant that owns an API key needs an engine
built from the `v0.5.0` source or later. The other operations also work with engine
0.3.0. When upgrading workers from SDK 0.3.0 or earlier, first
follow the [0.4.0 upgrade steps](docs/operations.md#upgrade-workers-to-per-subscription-capacity).
After the release is published, install the SDKs with:

```sh
go get github.com/vsinghania/el-capitan/sdk/go@v0.9.0
npm install https://github.com/vsinghania/el-capitan/releases/download/typescript-sdk-v0.9.0/el-capitan-sdk-0.9.0.tgz
```

See the [release guide](docs/release.md) and [schema 19 upgrade](docs/configuration.md#upgrade-to-schema-19).
To onboard a tenant, see [tenant administration](api/administration-v1.md#provision-a-tenant).

## Execution guarantees

Accepted tasks and workflow runs survive process restarts when PostgreSQL retains its data. Expired ownership can be reassigned. Fencing prevents a superseded attempt from overwriting a newer one. An idempotency key lets a caller safely replay an eligible request with its original payload.

Task delivery and handler execution can happen more than once, including after
a crash or lease loss. Recovery depends on the configured execution policy,
remaining attempts, and the availability of PostgreSQL, RabbitMQ, and workers.
Make external effects idempotent using a stable operation identity that survives
retries and worker restarts.

The server polls for expired suspensions every second by default. Set
`EXECUTION_SUSPENSION_EXPIRY_INTERVAL` independently of `EXECUTION_RECOVERY_INTERVAL`.
If you customized recovery polling before upgrading, set both values to keep
the same cadence for suspension expiry.

## Documentation

- [Architecture](docs/architecture.md), [implementation status](docs/implementation.md), and [decision records](docs/decisions/)
- [Configuration and TLS](docs/configuration.md), [operations](docs/operations.md), and [tenant and broker provisioning](api/administration-v1.md)
- [Fault and recovery verification](docs/reliability.md) and [local performance baseline](docs/performance-baseline.md)
- [Workflow schedules](api/schedules-v1.md)
- [Known limitations](docs/known-limitations.md) and [roadmap](docs/plan.md)
- [Versioning and release verification](docs/release.md)

El Capitan is early-stage infrastructure. The verification covers local durable-state and recovery scenarios. Deployments should plan for database history growth, since automated retention is not available.

## Contributing and license

See [CONTRIBUTING.md](CONTRIBUTING.md) for development and review, and [SECURITY.md](SECURITY.md) for private vulnerability reporting.

El Capitan is licensed under the [Apache License 2.0](LICENSE).
