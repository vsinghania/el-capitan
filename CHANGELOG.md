# Changelog

This project uses [Keep a Changelog](https://keepachangelog.com/en/1.1.0/)
and [Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.9.0]

Go and TypeScript SDK release. It is compatible with 0.7.0, apart from the TypeScript cases
noted here and under 0.8.0. Version 0.8.0 was prepared but not published, so this release also
brings its changes. The engine source at this version is released without binaries or a
container image. The worker protocol is unchanged.

### Added

- Schedules can have the type `once`, which creates a single run at `run_at` or after
  `delay`. The engine resolves a delay once, and a replay never restarts it. The run
  starts however late it is, and the schedule becomes `completed` in the same transaction.
  Changes to a completed schedule return 409 `schedule_completed`. See
  [Schedules](api/schedules-v1.md#create-a-schedule).
- The SDKs add `OnceSchedule`, `ScheduleCompleted`, `RunAt` and `Delay` in Go, and
  `OnceScheduleTiming`, `run_at` and `delay` in TypeScript. They need an engine with schema 19.

### Changed

- **Upgrade step:** migration 19 keeps existing schedules unchanged, but all engine replicas
  must stop for it. Upgrade clients before creating one-time schedules, because both SDKs
  up to 0.8.0 reject a schedule list that contains one. `ScheduleType` and `ScheduleStatus`
  have a new value, so an exhaustive TypeScript `switch` needs another case. See the
  [schema 19 notes](docs/configuration.md#upgrade-to-schema-19).
- Completed one-time schedules count toward `SCHEDULER_MAX_SCHEDULES_PER_TENANT` until they
  are deleted.

## [0.8.0]

Go and TypeScript SDK release. It is compatible with 0.7.0. The engine source at this
version is released without binaries or a container image. The worker protocol is unchanged.

### Added

- Task and workflow definitions can have an optional `display_name` for people to read. Set
  it in a registration, or change it without a new version with
  `PATCH /v1/task-definitions/{name}` and `PATCH /v1/workflow-definitions/{name}`. Lists,
  versions and registration results show the current one. Identifiers, versions, content
  hashes, pins and execution are unaffected. See
  [Display names](api/task-definitions-v1.md#display-names).
- Operators name global definitions with `PATCH /v1/admin/task-definitions/{name}` or
  `el-capitan global-definition update`. A new installation of `data.sha256` is named
  "SHA-256 Digest".
- The SDKs add `UpdateTaskDefinition`, `UpdateWorkflowDefinition`, `SetDisplayName` and
  `ClearDisplayName` in Go, and `task_definitions.update` and `workflow_definitions.update`
  in TypeScript. They need an engine with schema 18. A TypeScript test double that
  implements a definition client interface must add `update`.

### Changed

- **Upgrade step:** migration 18 is additive, but all engine replicas must stop for it.
  Existing definitions have no display name, and their registrations still replay. See the
  [schema 18 notes](docs/configuration.md#upgrade-to-schema-18).

## [0.7.0]

Go and TypeScript SDK release with breaking changes. Follow the
[migration guide](docs/sdk-0.7-migration.md). Both SDKs also add one operation. The other
entries describe the engine source at this version, which is released without binaries
or a container image. The worker protocol is unchanged.

### Added

- The OpenAPI contract documents the `HEAD` operations that the engine already served.
- `make test-bruno` runs the Bruno collection against its own disposable stack.
- `GET /v1/tenants/me/broker-credentials` returns a tenant's current broker URL to an API
  key with `can_read_broker_credentials`. Operators grant that right when they create a
  tenant or issue a key, over HTTP or with the CLI. It is off by default and for all
  existing keys. The SDKs add `GetBrokerCredentials` and `tenants.getBrokerCredentials()`.
  See [Read broker credentials](api/administration-v1.md#read-broker-credentials).

### Changed

- **Breaking, both SDKs:** product-level names say El Capitan, and task handlers are
  objects that implement `TaskHandler` instead of functions in a registration. In
  TypeScript, `WorkflowClient`, `WorkflowClientInterface`, `WorkflowWorker` and
  `WorkflowSdkError` become `ElCapitanClient`, `ElCapitanClientInterface`,
  `ElCapitanWorker` and `ElCapitanSdkError`. The Go package `workflow` becomes
  `elcapitan`. The engine, worker protocol and execution behavior are unchanged. See the
  [migration guide](docs/sdk-0.7-migration.md).
- **Upgrade step:** an engine with `BROKER_MANAGEMENT_URL` needs
  `BROKER_CREDENTIALS_ENCRYPTION_KEY` and does not start without it. `make env` adds one
  to an existing `.env`. Migration 17 is additive. Existing tenants, keys and workers are
  unaffected, but a tenant needs one broker credential rotation before it can read its
  credentials. See the [schema 17 notes](docs/configuration.md#upgrade-to-schema-17).
- Broker passwords are stored encrypted. They were not stored before. API key metadata
  includes `can_read_broker_credentials`.
- **Bruno collection:** requests are grouped by domain under `API`, and assertions moved to
  scenarios under `Tests`. Keys come from an ignored `api/bruno/.env` instead of secret
  environment variables. See the [collection guide](api/bruno/README.md).
- **Local deployment:** the default Compose project and engine service are
  `el-capitan`, and the default local image is `el-capitan:dev`. Stop the older
  project before updating; its volumes stay untouched. To reuse them set
  `COMPOSE_PROJECT_NAME=workflow-engine` and preserve the existing passwords.
  See the [upgrade notes](docs/configuration.md#upgrade-from-the-old-compose-project-name).
  API endpoints, worker credentials and SDK contracts are unchanged.
- `make up` and `docker compose up` publish PostgreSQL on `127.0.0.1` at
  `POSTGRES_PORT`, 54329 by default. Set another port if it is in use. The broker
  still needs `compose.host.yaml`. See
  [Docker Compose](docs/configuration.md#run-the-server-in-docker-compose).

## [0.6.0]

Go and TypeScript SDK release. Both SDKs add one option, described first, and change
nothing else. The other entries describe the engine source at this version, which is
released without binaries or a container image. The worker protocol is unchanged.

### Added

- Both SDKs can use plain HTTP for one exact origin outside loopback, such as an engine
  on a private container network. Set `insecure_http_origin` in
  [TypeScript](sdk/typescript/README.md#http-client) or `InsecureHTTPOrigin` in
  [Go](sdk/go/README.md#http-client), on the client and the worker. It is unset by
  default.
- `make down`, `make logs`, `make ps` and `make reset` for the Compose stack.
  `make reset` deletes its volumes after a confirmation in a terminal.
- `make smoke-platform` checks the stack with a worker in another container, in an
  isolated project.

### Changed

- **Breaking:** the server executable is `el-capitan` instead of `workflow-engine`,
  built from `./cmd/el-capitan`. In the container image it is
  `/usr/local/bin/el-capitan`, still the entrypoint with `serve` as the default
  command. Update scripts that call the old name or path, because there is no alias.
  Subcommands, flags, configuration, and the Compose project, service and volume
  names are unchanged.
- Schema 16 stores at most one unfinished broker user per tenant, in the tenant's
  broker account. Provisioning behaves as before. See the
  [upgrade steps](docs/configuration.md#upgrade-to-schema-16).
- Creating a tenant requires the policy `el-capitan-worker-ack-timeout`, with a higher
  priority than every other queue policy in the virtual host. A long timeout in a
  policy with another name no longer counts. See the
  [policy contract](docs/operations.md#rabbitmq-acknowledgement-timeout).
- `scripts/worker-ack-timeout.sh` derives the timeout from `MAX_ATTEMPT_TIMEOUT` and
  fails on policies that could override it, including those for other queues.
- The Compose broker runs the RabbitMQ management image and publishes no host port
  unless `compose.host.yaml` is added, as `make infra-up` does. `make up` runs the
  full stack with the broker at `el-capitan-rabbitmq:5672` on the `dark-platform`
  network. Existing volumes keep their data. See the
  [upgrade notes](docs/configuration.md#upgrade-a-broker-from-release-050-or-earlier).
- The Compose engine joins `dark-platform` as `el-capitan:8080`. PostgreSQL publishes
  a host port only with `compose.host.yaml`, which `make infra-up` and `make db-up`
  select. After `docker compose up` alone, `127.0.0.1:54329` is closed. See
  [Docker Compose](docs/configuration.md#run-the-server-in-docker-compose).
- PostgreSQL, RabbitMQ and the engine restart after a crash in Compose. A repeated
  `make up` keeps an unchanged engine container.
- `COMPOSE_WORKER_BROKER_URL` sets the address that workers receive when the Compose
  engine uses another broker. See
  [Docker Compose](docs/configuration.md#run-the-server-in-docker-compose).

### Removed

- The `rabbitmq-management` forwarder, `scripts/broker-management.sh` and
  `scripts/dev-broker-management.sh`. The `broker-init` service replaces them.

### Upgrade

- Stop all engine replicas and back up PostgreSQL before applying schema 16. See the
  [upgrade steps](docs/configuration.md#upgrade-to-schema-16). Workers can keep
  running.

## [0.5.0]

Go and TypeScript SDK release. Both SDKs add one operation and change nothing
else. The other entries describe the engine source at this version, which is
released without binaries or a container image. The worker protocol is unchanged.

### Added

- `POST /v1/admin/tenants` and `tenant create` provision the tenant, its RabbitMQ
  user and its first API key in one resumable operation.
- `POST /v1/admin/tenants/{id}/broker-credentials/rotate` replaces a tenant's
  RabbitMQ user and closes the old user's connections.
- `PATCH /v1/admin/tenants/{id}` suspends and reactivates a tenant. Accepted work
  of a suspended tenant finishes.
- `GET /v1/tenants/me`, Go `GetCurrentTenant` and TypeScript `tenants.current()`
  return the ID and status of the tenant that owns an API key.
- `make env` and `make infra-up` configure RabbitMQ management for local
  development without recreating the broker.

### Changed

- **Breaking:** creating a tenant requires an `Idempotency-Key` header, or
  `--idempotency-key` in the CLI. The response nests the tenant under `tenant`
  and adds `api_key` and `broker_credentials`.
- **Breaking:** creating a tenant requires the RabbitMQ management settings and a
  reachable broker. It returns 503 otherwise.
- Tenant responses add `status` and `broker`.
- Operations of a suspended tenant return 403 `tenant_suspended`.

### Upgrade

- Stop all engine replicas and back up PostgreSQL before applying schema 15. See
  the [upgrade steps](docs/configuration.md#upgrade-to-schema-15). Existing
  tenants stay active and keep their API keys and broker users.

## [0.4.0]

Go and TypeScript SDK release. Both worker SDKs change how they receive work.
The engine, database schema and worker protocol are unchanged.

### Changed

- **Breaking:** Go `WorkerOptions.Concurrency` is now
  `ConcurrencyPerSubscription`, and TypeScript `concurrency` is now
  `concurrency_per_subscription`. The value applies to each registered
  definition version instead of being shared by all of them. Handlers multiplied
  by the value cannot exceed 64. TypeScript rejects the old option.
- Workers acknowledge a notification after its attempt ends instead of after the
  claim. A saturated worker no longer holds queued work that another worker
  could run.
- Shutdown returns unclaimed notifications and keeps the broker channel open
  while active assignments finish.
- `make infra-up` and `make demo` set a three-hour acknowledgement timeout on
  the development broker with a policy. The container is not recreated, and its
  users and queues are kept.
- `scripts/worker-ack-timeout.sh` sets the same policy on other brokers.

### Upgrade

- Raise the RabbitMQ acknowledgement timeout on the ready queues before
  these workers connect. The RabbitMQ default is 30 minutes. See the
  [worker upgrade steps](docs/operations.md#upgrade-workers-to-per-subscription-capacity).
- A worker with one handler keeps its value under the new name. With several
  handlers, lower the value to keep the previous total.

## [0.3.0]

First coordinated engine, Go SDK and TypeScript SDK release. Includes durable
standalone task execution, DAG workflows, tenant isolation, worker leases and
retries, checkpoints and suspension from the earlier milestones. The HTTP API
and worker protocol remain v1.

### Added

- Cron and fixed-delay workflow schedules with overlap and misfire policies,
  activation windows, and pause and resume. See the
  [schedule API](api/schedules-v1.md). Requires the
  [schema 14 upgrade](docs/configuration.md#upgrade-to-schema-14).
- Workflow runs report `schedule_id` and `scheduled_at`, and run lists accept a
  `schedule_id` filter. Both SDKs expose the fields and the filter.
- Both SDKs create, get, list, update, pause, resume and delete schedules.
  Schedule creation, update, pause and resume are not automatically retried;
  reads and deletion retain bounded retries. See
  [public client retry rules](docs/decisions/0027-public-clients-and-http-retries.md#70-bounded-public-http-retries).
- Go and TypeScript clients support task-wide timeouts introduced in schema 12,
  including the `task_timeout` failure code.

### Changed

- The schema 13 engine pauses `task_timeout_ms` during durable suspension.
  Resume restores the remaining budget once, including for existing waits.
  Queueing and retry backoff still count. Suspension expiry remains independent.
  See the [coordinated upgrade instructions](docs/configuration.md#upgrade-to-schema-13).

### Upgrade

- Stop all engine replicas and back up PostgreSQL before applying schema 14.
  When upgrading from schema 12 or earlier, also follow the schema 13 upgrade
  requirements for worker shutdown and suspension timeout semantics.
- The schedule APIs and SDK schedule management require schema 14; existing v1
  worker operations are unchanged. Rollback from schema 14 requires restoring a
  backup. See the [configuration guide](docs/configuration.md#upgrade-to-schema-14).

## [0.2.0]

### TypeScript SDK prerelease

- Support optional `task_timeout_ms` in task definition defaults, task
  submissions, workflow node overrides and effective policies.
- Decode `task_timeout` failures. Workers receive the capped deadline through
  the existing v1 protocol. The timeout feature requires engine schema 12.

## [0.1.0]

### Added

- Durable standalone task execution and fan-out/fan-in DAG orchestration.
- Immutable task contracts and registered or inline workflow definitions.
- Tenant-scoped resources, API credentials, and RabbitMQ worker permissions.
- Transactional dispatch, persisted retries, fenced leases, and crash recovery.
- Worker checkpoints, durable suspension, and external resumption.
- Independent Go and TypeScript clients and workers using the v1 contracts.
- Docker-based deployment, operational endpoints and a cross-language demo.

### Limitations

- Consumers make external effects idempotent under at-least-once execution.
- Durable history accumulates. Automated retention and scheduling are future work.
- See [verification and known limits](docs/known-limitations.md) for the current test envelope.
