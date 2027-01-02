# Configuration and development initialization

## Configuration

El Capitan reads environment variables. `make env` generates a private,
ignored `.env`. See [the template](../.env.example) for defaults and units.

| Setting | Use |
| --- | --- |
| `DATABASE_URL` | PostgreSQL 18 URL for all engine commands. |
| `DATABASE_TIMEOUT`, `MIGRATION_TIMEOUT`, `DATABASE_MAX_OPEN_CONNS`, `DATABASE_MAX_IDLE_CONNS` | Connection, migration and pool bounds. |
| `BROKER_URL` | Trusted AMQP or AMQPS publisher credentials for `serve`. Required as configuration. A reachable broker is unnecessary for startup or admission. The publisher reconnects in the background. |
| `BROKER_MANAGEMENT_URL` | RabbitMQ Management API with the username and password of a management user. Enables [tenant provisioning](#automatic-tenant-provisioning). |
| `BROKER_MANAGEMENT_ALLOW_INSECURE` | Permits plain HTTP to a management host other than loopback. Defaults to false. |
| `BROKER_MANAGEMENT_TIMEOUT` | Limit for all broker requests of one creation or rotation. Default 3s, from 2s to 1m, and shorter than `HTTP_REQUEST_TIMEOUT`. A rotation takes at least one second of it. Raise it if RabbitMQ has many connections to close. |
| `WORKER_BROKER_URL` | AMQP or AMQPS address returned to workers, without credentials. Defaults to the address of `BROKER_URL` and must use its virtual host. |
| `BROKER_CREDENTIALS_ENCRYPTION_KEY` | Encrypts the broker passwords in PostgreSQL. Required with `BROKER_MANAGEMENT_URL`. 64 hexadecimal characters, for example from `openssl rand -hex 32`. See [how to keep it](#broker-credential-encryption-key). |
| `HTTP_ADDRESS`, `HTTP_TLS_CERT_FILE`, `HTTP_TLS_KEY_FILE` | HTTP listener and direct TLS. Non-loopback addresses require a certificate and key by default. |
| `HTTP_ALLOW_INSECURE` | Explicit opt-in for plain HTTP on a non-loopback address. Defaults to false. The development Compose service enables it and publishes the port on host loopback. |
| `HTTP_REQUEST_TIMEOUT`, `HTTP_SHUTDOWN_TIMEOUT` | HTTP request and server drain bounds. |
| `DEFAULT_MAX_ATTEMPTS`, `DEFAULT_MAX_SUSPENSIONS`, `DEFAULT_ATTEMPT_TIMEOUT`, `DEFAULT_RETRY_BASE`, `DEFAULT_RETRY_CAP` | Defaults for new definition registrations. Persisted definitions supply admission defaults. |
| `MAX_ATTEMPTS`, `MAX_SUSPENSIONS`, `MAX_ATTEMPT_TIMEOUT`, `MAX_TASK_TIMEOUT`, `MAX_RETRY_CAP` | Hard limits for new version registrations and task admissions. Existing submission replays use their original snapshot. Raise the [RabbitMQ acknowledgement timeout](operations.md#rabbitmq-acknowledgement-timeout) before raising `MAX_ATTEMPT_TIMEOUT`. |
| `EXECUTION_LEASE`, `EXECUTION_HEARTBEAT_INTERVAL` | Ownership lease and suggested worker heartbeat. Heartbeats cannot exceed one third of the lease interval. |
| `ORCHESTRATION_POLL_INTERVAL_MS` | Delay after each event discovery pass, including an unsuccessful pass. Default 250 ms. |
| `ORCHESTRATION_BATCH_SIZE` | Maximum candidates discovered per pass. Default 100, range 1–1,000. |
| `ORCHESTRATION_RETRY_BASE_MS`, `ORCHESTRATION_RETRY_CAP_MS` | Base and cap for exponential retry with full jitter. Defaults 250 ms and 60,000 ms. The cap must be at least the base. |
| `ORCHESTRATION_DISCOVERY_TIMEOUT_MS` | Deadline for one event discovery pass, including the backlog sample. Default 5,000 ms. |
| `ORCHESTRATION_EVENT_TIMEOUT_MS` | Deadline for one event processing transaction, including lock waits and commit. Default 10,000 ms. |
| `ORCHESTRATION_RETRY_WRITE_TIMEOUT_MS` | Deadline for recording failure and retry eligibility after an event transaction fails. Default 5,000 ms. |
| `SCHEDULER_TRIGGER_POLL_INTERVAL_MS`, `SCHEDULER_TRIGGER_BATCH_SIZE` | Delay after each pass over due and ended schedules, and the maximum of each per pass. Defaults 1,000 ms and 100. Batch range 1–1,000. |
| `SCHEDULER_RECONCILE_POLL_INTERVAL_MS`, `SCHEDULER_RECONCILE_BATCH_SIZE` | Delay after each pass over finished interval runs, and its maximum. Defaults 1,000 ms and 100. Batch range 1–1,000. |
| `SCHEDULER_MISFIRE_GRACE_MS` | How late a cron occurrence can start and still be on time. One-time schedules start however late they are. Default 60,000 ms. At least twice the trigger interval. |
| `SCHEDULER_MAX_SCHEDULES_PER_TENANT` | Schedules a tenant can hold, counting paused, expired and completed ones. Default 100, range 1–100,000. Lowering it keeps existing schedules. |
| `EXECUTION_RECOVERY_INTERVAL`, `EXECUTION_RETRY_INTERVAL`, `EXECUTION_RECONCILE_INTERVAL`, `EXECUTION_SUSPENSION_EXPIRY_INTERVAL` | Independent delays after each scan. Defaults are 1s, 1s, 5s and 1s respectively. Use whole milliseconds from 1ms through 24h. |
| `EXECUTION_RECONCILE_STALE_AGE`, `EXECUTION_BATCH_SIZE` | Dispatch reconciliation eligibility age and the batch size shared by all four loops. |

Each worker uses the tenant's API key and restricted AMQP credentials.
The examples read `WORKFLOW_API_KEY`, `BROKER_URL`, `WORKFLOW_SERVICE_URL`
and `WORKER_ID`. The Go SHA-256 worker also reads `WORKFLOW_INSECURE_HTTP_ORIGIN`,
the [only plaintext origin](../sdk/go/README.md#http-client) it accepts outside
loopback. Set worker credentials separately from the engine's
`.env`. Use HTTPS for remote clients and workers, AMQPS with certificate verification
for broker connections, and PostgreSQL TLS with server identity verification
(`sslmode=verify-full`) over untrusted networks. Keep separate database,
broker publisher, tenant worker and operator credentials. Inject secrets from
the deployment environment. The loopback Compose stack and `make demo` use
development-only local credentials and plaintext listeners.

Orchestration and scheduler settings with the `_MS` suffix accept whole milliseconds from
1 to 86,400,000. Use the same scheduler settings on every replica. The orchestration processor runs with `serve` and uses the same connection
pool as the API. Each engine replica can run its processor against the same
PostgreSQL database.

A processing timeout rolls back uncommitted changes and schedules a retry
under a fresh deadline. A retry write timeout leaves the event pending for
later discovery. The processor logs deadline failures as `operation_timeout`.
Service shutdown cancels in-flight operations and leaves unacknowledged
events available for recovery.

## Automatic tenant provisioning

`serve` and `tenant create` need the RabbitMQ
[management plugin](https://www.rabbitmq.com/docs/management) and a user for it.
Without `BROKER_MANAGEMENT_URL` the server starts and serves existing tenants,
but creating a tenant or rotating its credentials returns 503
`broker_not_configured`. An incomplete or invalid configuration stops startup.

Prepare a shared broker once, with administrator access:

```sh
rabbitmq-plugins enable rabbitmq_management
rabbitmqctl add_user provisioner
rabbitmqctl set_user_tags provisioner administrator
MAX_ATTEMPT_TIMEOUT=1h sh scripts/worker-ack-timeout.sh /
```

- RabbitMQ requires the `administrator` tag to manage users. Use a separate user
  from `BROKER_URL`, which startup enforces, and give it no queue permissions.
- Use HTTPS for the management URL. Certificates are verified against the system
  trust store, and redirects are not followed.
- Every replica needs the same values.
- A proxy in front of the management API must not repeat requests by itself. A
  repeated write could restore a user after its rotation.
- The engine only reads broker policies. It refuses to activate a tenant unless the
  deployment's [ready queue policy](operations.md#rabbitmq-acknowledgement-timeout)
  is installed, sets `consumer-timeout` above twice `MAX_ATTEMPT_TIMEOUT` and
  outranks every other queue policy of the virtual host.

### Broker credential encryption key

The engine stores each issued broker password encrypted with
`BROKER_CREDENTIALS_ENCRYPTION_KEY`, so that a tenant can
[read its credentials](../api/administration-v1.md#read-broker-credentials).

- `make env` generates the key once and never replaces it.
- Keep it in the secret manager, apart from the database and its backups. Both
  together reveal the passwords.
- Every replica and every `tenant create` command needs the same key. The engine
  cannot detect a different one at startup.
- If the key is lost or changed, workers keep running, but reading credentials that
  were stored before returns 500. [Rotate](../api/administration-v1.md#rotate-broker-credentials)
  each tenant's credentials to store them with the new key. This disconnects its workers.

## Run the server in Docker Compose

| Mode | Start | Reachable from the host | On `dark-platform` |
| --- | --- | --- | --- |
| Platform, for other products in containers | `make env up` | The HTTP API at `127.0.0.1:8080` and PostgreSQL at `127.0.0.1:$POSTGRES_PORT` | `el-capitan:8080` and `el-capitan-rabbitmq:5672` |
| Host, for an engine, workers or tests on the host | `make env infra-up`, then `make migrate serve` | PostgreSQL at `POSTGRES_PORT`, AMQP at `RABBITMQ_PORT` and management at `RABBITMQ_MANAGEMENT_PORT`, all on `127.0.0.1` | Nothing |

`make env` generates the credentials in `.env` once and keeps existing values. The
generated passwords are hexadecimal. Others may need percent-encoding in the URLs,
including `COMPOSE_DATABASE_URL` and `COMPOSE_BROKER_URL` for the containers.
Run it again after an update. It adds settings that are missing, such as
`BROKER_CREDENTIALS_ENCRYPTION_KEY`, without which Compose stops with an error.

| Command | Effect |
| --- | --- |
| `make up` | Creates `dark-platform` if needed, builds the image, applies migrations and waits until the engine is ready. Fails with the container states otherwise. Safe to repeat. |
| `make ps`, `make logs` | Show the containers, or follow their logs. |
| `make down` | Removes the containers and the private network. Keeps the volumes and `dark-platform`. |
| `make reset` | Also deletes the PostgreSQL and RabbitMQ volumes. Asks for the project name and refuses to run without a terminal. |

To run the engine container with workers on the host, use
`docker compose -f compose.yaml -f compose.host.yaml up -d --build --wait`.
Both modes share the project and its volumes. Run `make down` before changing the
mode. The data stays.

`make up` creates `dark-platform` if it is missing. If Docker has no free address
range for it, create it first with `docker network create --subnet <range> dark-platform`.

### Upgrade from the old Compose project name

The default Compose project and engine service are now `el-capitan` and the
local image is `el-capitan:dev`. Older checkouts used `workflow-engine`.
Stop the old project before starting the renamed stack, preferably with
`make down` before updating the checkout. If already updated, run
`docker compose -p workflow-engine down --remove-orphans` from this checkout
(with `compose.host.yaml` as well if that was the mode in use).
Neither command deletes volumes.

The new project uses `el-capitan_postgres_data` and
`el-capitan_rabbitmq_data`. It starts with fresh data by default; the old
volumes are not deleted or automatically migrated. To reuse the old data,
set `COMPOSE_PROJECT_NAME=workflow-engine` in `.env` before running
`make up` and keep the existing database and broker credentials. The service
is still named `el-capitan`. Keep that project setting for subsequent Make
commands. Do not run both projects together under the same network aliases
or host ports.

### Connect another product

Provision the tenant with the CLI in the engine's container. It needs no Go
toolchain on the host.

```sh
docker compose exec el-capitan el-capitan operator-key create --name platform-admin
docker compose exec el-capitan el-capitan builtin install
docker compose exec el-capitan el-capitan tenant create \
  --name agentic-verse --idempotency-key agentic-verse \
  --initial-api-key-can-read-broker-credentials
```

`tenant create` prints `api_key.key` and `broker_credentials.url` once. With the last
flag the product needs only the API key and can
[read the broker URL](../api/administration-v1.md#read-broker-credentials) itself. The
[HTTP operation](../api/administration-v1.md#provision-a-tenant) with the operator
key does the same. The built-in definitions are optional.

| Caller | Engine | Broker |
| --- | --- | --- |
| Operator, Bruno or a script on the host | `http://127.0.0.1:8080` | None |
| Container on `dark-platform`, and any address that another product stores | `http://el-capitan:8080` | `broker_credentials.url`, which has the address `el-capitan-rabbitmq:5672` and is already percent-encoded |

Give workers only these restricted credentials. The publisher and management
identities stay in the engine's settings. The other product declares
`dark-platform` as an external network in its own Compose file. It should address its
own services on that network by unique names, because Docker also resolves the
service names of other products there.

The SDKs accept plain HTTP only for loopback addresses by default. Permit this one
address with `InsecureHTTPOrigin` in the [Go SDK](../sdk/go/README.md#http-client) or
`insecure_http_origin` in the [TypeScript SDK](../sdk/typescript/README.md#http-client),
set to `http://el-capitan:8080`. The option needs SDK 0.6.0 or later. Earlier releases
need a relay on the loopback interface of their own container.

### Startup and upgrades

The one-shot `broker-init` container creates the management identity and sets the
[RabbitMQ acknowledgement timeout](operations.md#rabbitmq-acknowledgement-timeout)
from `MAX_ATTEMPT_TIMEOUT` in `.env`. The migration container applies migrations to
PostgreSQL. The server starts after both succeed, and Compose checks its `/readyz`
endpoint. Use `docker compose logs broker-init migrate el-capitan` to inspect
startup.

If one of them fails, the engine does not start and `make up` fails. PostgreSQL,
RabbitMQ and the engine restart after a crash or a Docker restart. The one-shot
containers do not, but every `make up` runs them again with the current image.

`make up` migrates the database while an earlier engine container is still running.
If the [upgrade notes](#upgrade-to-schema-19) require stopped replicas, run
`docker compose stop el-capitan` first. Migrations do not promise an upgrade
without downtime.

The engine reaches PostgreSQL at `el-capitan-private-postgres:5432`, and RabbitMQ at
`el-capitan-private-rabbitmq:5672` and `:15672`. These names exist only on the
project's own network.
Set `COMPOSE_DATABASE_URL` or `COMPOSE_BROKER_URL` in `.env` to override the
container URLs, for example if the database has a different name or credentials
need percent-encoding. `WORKFLOW_HTTP_PORT` changes the host port from 8080.

To use another broker, set all three addresses:

| Variable | Address |
| --- | --- |
| `COMPOSE_BROKER_URL` | AMQP for the engine, with the publisher's credentials and the virtual host. |
| `COMPOSE_BROKER_MANAGEMENT_URL` | Management API of the same broker, with the management identity. |
| `COMPOSE_WORKER_BROKER_URL` | AMQP address that workers receive, without credentials. It needs the virtual host of `COMPOSE_BROKER_URL`, which startup checks. |

Compose stops with an error if `COMPOSE_BROKER_MANAGEMENT_URL` is set without
`COMPOSE_WORKER_BROKER_URL` while `.env` still has the local broker's
`RABBITMQ_MANAGEMENT_PASSWORD`. Without that password workers receive the address in
`COMPOSE_BROKER_URL`. `broker-init` prepares only the local broker, so
[prepare the other one](#automatic-tenant-provisioning) yourself. Set
`COMPOSE_WORKER_BROKER_URL` also if the local broker uses another virtual host than `/`.

See [ADR 0029](decisions/0029-development-compose-server.md) for the listener
and migration setup, [ADR 0037](decisions/0037-local-broker-deployment.md) for
the broker and [ADR 0038](decisions/0038-shared-platform-network.md) for the shared
network. `make smoke-platform` checks this mode in an isolated project.

### Upgrade a broker from release 0.5.0 or earlier

The next `make infra-up` or `make up` replaces the RabbitMQ container once and
removes the former `rabbitmq-management` forwarder. Workers reconnect. The new
container keeps the node name stored in the `rabbitmq_data` volume, so users,
passwords, queues and messages stay.

Back up the volume first if its messages matter. Stop the broker so that the copy is
consistent:

```sh
docker compose stop rabbitmq
rabbitmq_volume=$(docker compose config --format json | jq -r '.volumes.rabbitmq_data.name')
docker run --rm -v "$rabbitmq_volume:/data:ro" -v "$PWD":/backup alpine \
  tar czf /backup/rabbitmq-data.tgz -C /data .
```

A volume can hold several nodes if its container was recreated before. The broker
then refuses to start and names them. Only the most recently used node has
current data, usually the one with the newest files in
`/var/lib/rabbitmq/mnesia`. Set `BROKER_NODE_HOST` in `.env` to the part of its name
after `rabbit@`. The data of the other nodes stays in the volume. A name that the
volume does not contain is rejected, unless the volume is empty.

To return to an earlier release, restore its files and set the `hostname` of its
`rabbitmq` service to the same value. Otherwise it starts an empty node.

The optional `task_timeout_ms` policy has no default. `MAX_TASK_TIMEOUT` bounds
new definitions and admissions in whole milliseconds from 1ms through 24h.
The default ceiling is 24h. Lowering it preserves accepted tasks and matching
replays. See [overall task timeout](../api/tasks-v1.md#overall-task-timeout).

## Upgrade to schema 19

Migration 19 adds [one-time schedules](../api/schedules-v1.md#create-a-schedule): a nullable
`run_at` column, the type `once` and the status `completed`. Existing schedules, their due
times and their creation keys stay as they are.

1. Upgrade every client that lists or reads schedules before anyone creates a one-time
   schedule. Both SDKs up to 0.8.0 reject a response, including a whole list page, that
   contains `once` or `completed`. Clients of tenants without one-time schedules are
   unaffected.
2. Back up PostgreSQL and stop all engine replicas. A schema 18 server does not start
   against schema 19, so no old scheduler can read a new row. Workers can keep running and
   reconnect.
3. Run `make migrate startup-check`, then start the new revision.

Migration 19 briefly locks `workflow_schedules` while it checks the existing rows.

The down migration refuses to run while one-time schedules exist, including completed ones.
No engine command runs it. Delete those schedules through the API first, which keeps their
runs. Then stop all replicas, apply the script by hand and set the version to 18.

## Upgrade to schema 18

Migration 18 adds an optional [display name](../api/task-definitions-v1.md#display-names)
to task and workflow definitions. Existing definitions have none until someone sets it.
Versions, content hashes, registration keys and fingerprints stay as they are, so earlier
registrations still replay. Clients and workers need no change.

1. Back up PostgreSQL and stop all engine replicas. A schema 17 server does not start
   against schema 18. Workers can keep running and reconnect.
2. Run `make migrate startup-check`, then start the new revision.

`builtin install` does not name a built-in that is already installed. An operator can
[name it](../api/administration-v1.md#name-a-global-definition).

The down migration deletes the display names. No engine command runs it. Stop all
replicas, apply the script by hand and set the version to 17. A registration that supplied
a display name then conflicts when its key is sent again without one.

## Upgrade to schema 17

Migration 17 adds the encrypted broker password to each tenant's broker account and
`can_read_broker_credentials` to its API keys. It changes no existing value. Tenants,
API keys, broker users and connected workers continue as before.

1. Add `BROKER_CREDENTIALS_ENCRYPTION_KEY` to the engine's settings if
   `BROKER_MANAGEMENT_URL` is set. `make env` does this for the local setup. Without it
   the new revision does not start.
2. Back up PostgreSQL and stop all engine replicas. A schema 16 server does not start
   against schema 17. Workers can keep running and reconnect.
3. Run `make migrate startup-check`, then start the new revision.

No existing key can read broker credentials, and no existing password is stored. To
use the new operation for an existing tenant:

1. Issue an API key with `can_read_broker_credentials`.
2. [Rotate the broker credentials](../api/administration-v1.md#rotate-broker-credentials)
   when its workers can be restarted. Until then the operation returns 409
   `broker_credentials_not_stored`.

The down migration deletes the stored passwords and the rights of the keys. No engine
command runs it. Stop all replicas, apply the script by hand and set the version to 16.

## Upgrade to schema 16

Migration 16 moves the unfinished broker user of each tenant into its broker
account and drops `tenant_broker_users`. Issued users, unfinished attempts, their
timestamps, tenant IDs and creation records stay as they are, so an interrupted
creation or rotation resumes after the upgrade. The HTTP API, CLI and worker
protocol do not change.

Back up PostgreSQL and stop all engine replicas. A schema 15 server does not start
against schema 16. Run `make migrate startup-check`, then start the new revision.
Workers can keep running and reconnect.

The migration fails without changing data if a tenant has more than one
unfinished user. The engine never leaves such a state, so something else wrote it.
To find these users:

```sql
SELECT u.tenant_id, u.username, u.created_at
FROM tenant_broker_users u
JOIN tenant_broker_accounts a ON a.tenant_id = u.tenant_id
WHERE u.username IS DISTINCT FROM a.username
ORDER BY u.tenant_id, u.created_at;
```

Keep one per tenant. Delete the others in RabbitMQ first and then from
`tenant_broker_users`. A failed migration also marks the schema dirty. Clear that
with `UPDATE schema_migrations SET version = 15, dirty = false`, then migrate
again.

The down migration restores the schema 15 tables, except for the creation times of
the individual broker users. No engine command runs it. Stop all replicas, apply
the script by hand and set the version to 15, or restore the backup.

## Upgrade to schema 15

Migration 15 adds the tenant status, broker accounts and creation records.
Existing tenants become `active` and keep their IDs, API keys and manual broker
users. Reserved tenants are unchanged. The worker protocol does not change.

1. Back up PostgreSQL and stop all engine replicas. A schema 14 server does not
   start against schema 15. Workers can keep running and reconnect.
2. Run `make migrate startup-check`, or the `migrate` and `check` commands.
3. Add the [provisioning settings](#automatic-tenant-provisioning), for a local
   stack with `make env infra-up`, and start the new revision.
4. Update callers of `POST /v1/admin/tenants` and `tenant create`. Both now
   require an idempotency key and return a different response.
5. Optionally [adopt existing tenants](../api/administration-v1.md#adopt-a-tenant-with-a-manual-broker-user).

The migration rewrites no large table. The down migration refuses to run because
it would discard tenant states and broker ownership. Restore the backup to
return to schema 14.

## Upgrade to schema 14

Migration 14 adds workflow schedules, nullable schedule provenance on runs, and
their indexes. Existing runs keep their submission identity and gain null
provenance. Existing API requests and the worker protocol are unchanged.

Stop all engine replicas before migrating, then start the new revision. The
schema 13 server does not start against schema 14. Workers can keep running and
reconnect. For a host server, run `make migrate startup-check` before
restarting. For a Compose server, run `docker compose stop el-capitan` and
then `make up`.

The migration holds an exclusive lock on `workflow_runs` while it scans the
table to validate a constraint and build indexes. Allow for this with a large
run history and raise `MIGRATION_TIMEOUT` if needed. A failed migration rolls
back its changes and leaves the version marked dirty, which blocks startup.
Resolve the cause and restore the pre-upgrade backup before retrying.

The down migration refuses to run because it would discard schedules and run
provenance. Take a backup before upgrading, and restore it to return to schema 13.

## Upgrade to schema 13

Stop all engine replicas and workers before applying migrations. Run a single
engine revision across the deployment because schema 12 and 13 apply different
expiry rules to suspended tasks. For a host server, run
`make migrate startup-check` before restarting. For a Compose server, run
`docker compose stop el-capitan` and then
`make up`. Migration 11 extends schema 10 in place.
It retains admitted runs, snapshots, task histories, dispatches and pending
events. The processor can act on pending Phase 4 events as soon as the new
engine starts. Migration 12 adds nullable task timeout and deadline columns,
a partial expiry index and a dispatch cancellation marker. Existing tasks
and definitions retain unlimited overall duration. Schema 9 can apply
migrations 10 through 13 in order. Contract hashes and the worker protocol
are preserved.

Migration 13 replaces the overall deadline index with one covering queued and
retrying tasks. The new engine pauses the budget during durable suspension.
For a task already waiting at upgrade, resume excludes the entire wait from
its recorded suspension time, including time before the upgrade. The existing
deadline and suspension timestamp supply the remaining budget without a
backfill. Terminal tasks and completed suspension history retain their outcomes.
The independent suspension expiry still applies.

Before downgrading to schema 12, resolve all suspended tasks with an overall
timeout and stop all engine processes. Schema 12 can immediately expire a
waiting task whose paused deadline has passed. Migration 13's down script
restores the previous index. Earlier schema downgrades require a compatible
pre-upgrade backup.

Earlier development databases still follow the Phase 3B compatibility rule.
The migration command checks schema 7 or 8 for existing task definition versions
before applying schema 9. Their previous hashes are incompatible with the
Phase 3B contract. If any exist, the command stops before applying migrations.
Retain that database and resolve its contract and execution history before
planning an upgrade. A new development instance can use an empty database.
The migration command preserves existing databases and contracts.

`DEFAULT_MAX_SUSPENSIONS` defaults to 10 and `MAX_SUSPENSIONS` defaults to
100. Both allow zero. Existing task snapshots continue to govern retries and
suspension. The suspension expiry loop uses `EXECUTION_SUSPENSION_EXPIRY_INTERVAL`
and the common batch size. The interval controls polling frequency. PostgreSQL
time determines whether a suspension has expired.

If you previously customized `EXECUTION_RECOVERY_INTERVAL` and want suspension
expiry to keep that cadence, set `EXECUTION_SUSPENSION_EXPIRY_INTERVAL` to the
same value when upgrading. Both intervals default to 1s.

## Initialize alongside a retained legacy development database

Schema 7 is a consolidated baseline for this unreleased milestone. It is
initialized on an empty database or isolated schema. The engine rejects schema
versions 1–6 and dirty or newer versions. The service and Phase 2 SDK must be
deployed together against the new baseline.

1. Keep the previous database and broker data available for audit or rollback
   to the corresponding previous binaries. Choose a fresh database name. For
   the Compose role, an explicit, non-destructive example is:

   ```sh
   docker compose exec -T postgres createdb -U workflow workflow_phase2
   ```

2. Change only the database name in the `DATABASE_URL` entry in your local
   `.env` to `workflow_phase2`, or run the Go commands with a separately
   configured `DATABASE_URL`. Run `make migrate startup-check`. For a brand
   new Compose installation with empty storage the default database can be used.
3. Install the built-in manifest and provision keys for new tenants, or perform
   an explicit registry and credential carryover. Provision broker permissions
   separately. Use the fresh service and Phase 2 SDK together.

Initialization leaves the retained database, Docker volumes and RabbitMQ
queues intact. Older ready queues contain the old notification format and can
be archived or retired independently by the operator. Phase 2 uses distinct
queue names. The migration refuses a destructive downgrade.

## Historical Phase 2 data carryover

| Can be copied under operator control | Required mapping |
| --- | --- |
| Phase 1B tenants | Copy stable IDs, names and creation timestamps. The baseline already seeds `system` and `phase1a`. Reconcile those two rows explicitly to preserve their timestamps. |
| Phase 1B task definitions and versions | Copy both tables in dependency order. Preserve owner and definition IDs, exact version numbers, counters, JSON schema bytes, policy fields, content hashes, registration keys and fingerprints, and timestamps. System-owned versions remain global. |
| Phase 1A task definitions and versions | Assign both tables to the reserved `phase1a` tenant and preserve the original identities and contract metadata. |
| Phase 1B tenant and operator key metadata | Optionally copy key IDs, hashes, expiry and revocation timestamps with the tenant records first. A hash cannot recover a lost token. Issue replacement keys if the original credentials are unavailable. |

For an import into a retained Phase 2 environment, export only the selected public-schema tables from the
retained database, restore into staging tables, and copy the listed columns
in an explicit transaction with constraints enabled. Exported credential rows
are sensitive. Test the transaction against a disposable copy. Verify exact
version reads and registration replay before routing consumers to the new
database. Preserved old hashes have no matching registration replay on the current contract. Keep legacy rows in their retained database when using Phase 3B.

The prior jobs, task executions, attempts, outbox records, submission keys and
static catalog have no import mapping. Archive them with the old database.
To run old work again, review external side effects, register its contract in
the new registry, and submit new standalone tasks as appropriate. Broker
users and permissions are RabbitMQ configuration and are provisioned
independently. Existing credentials from the legacy mode were deployment-wide.

## Reliability verification

The Phase 6 targets read `TEST_DATABASE_URL` and `TEST_BROKER_URL`, falling
back to the configured development endpoints. Test helpers create unique
schemas and queue names. Use disposable local services for failure testing.
The RabbitMQ restart case starts its own broker container.

See [operations](operations.md) for signal interpretation and
[reliability verification](reliability.md#reproduce) for the commands.
