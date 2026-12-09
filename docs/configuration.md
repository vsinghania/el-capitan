# Configuration and development initialization

## Configuration

The engine reads environment variables. `make env` generates a private,
ignored `.env`. See [the template](../.env.example) for defaults and units.

| Setting | Use |
| --- | --- |
| `DATABASE_URL` | PostgreSQL 18 URL for all engine commands. |
| `DATABASE_TIMEOUT`, `MIGRATION_TIMEOUT`, `DATABASE_MAX_OPEN_CONNS`, `DATABASE_MAX_IDLE_CONNS` | Connection, migration and pool bounds. |
| `BROKER_URL` | Trusted AMQP or AMQPS publisher credentials for `serve`. Required as configuration. A reachable broker is unnecessary for startup, tenant provisioning or admission. The publisher reconnects in the background. |
| `HTTP_ADDRESS`, `HTTP_TLS_CERT_FILE`, `HTTP_TLS_KEY_FILE` | HTTP listener and direct TLS. Non-loopback addresses require a certificate and key. |
| `HTTP_REQUEST_TIMEOUT`, `HTTP_SHUTDOWN_TIMEOUT` | HTTP request and server drain bounds. |
| `DEFAULT_MAX_ATTEMPTS`, `DEFAULT_MAX_SUSPENSIONS`, `DEFAULT_ATTEMPT_TIMEOUT`, `DEFAULT_RETRY_BASE`, `DEFAULT_RETRY_CAP` | Defaults for new definition registrations. Persisted definitions supply admission defaults. |
| `MAX_ATTEMPTS`, `MAX_SUSPENSIONS`, `MAX_ATTEMPT_TIMEOUT`, `MAX_RETRY_CAP` | Hard limits for new version registrations and task admissions. Existing submission replays use their original snapshot. |
| `EXECUTION_LEASE`, `EXECUTION_HEARTBEAT_INTERVAL` | Ownership lease and suggested worker heartbeat. Heartbeats cannot exceed one third of the lease interval. |
| `EXECUTION_RECOVERY_INTERVAL`, `EXECUTION_RETRY_INTERVAL`, `EXECUTION_RECONCILE_INTERVAL`, `EXECUTION_RECONCILE_STALE_AGE`, `EXECUTION_BATCH_SIZE` | Shared bounded lifecycle scan intervals, eligibility age and batch size. |

Each worker uses the tenant's API key and restricted AMQP credentials.
The examples read `WORKFLOW_API_KEY`, `BROKER_URL`, `WORKFLOW_SERVICE_URL`
and `WORKER_ID`. Set worker credentials separately from the engine's
`.env`. Use HTTPS and AMQPS for remote deployments.

## Upgrade to workflow run admission

Stop the engine and workers, then run `make migrate startup-check` before
restarting them. Schema 9 upgrades to schema 10 in place and retains registry
contracts, task execution history, checkpoints, suspensions, outbox rows and
credentials. Migration 10 introduces workflow runs and pending terminal
events. It preserves task definition hashes and the Phase 3B worker protocol.

Earlier development databases still follow the Phase 3B compatibility rule.
The migration command checks schema 7 or 8 for existing task definition versions
before applying schema 9. Their previous hashes are incompatible with the
Phase 3B contract. If any exist, the command stops before applying migrations.
Retain that database and resolve its contract and execution history before
planning an upgrade. A new development instance can use an empty database.
The migration command preserves existing databases and contracts.

`DEFAULT_MAX_SUSPENSIONS` defaults to 10 and `MAX_SUSPENSIONS` defaults to
100. Both allow zero. Existing task snapshots continue to govern retries and
suspension. The expiration scan uses `EXECUTION_RECOVERY_INTERVAL` and the
common batch size.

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
