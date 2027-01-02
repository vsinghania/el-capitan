# Tenant administration

The reserved tenant `system` owns global definitions and cannot issue tenant
credentials. The reserved `phase1a` tenant can retain earlier private
definitions. [Initialization and carryover](../docs/configuration.md)

## Provision through the CLI

The CLI uses trusted PostgreSQL access. With `DATABASE_URL` configured, build
`go build -o el-capitan ./cmd/el-capitan`, then run:

```sh
./el-capitan operator-key create --name platform-admin
./el-capitan operator-key list --limit 25
./el-capitan tenant create --name agentic-sdlc --idempotency-key agentic-sdlc
./el-capitan tenant list --limit 25
./el-capitan tenant get --tenant-id phase1a
./el-capitan api-key create --tenant-id phase1a --name migrated-client
./el-capitan api-key list --tenant-id phase1a --limit 25
./el-capitan builtin install
./el-capitan global-definition list
./el-capitan global-definition get --name data.sha256 --version 1
./el-capitan global-definition update --name data.sha256 --display-name "SHA-256 Digest"
```

For the Compose stack, run the same commands in the engine's container, for
example `docker compose exec el-capitan el-capitan tenant list`.

Provide `--expires-at` with a future RFC3339 timestamp to expire a credential.
Collections are ordered by their cursor. CLI tenant and key collections
accept `--after`, global definitions accept `--after-name`, and
`global-definition versions --name NAME` accepts `--after-version`.
A global definition can be registered using
`global-definition register --file contract.json --idempotency-key KEY`.
The file uses the [registry registration body](task-definitions-v1.md).

`tenant create` provisions a tenant exactly as the HTTP operation does and
prints the same response. It needs the
[RabbitMQ management settings](../docs/configuration.md#automatic-tenant-provisioning).
`--initial-api-key-name` is optional.
`--initial-api-key-can-read-broker-credentials` lets the first key
[read the broker credentials](#read-broker-credentials). For later keys, use
`api-key create --can-read-broker-credentials`. The key metadata of the CLI shows
`can_read_broker_credentials` only when it is true.

The CLI emits a new `api_key` only in the creation response on stdout.
Transfer it to the credential store used by that client and protect the
response from shell history, logs and shared files. The same principle
applies to the operator-only HTTP creation response.

To rotate a credential, issue a replacement, update its clients and verify
access, then run `api-key revoke --key-id ID` or
`operator-key revoke --key-id ID`. If the creation response is lost, list
metadata, revoke the uncertain key, and issue a replacement. If every
operator credential is lost, trusted database CLI access can create another.

## Provision a tenant

One request creates the tenant, its RabbitMQ user and its first API key.
`Idempotency-Key` is required. Choose it once per tenant and store it before
sending the request.

```sh
curl --fail-with-body -X POST "$ENGINE_URL/v1/admin/tenants" \
  -H "Authorization: Bearer $OPERATOR_API_KEY" \
  -H 'Idempotency-Key: onboard-acme' -H 'Content-Type: application/json' \
  -d '{"name":"acme","initial_api_key_name":"backend"}'
```

`initial_api_key_name` defaults to `initial`. Set
`initial_api_key_can_read_broker_credentials` to true if this key may
[read the broker credentials](#read-broker-credentials). It defaults to false. The response is 201 when this
request activated the tenant:

```json
{
  "tenant": {
    "id": "GTP6FCSTQB2GN2AO47ADLEBH3E",
    "name": "acme",
    "status": "active",
    "created_at": "2026-12-29T12:10:56.73117Z",
    "broker": {
      "username": "wfe-tenant-GTP6FCSTQB2GN2AO47ADLEBH3E.7R4MBATIUZZPAKWOLPPNUY64F4",
      "credentials_issued_at": "2026-12-29T12:10:56.752101Z",
      "change_pending": false
    }
  },
  "api_key": {"id": "R256RQY3EZI6NWBXD3RVCEW7UG", "key": "<shown once>"},
  "broker_credentials": {"url": "<AMQP URL with credentials>"}
}
```

Store `api_key.key` and `broker_credentials.url` at once. The engine keeps only
a hash of the key. It stores the broker password encrypted, and only an API key with
`can_read_broker_credentials` can read it again. Give both to the tenant's workers
as `WORKFLOW_API_KEY` and `BROKER_URL`.

Repeat the request with the same key and body after an error or a lost response:

| Result | Meaning |
| --- | --- |
| 201 | This request finished the creation. |
| 200 | It had already finished. `api_key.key` and `broker_credentials` are absent. |
| 409 `idempotency_conflict` | The key belongs to a request with another name, key name or key right. |
| 409 `tenant_name_conflict` | Another tenant has the name. |
| 503 `provisioning_in_progress` | Another attempt is running, or one crashed. Its lease ends within the management timeout plus 10 seconds. |
| 503 `broker_unavailable` | A management request failed or its outcome is unknown. |
| 503 `broker_policy_missing` | The [acknowledgement timeout policy](../docs/operations.md#rabbitmq-acknowledgement-timeout) for ready queues is missing, too short or could be overridden. |
| 503 `broker_not_configured` | The engine has no management settings. Nothing was reserved. |

A 5xx response includes `tenant_id` once the tenant is reserved. The tenant stays
`provisioning` and cannot get API keys, be suspended or rotate credentials until
a repeated request succeeds. If the 201 response was lost, the repeat returns
200. Then issue another API key with `can_read_broker_credentials`, revoke
`api_key.id` and read the broker credentials with the new key. If the lost response
may have reached somebody else, rotate the broker credentials as well.

### Broker access

Each tenant has one RabbitMQ user without management tags. Its name starts with
`wfe-tenant-<tenant_id>.` and changes with every rotation, so read it from
`broker.username` instead of building it. The API key authenticates workers to the engine, and
this user authenticates them to RabbitMQ.

| Permission | Tenant namespace |
| --- | --- |
| Configure | Ready queues, quarantine queue, dead-letter exchange |
| Write | Dead-letter exchange for queue declaration, quarantine queue for binding |
| Read | Ready queues for consumption and DLX validation, dead-letter exchange for binding |

RabbitMQ maps the blank default-exchange name to `amq.default` for
authorization. Worker write permissions exclude it. The trusted publisher needs
write access to the default exchange and permissions to create, bind and use
topology across all execution tenants.
[RabbitMQ access control](https://www.rabbitmq.com/docs/access-control)
[RabbitMQ dead-letter exchanges](https://www.rabbitmq.com/docs/dlx)

Workers manage their tenant's topology, so they can delete their own queues and
dead-letter exchange and purge their own ready queues. These permissions isolate
access to resource names. Broker CPU, memory, disk and connection capacity
remain shared across tenants.

### Read broker credentials

`GET /v1/tenants/me/broker-credentials` takes a tenant API key and returns the current
broker URL of its tenant:

```sh
curl --fail-with-body "$ENGINE_URL/v1/tenants/me/broker-credentials" \
  -H "Authorization: Bearer $WORKFLOW_API_KEY"
```

```json
{"tenant_id": "<tenant-id>", "broker_credentials": {"url": "<AMQP URL with credentials>"}}
```

The request changes nothing, so repeat it at any time. The URL has the address of
`WORKER_BROKER_URL`. The SDKs expose it as `GetBrokerCredentials` and
`tenants.getBrokerCredentials()`. Workers still take a broker URL as an option and do
not call it themselves.

An operator grants the right per key, with `can_read_broker_credentials` when the key is
issued. It cannot be added to an existing key. A worker does not need it. Give it only
to the client that distributes the credentials.

| Result | Meaning |
| --- | --- |
| 401 `unauthorized` | The key is missing, unknown, expired or revoked. |
| 403 `permission_denied` | The key does not have the right. |
| 403 `tenant_suspended` | The tenant is suspended. |
| 409 `broker_credentials_not_stored` | The engine never stored the password: the tenant uses a manual broker user, or its credentials were issued before schema 17. An operator must rotate them once. |
| 503 `broker_credentials_pending` | A rotation is running or did not finish, so the stored credentials may no longer work. Repeat the request. If it persists, an operator must repeat the rotation. |
| 503 `broker_not_configured` | The engine has no management settings. |

A key that has read the URL knows it until the next rotation. After such a key leaks,
revoke it and rotate the broker credentials.
[ADR 0039](../docs/decisions/0039-tenant-broker-credential-retrieval.md)

### Rotate broker credentials

`POST /v1/admin/tenants/{id}/broker-credentials/rotate` takes no body and
returns 200:

```json
{"tenant_id": "<tenant-id>", "broker_credentials": {"url": "<AMQP URL with credentials>"}}
```

The engine creates a new user with the same permissions, deletes the old one and
closes its connections. It answers once RabbitMQ has listed no connection of the
old user for a second. The tenant ID and API keys stay. Rotation also works while
a tenant is suspended.

RabbitMQ refuses the old user from the moment it is deleted, including logins
that had already sent the password. Its name is never used again.

Connected workers lose their subscriptions. Running tasks keep their lease and
finish over HTTP, and RabbitMQ redelivers their notifications. The workers retry
the old credentials every second, so give them the new URL and restart them. An API key
with `can_read_broker_credentials` can [read it](#read-broker-credentials). Queued tasks
wait in the meantime.

After an error, rotate again. The old credentials may already have stopped
working, and `broker.change_pending` is true until a rotation succeeds. After a
lost response, read the credentials with a key that has the right, or rotate again.
Each success returns new credentials.

### Adopt a tenant with a manual broker user

Tenants created before schema 15 have `"broker": null` and keep working with
the user an operator made. To move one to the engine-managed user:

1. Rotate its broker credentials. This creates an engine-managed user and
   leaves the manual user alone. From then on the tenant can read its credentials.
2. Restart the workers with the returned URL.
3. Delete the manual user with `rabbitmqctl delete_user`, and close its
   connections with `rabbitmqctl close_all_user_connections <user> "replaced"`.

`scripts/tenant-broker-permissions.sh` still grants the same permissions to a
manual user.

## Suspend and reactivate a tenant

`PATCH /v1/admin/tenants/{id}` accepts `{"status":"suspended"}` and
`{"status":"active"}`. Requesting the current status returns 200 and changes
nothing.

| While suspended | Behavior |
| --- | --- |
| Tenant API | Every operation returns 403 `tenant_suspended`, reads included, except `GET /v1/tenants/me`. |
| Accepted tasks and runs | Continue to their end, with retries, recovery and later workflow steps. |
| Workers | Register, claim, renew, checkpoint, suspend and complete as before. |
| Suspended tasks | Cannot be resumed or terminated by the tenant. Their own expiry still applies. |
| Schedules | Create no runs and keep their due time. |
| Credentials | API keys and the broker user stay valid. The operator can still issue and revoke keys and rotate broker credentials. |

The status is checked again in the transaction that admits work, so nothing is
admitted after the PATCH returns. On reactivation, cron schedules
follow their [misfire policy](schedules-v1.md#timing). Due interval and one-time
schedules start one run.

Suspension does not cut access. To do that, also revoke the API keys and rotate
the broker credentials without handing out the new URL. Accepted tasks then wait
until workers return or their timeouts pass.

## Identify the tenant of an API key

`GET /v1/tenants/me` takes a tenant API key and returns
`{"id":"<tenant-id>","status":"active"}`. The status is `active` or
`suspended`. The SDKs expose it as `GetCurrentTenant` and `tenants.current()`.

## Name a global definition

Only an operator can change the [display name](task-definitions-v1.md#display-names) of a
global definition. Every tenant sees the change. A tenant's own definition with the same
`name` is separate and keeps its display name.

Use `PATCH /v1/admin/task-definitions/{name}` with `{"display_name":"SHA-256 Digest"}`, or
null to clear it. With the CLI, use one of:

```sh
./el-capitan global-definition update --name data.sha256 --display-name "SHA-256 Digest"
./el-capitan global-definition update --name data.sha256 --clear-display-name
```

A registration file for `global-definition register` can also contain `display_name`.
`builtin install` names a built-in only when it first creates the definition. It never
changes a name afterwards, and it does not name a built-in from an earlier release.

## Operator HTTP API

Send `Authorization: Bearer <operator_api_key>`. The tenant and operator
Bearer credentials are separate.

| Method and path | Result |
| --- | --- |
| `POST /v1/admin/tenants` | [Provision a tenant](#provision-a-tenant). Returns 201 with credentials, then 200 without them. |
| `GET /v1/admin/tenants` | List tenants with `limit` and an exclusive `after` ID. |
| `GET /v1/admin/tenants/{id}` | Read the tenant, its status and its broker user. |
| `PATCH /v1/admin/tenants/{id}` | [Suspend or reactivate](#suspend-and-reactivate-a-tenant) the tenant. |
| `POST /v1/admin/tenants/{id}/broker-credentials/rotate` | [Replace the RabbitMQ user](#rotate-broker-credentials). |
| `POST /v1/admin/tenants/{id}/api-keys` | Issue a key from `{"name":"api-client"}`. A tenant that is still provisioning returns 409. Add `expires_at` to set expiration and `can_read_broker_credentials` to let the key [read the broker credentials](#read-broker-credentials). The 201 response includes `api_key` once and uses `Cache-Control: no-store`. |
| `GET /v1/admin/tenants/{id}/api-keys` | List key metadata with `limit` and `after`. |
| `DELETE /v1/admin/tenants/{id}/api-keys/{key_id}` | Revoke the key, returning 204 for repeated calls under the owning tenant. A missing key or mismatched tenant returns 404. |
| `POST /v1/admin/task-definitions` | Register a global definition with the registry body and an `Idempotency-Key`. |
| `GET /v1/admin/task-definitions` | List global definitions. |
| `PATCH /v1/admin/task-definitions/{name}` | [Change the display name](#name-a-global-definition) of a global definition. |
| `GET /v1/admin/task-definitions/{name}/versions` | List global versions. |
| `GET /v1/admin/task-definitions/{name}/versions/{version}` | Retrieve the exact global version. |

Admin tenant names are 1–128 case-sensitive ASCII letters, digits, underscores,
hyphens or dots, starting with a letter or digit. Admin pagination defaults
to 25 and caps at 100. Follow `next_after` for tenants or API keys. Global
registry collections use the same cursors as the tenant registry. Operator
credential management is CLI-only.

Missing, invalid, expired and revoked credentials return the same 401 envelope.
PostgreSQL validation outages return 503. Revocation takes effect on the next
lookup across engine instances. Already authenticated requests may finish.

Set `HTTP_TLS_CERT_FILE` and `HTTP_TLS_KEY_FILE` to serve TLS directly. A
non-loopback server address requires both by default. The local Compose
service explicitly enables HTTP and publishes it on host loopback.
For reverse proxy deployments, bind
the engine to loopback and terminate HTTPS at the proxy. Keep raw tokens out of
client logs and use HTTPS outside local development. Resource quotas and RLS
remain deferred.
[OpenAPI contract](openapi.json)
