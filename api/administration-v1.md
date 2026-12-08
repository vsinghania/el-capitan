# Tenant administration

## Upgrade from Phase 1A

Stop the old engine, back up PostgreSQL, and run `make migrate` with the
existing database configuration. Migration 6 adds tenants and the two
credential tables. Existing registry records now belong to the tenant with
ID and name `phase1a`. Their IDs, versions, hashes, fingerprints, policies,
schemas and timestamps are preserved. The legacy execution tables are still
present. Start the updated engine with `make serve`. Upgrading requires no
volume or queue reset.

The reserved tenant `system` owns global definitions. An operator explicitly
issues credentials for `phase1a` if clients need its migrated definitions.
A replay from that tenant returns the original version.

## Provision through the CLI

The CLI uses trusted PostgreSQL access. With `DATABASE_URL` configured, build
`go build -o workflow-engine ./cmd/workflow-engine`, then run:

```sh
./workflow-engine operator-key create --name platform-admin
./workflow-engine operator-key list --limit 25
./workflow-engine tenant create --name agentic-sdlc
./workflow-engine tenant list --limit 25
./workflow-engine tenant get --tenant-id phase1a
./workflow-engine api-key create --tenant-id phase1a --name migrated-client
./workflow-engine api-key list --tenant-id phase1a --limit 25
./workflow-engine builtin install
./workflow-engine global-definition list
./workflow-engine global-definition get --name data.sha256 --version 1
```

Provide `--expires-at` with a future RFC3339 timestamp to expire a credential.
Collections are ordered by their cursor. CLI tenant and key collections
accept `--after`, global definitions accept `--after-name`, and
`global-definition versions --name NAME` accepts `--after-version`.
A global definition can be registered using
`global-definition register --file contract.json --idempotency-key KEY`.
The file uses the [registry registration body](task-definitions-v1.md).

The CLI emits a new `api_key` only in the creation response on stdout.
Transfer it to the credential store used by that client and protect the
response from shell history, logs and shared files. The same principle
applies to the operator-only HTTP creation response.

To rotate a credential, issue a replacement, update its clients and verify
access, then run `api-key revoke --key-id ID` or
`operator-key revoke --key-id ID`. If the creation response is lost, list
metadata, revoke the uncertain key, and issue a replacement. If every
operator credential is lost, trusted database CLI access can create another.

## Operator HTTP API

Send `Authorization: Bearer <operator_api_key>`. The tenant and operator
Bearer credentials are separate.

| Method and path | Result |
| --- | --- |
| `POST /v1/admin/tenants` | Create a tenant from `{"name":"agentic-sdlc"}`, returning 201. |
| `GET /v1/admin/tenants` | List tenants with `limit` and an exclusive `after` ID. |
| `GET /v1/admin/tenants/{id}` | Read the tenant. |
| `POST /v1/admin/tenants/{id}/api-keys` | Issue a key from `{"name":"api-client"}`. Add `expires_at` to set expiration. The 201 response includes `api_key` once and uses `Cache-Control: no-store`. |
| `GET /v1/admin/tenants/{id}/api-keys` | List key metadata with `limit` and `after`. |
| `DELETE /v1/admin/tenants/{id}/api-keys/{key_id}` | Revoke the key, returning 204 for repeated calls under the owning tenant. A missing key or mismatched tenant returns 404. |
| `POST /v1/admin/task-definitions` | Register a global definition with the registry body and an `Idempotency-Key`. |
| `GET /v1/admin/task-definitions` | List global definitions. |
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
non-loopback server address requires both. For reverse proxy deployments, bind
the engine to loopback and terminate HTTPS at the proxy. Keep raw tokens out of
client logs and use HTTPS outside local development. Resource quotas, RLS,
worker authentication and tenant-specific RabbitMQ permissions remain deferred.
[OpenAPI contract](openapi.json)
