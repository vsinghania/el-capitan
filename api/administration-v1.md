# Tenant administration

The reserved tenant `system` owns global definitions and cannot issue tenant
credentials. The reserved `phase1a` tenant can retain earlier private
definitions. [Initialization and carryover](../docs/configuration.md)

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

## Provision RabbitMQ workers

Create an untagged user per execution tenant on the broker and grant its
permissions on the shared virtual host. A different broker account is used by
the trusted engine publisher. The database API key authenticates the worker to
the engine. Broker users authenticate with AMQP and receive no management tags.

For the local Compose broker and the default virtual host, create the user
with a password prompt, then pipe the provisioning script to the broker node.

```sh
docker compose exec rabbitmq rabbitmqctl add_user worker-a
docker compose exec -T rabbitmq sh -s -- / worker-a '<tenant-a-id>' \
  < scripts/tenant-broker-permissions.sh
```

Repeat with a unique username and password for every tenant. Compose exposes
AMQP at `127.0.0.1:56729`. The worker broker URL uses the new user, not the
engine publisher credentials. Percent-encode the username, password and
virtual-host name where needed. For a non-default virtual host, pass that
name to both the permission script and the AMQP URL.

| Permission | Tenant namespace |
| --- | --- |
| Configure | Ready queues, quarantine queue, dead-letter exchange |
| Write | Dead-letter exchange for queue declaration, quarantine queue for binding |
| Read | Ready queues for consumption and DLX validation, dead-letter exchange for binding |

Tenant IDs use a validated ASCII alphabet, and the script anchors and escapes
the resource names. RabbitMQ maps the blank default-exchange name to
`amq.default` for authorization. Worker write permissions exclude it. The
trusted publisher needs write access to the default exchange and permissions
to create, bind and use topology across all execution tenants.
[RabbitMQ access control](https://www.rabbitmq.com/docs/access-control)
[RabbitMQ dead-letter exchanges](https://www.rabbitmq.com/docs/dlx)

Worker credentials allow workers to manage their tenant's topology, including
deleting their own queues and dead-letter exchange and purging their own ready
queues. These permissions isolate access to resource names. Broker CPU,
memory, disk, and connection capacity remain shared across tenants.

Workers hold a notification until its attempt ends. Before starting them on a
shared broker, a broker administrator must raise the ready queues'
[acknowledgement timeout](../docs/operations.md#rabbitmq-acknowledgement-timeout).
Worker accounts need no extra permission for it.

Provisioning can be retried independently of the API. If RabbitMQ is offline,
create the tenant and API key first. Pending tasks stay in PostgreSQL while
worker access and dispatch recover. The Go worker closes its subscriptions
when the API rejects its key. Manage RabbitMQ credential revocation separately.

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
non-loopback server address requires both by default. The local Compose
service explicitly enables HTTP and publishes it on host loopback.
For reverse proxy deployments, bind
the engine to loopback and terminate HTTPS at the proxy. Keep raw tokens out of
client logs and use HTTPS outside local development. Resource quotas, RLS,
worker authentication and tenant-specific RabbitMQ permissions remain deferred.
[OpenAPI contract](openapi.json)
