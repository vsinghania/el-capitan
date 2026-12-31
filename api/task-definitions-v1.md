# Task definitions API

Send `Authorization: Bearer <tenant_api_key>` on registry requests. Provision
keys through the [administrative CLI or API](administration-v1.md).

Register an executable contract while the service is running. Each case-sensitive
name within the owning tenant has a separate, monotonically increasing
sequence starting at version `1`. Names contain 1–128 ASCII characters, start with a letter or digit,
and continue with letters, digits, underscores, hyphens or dots. Trailing
`.v` or `.V` followed by digits is reserved because the version is a separate field. A logical
name such as `repository.parse` goes in the request and the service assigns
the version.

## Register a version

```sh
curl -i http://127.0.0.1:8080/v1/task-definitions \
  -H "Authorization: Bearer ${WORKFLOW_TENANT_API_KEY}" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: register-repository-parse-001' \
  -d '{
    "name": "repository.parse",
    "display_name": "Parse repository",
    "input_schema": {
      "type": "object",
      "properties": {"source_artifact":{"type":"string"}},
      "required": ["source_artifact"],
      "additionalProperties": false
    },
    "output_schema": {
      "type": "object",
      "properties": {"symbols_artifact":{"type":"string"}},
      "required": ["symbols_artifact"],
      "additionalProperties": false
    },
    "default_execution_policy": {"max_attempts": 2, "task_timeout_ms": 90000}
  }'
```

A new version returns `201` with its version metadata and a `Location` pointing
to its exact contract. A matching replay returns the same metadata and location
with `200`, even if newer versions exist. Reusing the key with changed
registration content returns `409`. Keys are 1–128 visible ASCII characters and
belong to the authenticated tenant’s definition registration namespace. Use a new key to intentionally
create another version, including for identical content.

Registration accepts one JSON object of at most 328 KiB. Unknown envelope and
policy properties, duplicate JSON keys, and explicit `null` policy values are
rejected. A null `display_name` is valid. Both schemas are required and must be Draft 2020-12 objects or
booleans, at most 64 KiB each before and after canonicalization. Local
references work. External resources are disabled. Schema object key order and
whitespace do not affect identity. Array order and numeric tokens do, so
`1`, `1.0` and `1e0` produce different registration fingerprints.

An optional `default_execution_policy.task_timeout_ms` sets the overall
[task timeout](tasks-v1.md#overall-task-timeout). Its default is absent.
Other omitted policy fields use their operator defaults. The built-in defaults
are a budget of three retry-consuming failures, a 120,000 ms attempt timeout, a 1,000 ms retry base and a
30,000 ms retry cap. Explicit values must be positive integers. The retry cap
must be at least the retry base. The operator configures defaults with
`DEFAULT_MAX_ATTEMPTS`, `DEFAULT_ATTEMPT_TIMEOUT`, `DEFAULT_RETRY_BASE` and
`DEFAULT_RETRY_CAP`, and bounds them with `MAX_ATTEMPTS`,
`MAX_ATTEMPT_TIMEOUT` and `MAX_RETRY_CAP`. Configured default durations must
use whole milliseconds. The service persists the complete resolved policy. Explicit
policy fields affect the registration fingerprint even when they match an
operator default. The content hash represents the resolved executable
contract and may be shared by multiple versions.

## Display names

A definition can have an optional `display_name` for people to read. It belongs to the
logical definition, so all versions share it. `name` stays the identifier in references,
paths, cursors and routing. Display names are not unique, and lists stay ordered by `name`.

The service removes surrounding Unicode whitespace and stores the rest as it is, without
Unicode normalization. The result must have 1 to 128 Unicode code points and no control
characters, such as line breaks. Anything else returns 400 `invalid_input`.

| `display_name` in a registration | Effect when a version is created |
| --- | --- |
| Omitted | Keeps the current name. |
| A string | Sets it. |
| `null` | Clears it. |

To change it without a new version:

```sh
curl -X PATCH http://127.0.0.1:8080/v1/task-definitions/repository.parse \
  -H "Authorization: Bearer ${WORKFLOW_TENANT_API_KEY}" \
  -H 'Content-Type: application/json' \
  -d '{"display_name": "Parse source repository"}'
```

The response is 200 with the same fields as a list item. `display_name` is the only
member, so an empty object or another member returns 400. A missing definition returns
404. So does a global one, which only an [operator](administration-v1.md#name-a-global-definition)
can change. PATCH takes no `Idempotency-Key`. After an uncertain response, read the
definition before you send the change again, because a repeat can overwrite a newer one.

Every response with definition metadata shows the current display name, or omits the
member when there is none. This includes older versions and replayed registrations, so it
is not a snapshot of what a registration sent.

- A replay never applies its display name again. A rename made in between stays.
- A supplied display name, or `null`, is part of the registration fingerprint after
  whitespace is removed. Adding, changing or removing it under the same key returns 409.
  Registrations without one keep the fingerprint they had before this field existed.
- A registration that fails changes no display name.
- The content hash never includes it, so versions, pins and workers are unaffected.

## Discover and retrieve versions

| Request | Result |
| --- | --- |
| `GET /v1/task-definitions?limit=25&after_name=repository.clone` | Definitions ordered by case-sensitive ASCII name. Each item has `id`, `name`, `scope`, `latest_version` and any `display_name`. Use the returned `next_after_name` for the next page. |
| `GET /v1/task-definitions/repository.parse/versions?limit=25&after_version=1` | Version metadata in ascending version order, after the given version. Use the returned `next_after_version` for the next page. |
| `GET /v1/task-definitions/repository.parse/versions/1` | Exact contract with both schemas, both IDs, name, version, content hash, resolved policy and creation timestamp. |

Reads default to `scope=tenant`. Add `scope=global` to any discovery or exact
retrieval endpoint to read the system-owned registry. Keep the same scope
on subsequent pages. A private and global definition may have the same name,
and a missing private lookup returns 404 even when a global definition exists.
Responses include the selected `scope`. Tenant registration creates private
definitions. Global registration belongs to the operator API and CLI.

Page sizes default to 25 and accept integers from 1 to 100. Omit the cursor for
the first page. Cursors are exclusive, and the continuation field is absent
on the final page. A known collection with no further results returns
`{"items":[]}`. A missing logical definition or exact version returns `404`.

Malformed or invalid parameters return `400`; validation codes include
`invalid_input`, `invalid_schema` and `invalid_policy`. Oversized bodies or
schemas return `413` and unsupported media types return `415`.
Invalid, missing, expired and revoked credentials return a generic `401`.
PostgreSQL unavailability returns `503`. Registry operations continue without
RabbitMQ. Submit a registered version through the [standalone task API](tasks-v1.md).

## Go client

```go
package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"time"

	"github.com/vsinghania/el-capitan/sdk/go"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err := elcapitan.NewClient(elcapitan.ClientOptions{
		Endpoint: "http://127.0.0.1:8080",
		APIKey:   os.Getenv("WORKFLOW_TENANT_API_KEY"),
	})
	if err != nil {
		log.Fatal(err)
	}
	version, created, err := client.RegisterTaskDefinition(ctx, elcapitan.RegisterTaskDefinitionRequest{
		IdempotencyKey: "go-repository-parse-001",
		Name:           "repository.parse",
		InputSchema:    json.RawMessage(`{"type":"object"}`),
		OutputSchema:   json.RawMessage(`{"type":"object"}`),
	})
	if err != nil {
		log.Fatal(err)
	}
	contract, err := client.GetTaskDefinitionVersion(ctx, version.Name, version.Version, elcapitan.GetTaskDefinitionVersionOptions{})
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("%s version %d, created=%t, hash=%s", contract.Name, contract.Version, created, contract.ContentHash)
}
```

Set `Scope: elcapitan.GlobalScope` in the read options to select the global registry.
Use `ListTaskDefinitions` with `ListTaskDefinitionsOptions.AfterName` and
`ListTaskDefinitionVersions` with `ListTaskDefinitionVersionsOptions.AfterVersion`
to advance through pages. `UpdateTaskDefinition` changes the [display name](#display-names)
with `SetDisplayName` or `ClearDisplayName`. HTTP failures are available as `*elcapitan.APIError`
via `errors.As`. If a registration response is lost, retry the same request and
idempotency key with a fresh context. The client returns the current request
error to the caller.

The [OpenAPI contract](openapi.json) describes the schemas and status codes.
The [Bruno collection](bruno/README.md) has a request for each operation and tests
registration, replay, conflict, listing and exact retrieval.

## Checkpoint and interaction contracts

A definition can declare optional Draft 2020-12 schemas in
`checkpoint_schema`, `suspension.request_schema` and
`suspension.resume_input_schema`. Each schema is limited to 64 KiB. Omitting
a schema leaves its corresponding document unconstrained. Task submissions
and workflow nodes can explicitly override `max_suspensions`. Its default is
10 unless configured otherwise. Zero disables suspension and still allows
checkpoints.

The contract hash and registration fingerprint include the new schemas and
the suspension budget fields. The server and worker SDK use the updated
contract together. [Upgrade guide](../docs/configuration.md#upgrade-to-durable-workflow-orchestration)
