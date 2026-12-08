# Task definitions API

Register an executable contract while the service is running. Each case-sensitive
name has a separate, monotonically increasing sequence starting at version
`1`. Names contain 1–128 ASCII characters, start with a letter or digit,
and continue with letters, digits, underscores, hyphens or dots. Trailing
`.v` or `.V` followed by digits is reserved for legacy task types. A logical
name such as `repository.parse` goes in the request and the service assigns
the version.

## Register a version

```sh
curl -i http://127.0.0.1:8080/v1/task-definitions \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: register-repository-parse-001' \
  -d '{
    "name": "repository.parse",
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
    "default_execution_policy": {"max_attempts": 2}
  }'
```

A new version returns `201` with its version metadata and a `Location` pointing
to its exact contract. A matching replay returns the same metadata and location
with `200`, even if newer versions exist. Reusing the key with changed
registration content returns `409`. Keys are 1–128 visible ASCII characters and
belong to the definition registration endpoint. Use a new key to intentionally
create another version, including for identical content.

Registration accepts one JSON object of at most 256 KiB. Unknown envelope and
policy properties, duplicate JSON keys, and explicit `null` policy values are
rejected. Both schemas are required and must be Draft 2020-12 objects or
booleans, at most 64 KiB each before and after canonicalization. Local
references work. External resources are disabled. Schema object key order and
whitespace do not affect identity. Array order and numeric tokens do, so
`1`, `1.0` and `1e0` produce different registration fingerprints.

Each omitted policy field uses its operator default. The built-in defaults
are three attempts, a 120,000 ms attempt timeout, a 1,000 ms retry base and a
30,000 ms retry cap. Explicit values must be positive integers. The retry cap
must be at least the retry base. The operator configures defaults with
`DEFAULT_MAX_ATTEMPTS`, `DEFAULT_ATTEMPT_TIMEOUT`, `DEFAULT_RETRY_BASE` and
`DEFAULT_RETRY_CAP`, and bounds them with `MAX_ATTEMPTS`,
`MAX_ATTEMPT_TIMEOUT` and `MAX_RETRY_CAP`. Configured default durations must
use whole milliseconds. The service persists the complete resolved policy. Explicit
policy fields affect the registration fingerprint even when they match an
operator default. The content hash represents the resolved executable
contract and may be shared by multiple versions.

## Discover and retrieve versions

| Request | Result |
| --- | --- |
| `GET /v1/task-definitions?limit=25&after_name=repository.clone` | Definitions ordered by case-sensitive ASCII name. Each item has `id`, `name` and `latest_version`. Use the returned `next_after_name` for the next page. |
| `GET /v1/task-definitions/repository.parse/versions?limit=25&after_version=1` | Version metadata in ascending version order, after the given version. Use the returned `next_after_version` for the next page. |
| `GET /v1/task-definitions/repository.parse/versions/1` | Exact contract with both schemas, both IDs, name, version, content hash, resolved policy and creation timestamp. |

Page sizes default to 25 and accept integers from 1 to 100. Omit the cursor for
the first page. Cursors are exclusive, and the continuation field is absent
on the final page. A known collection with no further results returns
`{"items":[]}`. A missing logical definition or exact version returns `404`.

Malformed or invalid parameters return `400`; validation codes include
`invalid_input`, `invalid_schema` and `invalid_policy`. Oversized bodies or
schemas return `413` and unsupported media types return `415`.
PostgreSQL unavailability returns `503`. Registry operations continue through
RabbitMQ outages, including when job readiness reports `503`. During Phase 1
the job and worker APIs still use the startup catalog. Dynamic definitions become
executable through the planned standalone task admission API in Phase 2.

## Go client

```go
package main

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/vsinghania/workflow-engine"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, err := workflow.NewClient("http://127.0.0.1:8080")
	if err != nil {
		log.Fatal(err)
	}
	version, created, err := client.RegisterTaskDefinition(ctx, workflow.RegisterTaskDefinitionRequest{
		IdempotencyKey: "go-repository-parse-001",
		Name:           "repository.parse",
		InputSchema:    json.RawMessage(`{"type":"object"}`),
		OutputSchema:   json.RawMessage(`{"type":"object"}`),
	})
	if err != nil {
		log.Fatal(err)
	}
	contract, err := client.GetTaskDefinitionVersion(ctx, version.Name, version.Version)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("%s version %d, created=%t, hash=%s", contract.Name, contract.Version, created, contract.ContentHash)
}
```

Use `ListTaskDefinitions` with `ListTaskDefinitionsOptions.AfterName` and
`ListTaskDefinitionVersions` with `ListTaskDefinitionVersionsOptions.AfterVersion`
to advance through pages. HTTP failures are available as `*workflow.APIError`
via `errors.As`. If a registration response is lost, retry the same request and
idempotency key with a fresh context. The client returns the current request
error to the caller.

The [OpenAPI contract](openapi.json) describes the schemas and status codes.
The [Bruno collection](bruno/README.md) runs registration, replay, conflict,
listing and exact retrieval in sequence.
