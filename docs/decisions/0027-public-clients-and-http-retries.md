# ADR 0027 — Public TypeScript client and HTTP retries

Status accepted for D0.3 Phase 2. Decisions 68–71 extend
[ADR 0026](0026-sdk-modules-and-protocol.md). [ADR 0040](0040-sdk-naming-and-task-handlers.md)
renames `WorkflowClient` to `ElCapitanClient`.

## 68. Capability composition

Expose task definitions, workflow definitions, standalone tasks, workflow runs
and suspensions as readonly capabilities on `WorkflowClient`. Capability
contracts and models follow Cortex's interface-first, capability-local style.
The synchronous factory composes the capability clients over one public API
client and one Fetch transport for each endpoint and credential pair. This
lets one consumer process use multiple tenants and policies. The Go public
API preserves its existing method organization.

Capability methods specify routes, headers, payloads, replay eligibility and
success statuses. Focused decoders construct the handwritten public types.
The SDK checks safe URL and header construction, exact JSON encoding,
payload limits and response fields that callers use. The engine validates
task definition constraints, execution policy ranges, workflow topology
and application payloads against registered schemas. Safely encodable invalid
business data can now return an `APIError` from the engine. The package
exports one public ESM entry point.

## 69. Exact protocol integers and hybrid application JSON

Use `bigint` for exact versions, version cursors, fencing tokens and revisions.
Use bounded numbers for counts and durations and preserve timestamps as RFC
3339 strings. A strict token reader preserves arbitrary JSON precision and
detects duplicate member names before mapping. Application numbers become
ordinary numbers only when the shortest native decimal representation has
the same numeric value and a resulting integer is safe. Other tokens remain
`LosslessNumber` values. `ExactJson` writes public values with exact numeric
tokens. Optional fields retain their presence, including explicit null.

## 70. Bounded public HTTP retries

Allow automatic replay for reads and mutations with an existing durable
replay contract. The application-level default is two retries, exponential
full jitter with 200 ms initial and 2-second maximum backoff, a 5-second
attempt bound and a 15-second overall operation budget. Honor applicable
`Retry-After` values within that budget. Only transient connection and
response interruptions, attempt timeouts and HTTP 408, 429, 500, 502, 503
and 504 are retryable. A complete invalid success response is a protocol
failure. Abort and deadlines apply to HTTP and backoff.

An attempt deadline also bounds error responses, body reads and decoding.
The client treats a late response as an attempt timeout and retries only
when replay is allowed and the operation has time remaining. Caller
cancellation takes precedence over the operation deadline. [Issue #16](https://github.com/vsinghania/el-capitan/issues/16)

The public API client starts the operation clock before resolving caller
options. It budgets preparation and attempts, classifies responses and
decides when to retry. Each capability serializes a mutation once and
decodes its successful responses. The transport sends one attempt with
instance-owned credentials, manual redirects and bounded response reads.
The worker uses the same transport implementation, monotonic clock and budget
mechanics. Public `Retry-After` dates use wall time. Worker reconciliation
has its own continuation checks, retry window and jitter policy.

Server-side registration and admission retain the original identity and
fingerprint for a given key. Suspension resume and termination replay the
same retained transition for the same target, action, key and fingerprint.
Existing worker lease and reconciliation behavior stays on the dedicated
worker request path.

Schedule mutations have no durable replay contract. The SDKs send each one
once, except deletion.

| Operation | Retried | Reason |
| --- | --- | --- |
| Create | No | Deleting a schedule releases its `Idempotency-Key`. A repeat after another client deletes the schedule creates a new one, which can start runs. |
| Pause and resume | No | A repeat is harmless only if nothing else changed. After a lost response it can undo a concurrent opposite action. |
| Delete | Yes | IDs are not reused, so a repeat cannot remove another schedule. It returns HTTP 404 if the first attempt committed. The SDKs report that response with an unknown outcome because they cannot tell which attempt removed the schedule. |
| Update | No | A repeat can restart an interval, recompute the next occurrence or overwrite a concurrent change. |

After an unknown outcome the consumer reads or lists schedules and decides
whether to send another mutation. Creation still requires a key, so an explicit
repeat returns the schedule while it exists.

The SDKs do not retry a creation even when a response such as HTTP 429 shows
that it was not applied. That exception would need another replay class for
little benefit. The Go client also prevents `net/http` from resending a
creation. That transport treats any request with an `Idempotency-Key` as
replayable when a reused connection closes without a response.

## 71. Consumer-owned operation identity

Require explicit keys on durably replayable mutations. Serialize once per
operation and retain the body, key, correlation identifier and URL over
retries. Consumer recovery retains the logical request and key across
processes. Failure can be ambiguous after a mutation is sent. Surface that
possibility in SDK diagnostics and preserve the API's replay status and
resource identity.
