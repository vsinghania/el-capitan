---
name: bruno
description: Create, update, or audit Bruno API requests, scripts, variables, and test scenarios in this repository. Use when an HTTP API changes or the Bruno collection needs maintenance; not for non-HTTP testing.
---

# Bruno API collection

Maintain a useful HTTP API explorer and reliable opt-in test scenarios. Inspect `AGENTS.md`, the collection (normally `api/bruno`), its README, pinned Bruno format/version, actual route registrations, validation schemas/contracts and service behavior. The API is authoritative; existing requests are examples, not the source of truth.

## Collection layout and individual requests

- Keep one collection: ordinary requests organized by domain (APIs), test scenarios organized by purpose (Tests). Keep enable/disable, rotate, suspend, revoke and other ordinary operations with their domain; no `Manual` subfolders. Do not put generated fixtures or destructive choreography in interactive requests. If a legacy layout is being migrated, follow the current domain conventions without expanding a small API edit into a collection-wide refactor.
- One discoverable request per supported operation, with clear names and deterministic sequence metadata; no decorative numbering in folder names or sibling sequence collisions. Add examples for materially different supported body variants. Include all required path/query/header/body fields, actual auth scheme and content type, and discoverable optional fields (disabled query params or explicit conditional/variant examples where supported). Avoid incompatible combinations and fake/unsupported API capabilities.
- Make interactive requests usable independently: explicit user inputs, correct types, actionable placeholders/setup instructions, no hidden pre-request generation of resource names or idempotency keys. Reuse the same key and body on retry of the same logical operation; new operation uses a new explicit key. Recognize documented success/replay status and one-time credential semantics. Keep valid no-body requests body-free.
- Use host-reachable API base URL for Bruno; distinguish addresses the service/worker itself uses inside Compose (e.g. `http://el-capitan:8080` for AgenticVerse's mapping). Follow the local deployment docs and shared `dark-platform` network. Do not expose backing ports, disable auth or loosen egress/TLS policy to make a request work.

## Scope every variable to its consumers

Use the narrowest supported native scope. Inventory producers, consumers, lifetime and secrecy before introducing or moving variables.

| Actual usage | Scope |
|---|---|
| A single request input (name, model, filter, cursor, key, options) | Request body/field or request-local variable |
| Internal script calculation | Script-local `const`/`let` |
| Multiple requests inside one domain or scenario | Folder scope |
| Multiple genuinely dependent folders | Nearest common ancestor; explicit transfer if needed |
| Generated IDs, revisions, cursors, operation keys | Capture after success, with lifetime limited to the dependent scenario |
| Actual deployment-wide settings and shared credentials | Environment/private secret configuration |

- Keep Local minimal: connection URL and truly shared credentials/config. Do not put tenant-specific mapping (tenant ID, key, broker URL), model, name, resource IDs, test fixtures or idempotency inputs in global/environment variables just for convenience. Per-tenant secrets must be supplied privately using supported secret facilities, not committed into request files; fixture-only identities/config belong with their tests.
- Remove unused definitions, auto-captured ID placeholders and redundant variables. Do not replace environment clutter with collection-wide runtime clutter. If the pinned version only supports run/collection-wide dynamic captures, use namespaced scenario variable names, initialize/reset at the scenario boundary and document the limitation. Do not invent unimplemented Bruno scope APIs.
- Guard response captures on valid status and expected shape; keep variable capture in after-response hooks, not tests. Avoid overwriting unrelated values or propagating undefined values on failed responses. Preserve state needed for recovery, and document dependencies. Never log credentials, put them in tracked files, or directly assert on secret strings that may appear in assertion failures. Validate format via boolean checks; exclude raw secret bodies/headers from reports.

## Test scenarios and validation

- Keep test fixture creation, runtime-generated names/keys, and strict assertions in dedicated scenarios. Generate once per logical operation, then reuse for replay/conflict tests. Keep ordering explicit, ensure every consumed variable is set by the intended earlier step; verify command-line runner ordering, nesting and filtering with the collection's actual pinned version.
- Cover normal success and appropriate auth/tenant isolation, missing/malformed inputs, status/errors, optional variants, conflict/idempotency, lifecycle and state transitions. For each paginated API show limit/cursor and test that the genuine returned cursor traverses a deterministic nonempty next page without duplicates. For execution scenarios assert actual expected records, terminal state and effects, not loops over possibly empty results or acceptance of any state. Separate admission checks from real execution.
- Keep malformed/duplicate-key JSON tests in raw text with explicit JSON content type; verify exact payload bytes reach the server. Avoid sleeps where bounded polling or synchronization is possible.
- Privileged/destructive, external service and execution tests must be explicit opt-in with disposable tenants/fixtures. Do not run the whole collection against a live local or production tenant. Do not trigger real model calls or paid integrations by default. Use deterministic fixtures where practical; document prerequisite services and the exact runner command.
- For an audit, enumerate HTTP method/path vs actual contract (including explicit HEAD routes if applicable); validate schemas, auth, query/body/header variants, expected statuses, script syntax/behavior, scope/references, and sequence metadata. Distinguish structural failures from missing optional examples and from unverified live behavior. Make fixes only when asked.
- Update collection README and existing lightweight automated coverage checks if the contract or usage changes. Run static checks and targeted Bruno CLI sequences against safe disposable infrastructure when available. Report actual commands and outcomes; a syntactically valid script is not an executed test. Explain blocked verification; do not claim live coverage from static inspection. No new framework for a routine change.

## El Capitan checks

Use `api/openapi.json`, Go route registrations/handlers, and `bruno_collection_test.go` as references. Confirm documentation and collection cover intentional HEAD counterparts, actual query/body schemas, tenant vs operator auth, and documented task/workflow/worker/schedule idempotency and execution semantics. Manual worker examples must explicitly distinguish in-network broker URLs from host-reachable API URLs; no extra broker port publication by default.
