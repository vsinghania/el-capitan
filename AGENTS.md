# Workflow Engine — Agent Guidelines

## Purpose and scope

These guidelines define the conventions and engineering practices for this reusable Go workflow engine. The engine is an independent project with its own public contracts and releases.

Read [the project plan](docs/plan.md) for scope, milestones, architecture proposals and acceptance criteria. Record adopted architecture choices in architecture decision records (ADRs); do not treat a proposal as an established decision.

## Architecture and SOLID

- Follow clean architecture: domain rules and use cases do not depend on HTTP frameworks, database drivers, brokers or external SDKs. Infrastructure adapters depend on the core contracts, not the reverse.
- Keep transport handlers thin: validate and translate requests, invoke a use case, and translate its result. Keep execution rules out of handlers and persistence adapters.
- Apply single responsibility to packages, types and functions. Separate behavior that changes for different reasons; keep closely related execution invariants together.
- Define small interfaces where the consuming code needs a boundary. Implementations must honor the same semantics for errors, cancellation and ownership. Do not introduce an interface for every struct.
- Inject dependencies explicitly through constructors. Avoid service locators, mutable global state and hidden initialization work. Assemble concrete implementations at application entry points.
- Use composition and supported task-handler contracts to extend behavior. Do not add product-specific branches to engine logic or build a generic plugin framework ahead of a real need.
- Wrap meaningful boundaries such as persistence, clocks, ID generation and external services when isolation, substitution or testing warrants it. Ordinary utility packages do not need wrappers by default.
- Prefer clear code over elaborate abstractions. SOLID is a guide to maintainable boundaries, not a requirement for additional layers or boilerplate.

## Repository independence and public contracts

- Build, test, release and document this module independently. Routine work must not require sibling repositories, local path replacements or a consuming product's configuration.
- Keep task types, payloads and caller references generic. Business workflows, product permissions and domain-specific behavior belong in consumer-owned handlers or adapters.
- Own the execution schema and migrations. Consumers use supported APIs or exported library contracts; they never access engine tables or internal packages.
- Maintain versioned public contracts and pin released dependencies. Prefer additive changes. Document compatibility and migration requirements for breaking changes; avoid coordinated releases across repositories.
- Own this project's CI, release artifacts, release notes and supported-version policy. Verify published packages and images can be consumed without a shared repository or release pipeline.
- Keep API specifications, SDKs and consumer examples with the owning module until a concrete reason justifies extracting them.
- Keep the dependency graph acyclic. Do not require a global shared business-model package, broker or product service for unrelated capabilities.
- Keep atomic changes within the engine's data boundary. Coordinate external effects through explicit idempotency and reconciliation contracts rather than assumptions about cross-system transactions.

## Go conventions

- Use idiomatic Go and `gofmt`. Use `MixedCaps` for identifiers, standard initialisms such as `ID` and `HTTP`, short lowercase package names, and descriptive lowercase filenames with underscores where helpful.
- Use package functions and receiver methods according to responsibility. Do not introduce structs solely to contain static utility methods.
- Name operations and their objects clearly: prefer `renewTaskLease`, `claimEligibleTask` and `finalizeTaskAttempt` over ambiguous names. Preserve conventional names where the contract is clear, including `New`, `Close` and interface-required methods. Short names such as `ctx`, `err` and loop indices are appropriate in small scopes.
- Distinguish optional lookups from required lookups, and queries from mutations. Update interfaces, callers, examples and test doubles together when renaming.
- Prefer small functions and focused types. Extract non-trivial calculations and conditions when a name makes their intent clearer; avoid helpers that merely obscure a simple expression.
- Keep parameter lists short. Group related inputs into typed structs when that improves clarity; avoid untyped option bags and boolean-heavy APIs.
- Use concrete types internally. Restrict `any`, reflection and generic maps to boundaries that require them, and validate their contents before use.
- Keep constructors small and explicit. Return initialization errors; avoid network calls or fallible setup hidden in `init()` or unrelated constructors.
- Use `time.Duration` and `time.Time` for durations and timestamps. Make units explicit in configuration, serialized numeric values and metrics, such as `lease_duration_ms` or `duration_ms`.
- Write comments for reasoning, concurrency invariants and non-obvious tradeoffs. Document exported contracts, especially ownership, cancellation and retry behavior. Avoid comments that repeat the code.

## Package organization

- Organize cohesive behavior by responsibility. Keep domain and use-case code separate from transport and infrastructure adapters without creating empty layers.
- Keep executable wiring in `cmd/` and private implementation packages in `internal/`. Export only deliberately supported consumer APIs.
- Keep types beside the behavior they describe. Do not create a global types package or require a separate interface/types file for every implementation.
- Avoid catch-all `common`, `utils` or `lib` packages. Give shared code a specific responsibility and a clear owner.
- Follow an established repository layout when one exists. Add packages and abstractions as the current implementation needs them.

## Validation and error handling

- Validate HTTP inputs, worker messages, configuration and external responses at their boundaries. Validate configuration during startup and fail clearly when required values are missing or invalid.
- After validation, pass typed values through the core. Domain invariants still belong in the domain/use-case layer and must hold regardless of entry point.
- Return errors explicitly and wrap them with useful context while preserving error identity. Use `errors.Is` and `errors.As` where appropriate; do not classify failures by matching error strings.
- Distinguish validation, conflict, not-found, transient and permanent execution failures. Translate domain errors into transport responses at the adapter boundary.
- Handle errors at the appropriate ownership boundary. Avoid logging the same propagated failure at every layer. Reserve panics for unrecoverable programmer errors, not expected task failures.
- Keep secrets and internal diagnostics out of public error responses.

## Concurrency and durable execution

- Pass `context.Context` explicitly as the first parameter for cancellable operations. Propagate deadlines and cancellation; do not store request contexts in long-lived structs.
- Bound worker concurrency, queues and external calls. Every goroutine must have an owner, a defined shutdown path and error handling. Clean up timers, resources and cancelled work.
- Keep database transactions short. Execute task handlers, network calls and expensive computation outside claim/finalization transactions.
- Claim work atomically. Persist the attempt, ownership token and lease consistently before executing a handler.
- Increase the task's fencing token with every new attempt; never reuse an earlier token.
- Check attempt identity, fencing token, state, lease validity and absolute attempt deadline on ownership-sensitive mutations. Heartbeats cannot revive expired ownership or extend the absolute deadline; completion after that deadline must be rejected.
- Make recovery, renewal and completion races resolve through atomic conditional transitions. A delayed worker must not overwrite a newer attempt or revive a terminal task.
- Commit related attempt, task and derived job-state transitions atomically. Keep these guarantees in the persistence contract rather than leaking database transaction types into domain APIs.
- Persist retry eligibility and attempt history. Bound retries, classify failures and account for attempts lost to crashes. Do not rely on an in-memory timer as the only record of scheduled work.
- Treat execution as at least once. Submission deduplication, result commitment and external side-effect idempotency are distinct guarantees. Never claim exactly-once execution across arbitrary external systems.
- Use the authoritative store's clock for lease decisions when PostgreSQL is selected. Use injected clocks for appropriate application behavior and deterministic tests; do not mix worker wall clocks into ownership checks.
- Document and test changes to state transitions, leases, timeouts, retry policy and shutdown behavior. Add transactional outbox publication and consumer deduplication when external messaging is introduced.

## Logging and observability

- Use a shared structured logger; prefer the standard library's `log/slog` unless the repository has an established choice. Avoid `fmt.Print*` and unstructured logging in application code; CLI output is a separate concern.
- Use snake_case fields and concise past-tense event messages, such as `task attempt completed`. Include job, task, attempt, worker and trace identifiers where available, through consistent context-aware logging helpers.
- Use `info` for meaningful lifecycle transitions and operation summaries, `debug` for verbose detail, `warn` for recoverable anomalies and `error` for failures. Include the error under a consistent `error` field.
- Do not log credentials or full task payloads/results by default. Prefer identifiers, counts, sizes and durations. Any diagnostic payload logging must be explicitly enabled and redact sensitive values.
- Measure elapsed durations with `time.Since` and use explicit units. Avoid duplicate HTTP request envelopes and repeated completion logs across layers.
- Add basic logs, metrics and correlation alongside the behavior they describe. Keep unique job/task identifiers out of metric labels; do not defer all observability until a dashboard exists.

## Testing and verification

- Unit-test domain decisions, validation and error classification. Inject dependencies at meaningful boundaries; avoid mocks that only reproduce implementation details.
- Use integration tests against real PostgreSQL when it is selected. In-memory substitutes do not establish transaction, locking, uniqueness or recovery correctness.
- Cover concurrent claims, submission deduplication, retries and exhaustion, attempt deadlines, expired leases, stale-worker rejection, recovery/completion races and durable state across restart.
- Prefer synchronization primitives, controlled clocks and bounded waits over arbitrary sleeps in concurrency tests. Run such tests with the race detector.
- Include a standalone consumer example using public contracts. Verify it works without importing internals, accessing engine tables or starting a consuming product.
- Once a Go module exists, run `gofmt` on changed Go files, `go vet ./...` and `go test ./...`. For concurrency changes, also run `go test -race ./...`. Follow documented integration-test commands and required CI checks as they are introduced.
- Keep tests proportionate to behavior and risk. Documentation-only changes need content review, not unrelated application tests.
- Report what was actually checked, what passed and any checks blocked by the environment. Do not claim runtime correctness or production readiness from source inspection alone.
- Track applicable milestone acceptance criteria from the project plan. Record commands and evidence, distinguishing passed, failed and unverified checks.

## Changes and documentation

- Keep changes focused on the requested milestone. Follow the project plan for capability boundaries; revisit future scope using evidence from completed increments.
- Keep setup instructions, configuration examples, migrations, public contracts and consumer examples aligned with behavior changes.
- Document consequential architecture choices and their tradeoffs in ADRs. Preserve the distinction between a locked decision, a proposal and a newly adopted implementation choice.
- Document compatibility, recovery and data-migration implications when changing persistence or execution semantics.
- Keep credentials out of source control, fixtures and documentation. Do not perform destructive database resets as routine setup or verification.

## Git and commit conventions

- Use single-line commit messages without a body.
- Keep subjects concise, ideally at most 72 characters, in imperative mood.
- Prefer `type(scope): summary` when a scope helps.
- Allowed types: `feat`, `fix`, `refactor`, `docs`, `test`, `chore`, `build`, `ci`, `perf`, `revert`.
