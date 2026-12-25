# Workflow Engine — Agent Guidelines

This is an independently built and released reusable Go workflow engine. Read
[the project plan](docs/plan.md) for scope and acceptance criteria, and
[the architecture](docs/architecture.md) for current boundaries. Record adopted
choices in ADRs; distinguish decisions from proposals. Keep plans out of this file.

## Architecture and capability boundaries

- Organize business code by capability, such as `internal/workflowrun` and `internal/task`. Keep domain entities, value objects and their invariants in the owning capability package. Group domain types in files such as `task_model.go` and keep use-case operations in service files. Make helpers private when their callers are in the same package. Add packages for distinct responsibilities or dependency boundaries.
- Put capability-private packages under `<capability>/internal/`, using names that describe what they own, such as `postgres` or `schema`. Use `<capability>/internal/helpers` for reusable functions with an independent purpose within the capability. Keep operation-specific and type-specific helpers unexported beside their callers. Create nested packages when they have a concrete responsibility.
- Preserve Clean and Hexagonal Architecture. Core packages use transport-independent contracts and model values. Keep HTTP frameworks, GORM, database drivers, broker clients and external SDKs at the adapter boundary. Infrastructure adapters depend inward.
- Each domain exposes its business operations through its service. Keep the implementation type, constructor and receiver methods in `<capability>_service.go`. A domain may expose an `IService` from `<capability>_interfaces.go` when callers use a shared service contract. Pure value operations can be called directly.
- Place each interface in the stable package that owns the contract's meaning. Services own shared business operations and persistence guarantees. A caller may define a narrow local interface for its specific needs. Keep transport contracts with the transport. Inject implementations through constructors. Executables own process assembly and call capability factories or wiring packages to construct private adapters. Avoid mutable globals, service locators and hidden initialization.
- Declare domain interfaces and named dependency contracts in `<capability>_interfaces.go` within the owning package. Use `IXyz` for named Go interfaces, where `Xyz` describes the responsibility. Examples include `task.IService`, `ITaskInputValidator` and `IInspectionRepository`. Use `I<Responsibility>Repository` for repository interfaces, including read-only contracts.
- Keep repository implementations private to their capability. Capability wiring constructs them and returns services or cross-capability contracts. Controllers and other capabilities must not call repositories directly.
- Group HTTP controllers by feature under `internal/httpserver/internal/<feature>`. Keep validation, DTO mapping and route registration there. Controllers call service operations through interfaces. The HTTP handler factory receives dependencies grouped by feature, creates controllers and passes their route registrars to `internal/httpserver`. That package owns the shared router, middleware and operational endpoints. Add endpoints when consumers need them.
- Keep HTTP DTOs, core values and persistence models separate. Core types carry no JSON or ORM tags. PostgreSQL adapters own GORM models, mapping, queries and transactions. Use GORM with explicit versioned migrations; never `AutoMigrate` at startup.
- Wrap meaningful boundaries such as persistence, clocks, IDs and external services when isolation or substitution warrants it. Avoid an interface for every struct, generic plugin frameworks and product-specific engine branches.
- Keep executable wiring in `cmd/`, private implementation in `internal/`, and shared technical infrastructure in narrowly scoped `internal/platform` packages. Avoid catch-all `common`, `utils`, `lib`, global types or ports packages.
- Enforce dependency direction and service access in architecture tests. Directory placement alone does not establish a boundary.

## Clean Go code

- Optimize for readability and maintainability. Apply single responsibility to functions, files and structs: group behavior that changes together and separate unrelated concerns. A file may contain several cohesive types or functions.
- Keep each struct or named type, its constructors and its receiver methods in the same file, including private methods. Colocate helpers used exclusively by that type where they describe its behavior. Pure shared functions may have focused files; do not create utility structs to imitate classes. Tests may remain in separate `_test.go` files, with each test double beside its own methods. If a type becomes unwieldy, split responsibilities rather than scattering its methods across files.
- Apply single responsibility and a single level of abstraction within each function. Let high-level functions coordinate meaningful operations. Extract substantial parsing, calculations, validation, normalization, conditional chains, request construction, error classification and lifecycle stages into descriptively named operations. Name predicates when the intent of a condition is unclear or repeated.
- Prefer explicit control flow and early returns. Keep callbacks small and delegate substantial work to named operations. Use idiomatic callbacks for transactions, goroutines, sorting and standard library contracts. Avoid unnecessary higher-order functions and functional composition.
- Separate configuration validation and default resolution from dependency construction. Consolidate shared validation in the owning domain. Keep request validation separate from authoritative domain and persistence checks.
- Use meaningful policy constants and explicit units. Avoid arbitrary line limits, helpers that hide trivial expressions, and types or interfaces introduced solely to shorten a function.
- Use idiomatic Go: `MixedCaps`, standard initialisms (`ID`, `HTTP`), short lowercase package names and descriptive lowercase filenames. Use package functions for pure behavior; do not create structs solely to hold static methods.
- Name Go files `<subject>_<purpose>.go` where the suffix clarifies the role. Examples include `task_service.go`, `task_handler.go`, `task_repository.go` and `task_model.go`. Use descriptive lowercase words separated by underscores. Keep standard filenames such as `main.go` and `doc.go`, and end test filenames with `_test.go`.
- Name the operation and object clearly, such as `renewTaskLease` or `finalizeTaskAttempt`. Distinguish optional from required lookups, and queries from mutations. Preserve conventional lifecycle names (`New`, `Open`, `Close`) and required interface methods. Update contracts, callers, tests and examples together when renaming.
- Name factory import aliases after what they construct, such as `workflowRunServiceFactory`, `taskServiceFactory` and `httpHandlerFactory`.
- Name fields, parameters, receivers, and locals for their roles at the point of use. Injected dependencies should read as `executionService`, `resultValidator`, or `newAttemptID`. Use names such as `claimRequest`, `lockedTask`, and `attemptCreated` when several values or outcomes are in scope. Keep conventional Go names such as `ctx`, `err`, and short loop indices in obvious scopes.
- Keep parameter lists short and group related inputs into typed structs. Avoid untyped option bags and boolean-heavy APIs.
- Keep constructors explicit and small. Return initialization errors. Network setup belongs in clearly named lifecycle operations; do not hide fallible work in `init()` or unrelated constructors.
- Use concrete types internally. Restrict `any`, reflection and generic maps to boundaries that require them and validate their contents there.
- Use `time.Duration` and `time.Time`. Make serialized numeric units explicit, such as `lease_duration_ms`. Extract unclear conversions into named operations.
- Format all Go files with `gofmt`. Use multiline error handling, conditionals and loops. Put one field or entry per line in substantial multiline struct and map initializations. Never compress multiple statements with explicit semicolons.
- Separate logical stages with meaningful blank lines. Split long expressions and calls when it improves clarity. Write complex SQL as indented multiline raw strings; document PostgreSQL-specific SQL when its guarantees require it.
- Prefer straightforward control flow. Comments explain decisions, ownership, concurrency invariants and non-obvious behavior. Document exported contracts, cancellation and retry semantics; avoid comments that restate the code.
- During refactors, keep transaction and lock boundaries, resource ownership and goroutine shutdown easy to trace. Place deferred cleanup near resource acquisition when it makes ownership clearer.

## Repository independence and contracts

- Build, test, document and release this module independently, without sibling repositories, local path replacements or consuming-product configuration. Keep its CI, release artifacts, notes and supported-version policy here.
- Keep the server and Go SDK independently buildable with `GOWORK=off`. Use the workspace for integration tests that consume the public SDK. Keep wire contracts under `api/`. Update generated Go models with `make generate-sdk` and verify handwritten TypeScript operations against the canonical contracts in tests. Use `make check` and `make test-race` to cover both Go modules.
- Keep task types, payloads and caller references generic. Product workflows, permissions and business behavior belong in consumer-owned handlers/adapters.
- Own engine tables and migrations. Consumers use supported APIs or public library contracts, never tables or internal packages. Keep specifications, SDKs and examples here until extraction has a concrete benefit.
- Version public contracts and pin released dependencies. Prefer additive changes; document breaking changes and migrations without requiring coordinated releases across repositories.
- Keep the dependency graph acyclic. Unrelated capabilities must not require a global business-model package, broker or product service.
- Keep atomic changes inside the engine's data boundary. Coordinate external effects with explicit idempotency and reconciliation contracts, not cross-system transaction assumptions.

## Validation and errors

- Validate HTTP inputs, worker messages, configuration and external responses at boundaries. Fail startup clearly for invalid configuration. Pass typed values inward; enforce domain invariants in the core regardless of entry point.
- Return errors explicitly and wrap them with useful context while preserving identity. Use `errors.Is`/`errors.As`, never error-string matching. Distinguish validation, conflict, not-found, transient and permanent failures; adapters translate them into transport responses.
- Handle/log failures at the owning boundary without duplicate logs at every layer. Reserve panics for unrecoverable programmer errors.
- Keep credentials and internal diagnostics out of public responses, source control, fixtures and documentation. Do not reset databases or retained volumes as routine verification.

## Concurrency and durable execution

- Pass `context.Context` explicitly as the first parameter for cancellable operations. Propagate deadlines and cancellation; do not store request contexts in long-lived structs.
- Give each background service one `Run(ctx)` that starts, owns and joins its loops. Put each independently scheduled loop in its own `<capability>_<purpose>.go` file as an explicit package-private function or a private component whose methods stay with it. The service file keeps construction, `Run` and shared polling.
- Bound worker concurrency, queues and external calls. Every goroutine must have an owner, a defined shutdown path and error handling. Clean up timers, resources and cancelled work.
- Keep database transactions short. Execute task handlers, network calls and expensive computation outside claim/finalization transactions.
- Claim work atomically. Persist the attempt, ownership token and lease consistently before executing a handler.
- Increase the task's fencing token with every new attempt; never reuse an earlier token.
- Check attempt identity, fencing token, state, lease validity and absolute attempt deadline on ownership-sensitive mutations. Heartbeats cannot revive expired ownership or extend the absolute deadline; completion after that deadline must be rejected.
- Make recovery, renewal and completion races resolve through atomic conditional transitions. A delayed worker must not overwrite a newer attempt or revive a terminal task.
- Commit related attempt, task and derived run-state transitions atomically. Keep these guarantees in the persistence contract rather than leaking database transaction types into domain APIs.
- Persist retry eligibility and attempt history. Bound retries, classify failures and account for attempts lost to crashes. Do not rely on an in-memory timer as the only record of scheduled work.
- Treat execution as at least once. Submission deduplication, result commitment and external side-effect idempotency are distinct guarantees. Never claim exactly-once execution across arbitrary external systems.
- Use the authoritative store's clock for lease decisions when PostgreSQL is selected. Use injected clocks for appropriate application behavior and deterministic tests; do not mix worker wall clocks into ownership checks.
- Document and test changes to state transitions, leases, timeouts, retry policy and shutdown behavior. Add transactional outbox publication and consumer deduplication when external messaging is introduced.

## Logging and observability

- Use shared structured logging, normally `log/slog`. Avoid `fmt.Print*` and unstructured application logs; CLI output is a separate concern.
- Configure the process-wide `slog` default once in `main`. Call context-aware `slog` functions at the owning boundary. Tests that replace the default must run serially and restore the previous logging configuration during cleanup.
- Use snake_case fields, concise past-tense events and consistent `error` fields. Include run, task, attempt, worker and trace identifiers where available through context-aware helpers.
- Use `info` for lifecycle/operation summaries, `debug` for verbose detail, `warn` for recoverable anomalies and `error` for failures. Avoid duplicate HTTP envelopes and repeated completion logs.
- Do not log credentials or full payloads/results by default. Prefer identifiers, counts, sizes and durations. Diagnostic payload logging requires explicit enablement and redaction.
- Measure elapsed time with `time.Since` and explicit units. Add logs, metrics and correlation alongside behavior; keep unique run/task IDs out of metric labels.

## Testing and verification

- Unit-test domain decisions, validation and error classification through meaningful boundaries. Avoid mocks that reproduce implementation details; keep tests proportionate to behavior and risk.
- Use real PostgreSQL integration tests for transaction, locking, uniqueness and recovery guarantees. Cover concurrent claims, deduplication, retries/exhaustion, deadlines, expired leases, stale workers, recovery/completion races and state across restart as behavior is introduced.
- Prefer synchronization primitives, controlled clocks and bounded waits over arbitrary sleeps. Run concurrency changes with the race detector.
- After Go changes, run `go fmt ./...`, `go vet ./...` and `go test ./...`. Format integration-tagged files too. Run `go test -race ./...` for concurrency/lifecycle changes and follow the documented integration/CI checks. Documentation-only changes require content review, not unrelated tests.
- Include a standalone consumer example using public contracts without internals, table access or a consuming product. Verify independent consumption before release.
- Report actual checks and milestone evidence as passed, failed or unverified. Source inspection and in-memory substitutes do not establish runtime correctness or production readiness.

## CI budget

- Verify locally before pushing. Aim for one lean PR job on a standard runner with minimal permissions and only useful native caches. Avoid duplicate push and PR runs.
- Keep required checks substantive until an owner-approved migration succeeds. Preserve correctness, dependency and secret checks. Report actual results and blockers.
- Run extended reliability, demo, deep security and release gates deliberately. Get approval before introducing schedules, paid runners or complex pipelines.

## Changes and documentation

- Keep work within the requested milestone. Add packages and abstractions for current needs; revisit future scope with evidence from completed increments.
- Align setup, configuration, migrations, contracts, examples and documentation with behavior. Record consequential choices and tradeoffs in ADRs.
- Document compatibility, recovery and data migration implications. Preserve execution behavior and existing evidence during structural refactors; test deliberate semantic changes separately.

## Git conventions

- Use one-line imperative commit subjects, ideally at most 72 characters, without a body.
- Prefer `type(scope): summary` when a scope helps. Types: `feat`, `fix`, `refactor`, `docs`, `test`, `chore`, `build`, `ci`, `perf`, `revert`.
