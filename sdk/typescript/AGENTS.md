# TypeScript SDK guidelines

## Architecture and library boundaries

- Organize production modules by capability. Keep public interfaces and
  capability-local domain types separate from private request encoding and
  response decoding. The root client composes six capability clients over
  one instance-owned public API client. Keep dependencies directional and acyclic.
- Use interfaces for service and adapter contracts with a distinct boundary.
  Inject dependencies through constructors and keep HTTP, RabbitMQ and other
  infrastructure details in their adapters. Keep the SDK independently
  buildable, testable and distributable, with generic task and workflow behavior
  and no dependency on a consuming product.
- Write public capability operations directly with their routes, query and
  body fields, success statuses, limits and replay rules. Expose typed worker
  API methods for registration, claim, renewal, checkpoint, completion and
  suspension. Keep prepared bytes and operation identities stable across
  reconciliation.
- Use the shared HTTP transport for one attempt. Keep public retries in
  `PublicApiClient` and worker reconciliation in `WorkerApiClient`.
- Use focused boundary checks for safe request encoding, application JSON,
  exact protocol integers, response decoding and assignment ownership. The
  engine owns business validation. Verify operations and AMQP topology
  against canonical specifications under [api/](../../api/) in tests.
- Keep configuration, credentials and optional consumer-provided logging on
  the owning instance. Start worker activity through explicit lifecycle
  operations. Avoid global loggers, singleton registries or clients, implicit
  environment configuration and background work, application bootstrap,
  database or persistence dependencies, and application-specific middleware or
  decorators.

## Classes, methods and control flow

- Prefer object-oriented, imperative code. Encapsulate related state and
  behavior in cohesive classes. Define named production functions as instance
  or static methods. Avoid standalone functions in handwritten production code.
  Scripts and tests may use standalone functions where appropriate.
- Apply the Single Responsibility Principle and Single Level of Abstraction
  Principle to classes and methods. Keep each method focused at one level of
  detail. High-level methods should show the sequence of operations and
  decisions through calls whose names communicate their intent.
- Extract non-trivial parsing, validation, transformations, calculations,
  request construction, error classification and lifecycle stages into named
  private methods on the class that owns the behavior. Extract complex
  conditions into predicates such as `hasValidOwnership()` or
  `isRetryableResponse()`. Keep simple conditions inline. Introduce an
  interface or class only for a distinct responsibility or dependency boundary.
  Judge cohesion and readability without imposing method or file length limits.
- Prefer explicit loops when collection processing involves validation,
  branching, side effects or multi-step transformations. Use simple collection
  operations when they read clearly. Avoid complex chains of `map`, `filter`,
  `reduce` and `flatMap`, currying, unnecessary higher-order functions,
  immediately invoked function expressions and complex closures.
- Keep anonymous callbacks short, including those required by event, timer,
  framework and library contracts. Delegate substantial work to named class
  methods. Allow narrow exceptions to style preferences when readability,
  correctness or a platform or library contract warrants them.

For example, a delivery handler can show its stages while the owning methods
handle validation, request construction and claim settlement.

```typescript
private async processTaskDelivery(delivery: WorkerDelivery): Promise<void> {
  const notification = this.validateTaskNotification(delivery);
  if (notification === undefined || !this.canClaimDelivery(delivery)) {
    return;
  }

  const reply = await this.claimAssignment(notification);
  await this.handleClaimOutcome(delivery, notification, reply);
}
```

## Construction, validation and types

- Prefer explicit static factories when they clarify construction. Keep
  constructors minimal and use private constructors where the factory enforces
  valid creation. Factories should validate inputs, compose dependencies and
  construct the instance. Keep synchronous creation synchronous and perform
  network setup or background work in explicit lifecycle operations.
- Put substantial option validation, default resolution and normalization in
  named methods or a dedicated configuration class. Keep configuration,
  request, response and domain checks out of orchestration methods. Validate
  untrusted inputs at the boundary with explicit field checks. Report the invalid property or violated constraint with a
  specific error. Use typed values after validation and enforce domain
  invariants in the owning class.
- Keep parameter lists short and group related inputs in typed objects where
  they improve clarity. Avoid boolean-heavy APIs and untyped option bags.
  Prefer concrete domain types, interfaces for contracts and discriminated
  unions for mutually exclusive states and outcomes. Use `unknown` at
  boundaries that require runtime checks. Use `any` only where unavoidable,
  with a reason. Preserve strict compiler settings, exact optional properties
  and checked indexed access.

## Async work and resources

- Prefer `async/await` with explicit error handling and `try/finally` for
  acquisition and cleanup. Keep substantial asynchronous stages in named
  methods. Avoid nested Promise callbacks and async IIFEs. Assign an in-flight
  promise from a named async method when callers need to share it immediately.
- Give every background operation an owner, explicit error handling and a
  cancellation or shutdown path. Start unawaited work only when those
  guarantees are in place. Keep timers and event callbacks small.
- Use narrow Promise patterns when needed for synchronous promise assignment,
  coordination, cancellation or deliberate microtask scheduling. Preserve
  concurrency, ordering, slot accounting and rejection handling when
  refactoring.

## Naming, units and formatting

- Name AbortSignal and AbortController variables for their cancellation scope
  using `_signal` and `_controller` suffixes. Use `signal` when the scope is
  unambiguous or an external API requires that property name.

- Use PascalCase for classes, interfaces and types, camelCase for methods,
  snake_case for variables, parameters, properties and filenames, and
  UPPER_SNAKE_CASE for constants. Keep domain types in the owning capability’s
  `types/` directory as `xyz.types.ts`. Use `xyz_interface.ts` for interfaces.
- Name public and private methods for the operation and its object, such as
  `processTaskDelivery()`, `renewAssignmentLease()` and
  `commitAssignmentOutcome()`. Distinguish optional lookups from required
  lookups, queries from mutations and validation from transformation.
  Preserve clear conventional names like `create()`, `run()` and `close()`,
  and names required by framework or library contracts. When renaming a
  method, update interfaces, implementations, callers, scripts, tests, test
  doubles and documentation together.
- Give meaningful limits and policies named constants. Show units in names
  such as `MAX_RESPONSE_BYTES` and `heartbeat_delay_ms`. Use explicit
  conversions such as `Time.secondsToMs(5)` where they help readability. Keep
  calculations such as `calculateHeartbeatDelayMs()` in the owning class.
- Reuse existing helpers. Wrap third-party utilities such as ID generation in
  narrow, cohesive classes where centralizing the dependency improves
  substitution or isolation. Use static methods for stateless utilities.
  Keep dependency-specific imports in those classes or their dedicated
  adapters. Framework and infrastructure adapters may use their SDKs directly.
  Avoid catch-all utility modules and wrappers that only add indirection.
- Use two-space indentation, semicolons, single quotes and `.js` extensions
  in relative imports. Separate logical stages with meaningful blank lines.
  Use multiline formatting for complex statements and control flow.
- Use one property per line in substantial multiline object literals and type
  declarations. Use one parameter or argument per line in substantial
  multiline declarations and calls. Avoid packing unrelated statements,
  properties or parameters onto the same line. Keep small, obvious expressions
  and object literals compact where readability is unaffected.
- Use explicit braces and multiline bodies for conditional statements and
  loops. Put each conditional return, throw, break or other operation on its
  own line inside the body.
- Use early returns to simplify nesting. Avoid dense one-line branches and
  nested ternaries. Use comments for decisions and non-obvious behavior,
  especially concurrency, protocol and resource ownership guarantees.

Run `make check-sdk-typescript` from the repository root to check handwritten
source for packed multiline parameters, arguments, object members and object
destructuring, and for unbraced or compressed conditional and loop bodies.
Review naming, cohesion and the readability of single-line expressions manually.

## Logging

Use the optional injected logger at the owning boundary. Use snake_case
metadata and concise, past-tense messages. Use debug for detail, info for
lifecycle summaries, warn for recoverable anomalies and error for failures.
Measure elapsed durations with a monotonic clock and include units in the
field name. Log identifiers, counts, sizes and durations. Omit credentials
and payloads from diagnostic output.

## Refactoring safety

Preserve existing behavior unless the task explicitly authorizes a behavioral
change. Keep these guarantees visible through any method extraction or change
in async control flow.

- Execution ownership and fencing, heartbeat timing, lease expiry and bounded
  HTTP operations, including checks against monotonic deadlines. Preserve
  the separate reconciliation window for already-sent completion and
  suspension requests.
- Stable operation identities and byte-for-byte replay of serialized requests.
  Retain caller-supplied idempotency keys for public mutations that require
  them. Keep HTTP retries and worker operation reconciliation distinct from
  durable task retries.
- RabbitMQ acknowledgement and rejection on the original delivery channel,
  execution slot ownership, and serialized checkpoints with confirmed
  revisions. A broker session can end while an HTTP claim or assignment still
  needs reconciliation.
- Forward deliveries from each active subscription to that subscription's own
  execution pool, including during broker setup. Pools last for the worker's
  lifetime and discard pending deliveries from closed sessions. Acknowledge a
  claimed delivery only after its assignment ends, before releasing the slot.
- Cancellation, graceful shutdown and resource cleanup. Preserve error
  classification and authentication handling.
- Public API and wire compatibility, including exact JSON and numeric
  precision guarantees.

## Git conventions

Use a one-line imperative commit subject, ideally at most 72 characters.
Use a conventional prefix and an optional scope, as in
`docs(sdk): clarify worker lifecycle`. Omit the commit body.
