# ADR 0007: Chi HTTP routing

- Status: Accepted
- Date: 2026-12-01

## Decision

Replace `http.ServeMux` with the pinned
[chi v5.5.0 router](https://github.com/go-chi/chi/releases/tag/v5.5.0).
Continue to use standard `net/http` handlers, request contexts, server timeouts and
shutdown ownership. Do not add a second controller or routing abstraction.

Capability controllers expose `RegisterRoutes(chi.Router)`. The HTTP server owns
router creation, operational routes, JSON fallback responses and middleware
composition. Framework imports stay at the HTTP adapter boundary; domain services,
repository interfaces, PostgreSQL and RabbitMQ behavior remain unchanged.

Install the existing deadline/metrics middleware through `router.Use` so it can
read chi's completed route context before the router releases it. Record bounded
method/template labels rather than request paths. HEAD shares GET's metric label;
unmatched paths use `/`. Controller failure logs include method and template.

Register HEAD explicitly for every GET endpoint. Register job method fallbacks
before their specific methods to preserve the existing JSON 405 responses and
`Allow` headers for other standard methods. Operational method mismatches retain
the existing shared JSON 404 fallback. Avoid new redirect or slash-normalization
middleware that would broaden accepted submission paths.

Chi supplies standard `Request.PathValue` values. When it routes using `RawPath`,
the inspection boundary unescapes the identifier once to preserve existing
identifier validation. When it routes using the decoded `Path`, it does not
unescape again. Regression tests cover encoded underscores, encoded slashes and
encoded percent sequences.

## Consequences

Only the HTTP routing dependency and adapter wiring change. There are no schema,
migration or worker-protocol changes. Existing Go service contracts, OpenAPI and
Bruno requests remain unchanged. Chi types do not enter core packages.

Tests cover route parameters, job method responses, explicit HEAD routing,
operational endpoints, JSON fallbacks, bounded metrics and sanitized operation
logs. Existing admission contracts, real persistence/broker checks and HTTP drain
tests remain applicable. Router migration does not implement dispatch or workers.
