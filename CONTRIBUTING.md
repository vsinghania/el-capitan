# Contributing to El Capitan

Use the [code of conduct](CODE_OF_CONDUCT.md) when participating. Report
suspected vulnerabilities privately as described in [the security policy](SECURITY.md).

## Develop locally

Install Go 1.27.5 or later, Node.js 22 or later, npm, Docker with Compose v2,
make, and OpenSSL. Run `npm ci --prefix sdk/typescript`, then
`make check`. Use `make demo` to exercise an end-to-end workflow.

The server runs from `cmd/el-capitan`. Business capabilities and their
private persistence adapters live under `internal/`. The Go and TypeScript SDKs
live under `sdk/` and depend on the contracts in `api/`. See the
[architecture guide](docs/architecture.md), the root [Go guidelines](AGENTS.md)
and the [TypeScript guidelines](sdk/typescript/AGENTS.md).

## Verify changes

- Format Go with `make fmt`. Run `make check` for each Go module's vet, build
  and tests, TypeScript checks and tests, and generated SDK checks.
- Run `make test-race` for concurrency and lifecycle changes.
- Run `make env infra-up migrate startup-check` for integration dependencies.
  Then run `make test-integration` and the relevant [reliability and SDK
  integration targets](docs/reliability.md). Use `make infra-stop` to stop
  containers and keep the volumes.
- Run `make test-bruno` after changing the HTTP API or the
  [Bruno collection](api/bruno/README.md). It uses its own disposable stack.
- After changing a wire specification, run `make generate-sdk`. Update fixtures,
  public mappings and examples with the specification. The Go modules must
  also build independently with `GOWORK=off`.
- Add migrations as explicit versioned files. Exercise the supported upgrade
  path using retained data and describe how to recover if the migration fails.

## GitHub Actions

Every PR, including documentation changes, runs CI and Security. New commits
cancel superseded runs for that PR. Both workflows also support manual runs.
Use PRs for changes to `main`. A direct push does not start verification.

- `check` runs `make check test-race` with pinned Go and Node 22.
- `integration` vets the integration and reliability packages, migrates a fresh
  PostgreSQL schema and runs `make test-integration` and both packed TypeScript
  consumer targets against PostgreSQL and RabbitMQ.
- `dependencies` checks both Go modules with govulncheck and audits npm.
  `secrets` scans files and reachable Git history with redacted output.
  `container` scans the engine image for high and critical vulnerabilities.

Run **Extended verification** on changes to execution, recovery, broker
permissions or the demo, and before release. It runs the reliability and
restart tests and the platform smoke test, then checks the clean and repeat demo
and retained volumes.
For the local equivalent, run the following on isolated infrastructure.

```sh
make env infra-up migrate startup-check
make test-workflow-reliability test-phase4-restart test-phase2-broker
make smoke-platform
make demo
make demo
make demo-stop infra-stop
```

Run **CodeQL** deliberately for security-sensitive changes and release review.
It builds both Go modules independently and analyzes JavaScript and TypeScript
without a build. Use **Security** for an explicit audit. Fault injection and
performance tests remain opt-in. See the [release guide](docs/release.md).

### Required check migration

GitHub currently requires all five job names above. For a separate consolidation
PR, move normal verification, dependency auditing and secret scanning into
`check`. Verify its full successful run alongside the existing required checks.
After that run, the owner can approve changing required contexts to `check` alone.
Retire the four old automatic jobs after confirming the protection change.
Keep manual full-history and container scans and preserve the release tag rules.

## Open a pull request

Explain the problem and your approach, link related issues, and list the checks
you ran. Include compatibility, security, schema and configuration implications
where relevant. Keep unrelated changes out of the PR. Update documentation for
changed behavior. Add an [ADR](docs/decisions/) for significant decisions and
identify the trade-offs and any open proposals.
