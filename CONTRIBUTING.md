# Contributing to El Capitan

Use the [code of conduct](CODE_OF_CONDUCT.md) when participating. Report
suspected vulnerabilities privately as described in [the security policy](SECURITY.md).

## Develop locally

Install Go 1.27.5 or later, Node.js 22 or later, npm, Docker with Compose v2,
make, and OpenSSL. Run `npm ci --prefix worker-sdk/typescript`, then
`make check`. Use `make demo` to exercise an end-to-end workflow.

The server runs from `cmd/workflow-engine`. Business capabilities and their
private persistence adapters live under `internal/`. The Go and TypeScript SDKs
live under `worker-sdk/` and depend on the contracts in `api/`. See the
[architecture guide](docs/architecture.md), the root [Go guidelines](AGENTS.md)
and the [TypeScript guidelines](worker-sdk/typescript/AGENTS.md).

## Verify changes

- Format Go with `make fmt`. Run `make check` for each Go module's vet, build
  and tests, TypeScript checks and tests, and generated SDK checks.
- Run `make test-race` for concurrency and lifecycle changes.
- Run `make env infra-up migrate startup-check` for integration dependencies.
  Then run `make test-integration` and the relevant [reliability and SDK
  integration targets](docs/reliability.md). Use `make infra-stop` to stop
  containers and keep the volumes.
- After changing a wire specification, run `make generate-sdk`. Update fixtures,
  public mappings and examples with the specification. The Go modules must
  also build independently with `GOWORK=off`.
- Add migrations as explicit versioned files. Exercise the supported upgrade
  path using retained data and describe how to recover if the migration fails.

## Open a pull request

Open a pull request in the [El Capitan repository](https://github.com/vsinghania/el-capitan).
Explain the problem and your approach, link related issues, and list the checks
you ran. Include compatibility, security, schema and configuration implications
where relevant. Keep unrelated changes out of the PR. Update documentation for
changed behavior. Add an [ADR](docs/decisions/) for significant decisions and
identify the trade-offs and any open proposals.
