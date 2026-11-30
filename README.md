# Workflow Engine

A durable execution service in Go with a Go worker SDK, developed and published independently of its consumers. Start with durable background jobs, then grow into multi-task workflows.

## Product scope

Applications submit jobs and inspect outcomes through the service API. Consumer-owned Go workers register handlers through the SDK, which handles worker communication, heartbeats, cancellation signalling and result reporting. Only the service accesses execution storage.

The first release targets a local, trusted setup with one consuming application and multiple workers. It will provide submission deduplication, compatible task dispatch, per-task-type retry and timeout policies within service limits, crash recovery, stale-result rejection, durable results and attempt history, and basic telemetry.

Consumers own task code, worker deployment, external credentials and safe handling of repeated external effects. Execution is at least once with bounded attempts; timeouts signal cancellation but cannot forcibly terminate arbitrary Go handlers.

An embedded engine library, shared deployment security and per-job policy overrides are outside the first release. Multi-task workflows and additional language SDKs follow later. Scheduling, approvals, artifacts and an operator UI remain future candidates. See [ADR 0002](docs/decisions/0002-service-and-consumer-boundary.md) for the accepted product boundary.

## Development

Install the latest patch release of [Go 1.27](https://go.dev/doc/install) and Make, then run from this directory:

```sh
go version
make check
```

`make check` verifies formatting, runs `go vet` and `go test`, and builds all packages. Format changed Go files with `make fmt`.

The module path is `github.com/vsinghania/workflow-engine`, with the root package named `workflow`. The initial supported Go release line is 1.27; use its latest patch release. The project currently has no third-party Go dependencies, so no `go.sum` is needed.

## Current status

This is the initial module scaffold. There is no runnable service, worker SDK or durable execution implementation yet, and no behavior tests have been added. The first planned increment is a distributed job processor with durable single-task jobs, a versioned worker protocol, a Go SDK and recovery across multiple workers.

Persistence and transport choices remain proposals. No database or other product is required to build and check the scaffold.

## Project documents

- [Plan](docs/plan.md): milestones, architecture proposals and acceptance criteria.
- [Engineering guidelines](AGENTS.md): conventions and practices.
- [Module and toolchain decision](docs/decisions/0001-module-and-toolchain.md): initial module identity and Go baseline.
- [Service and consumer boundary](docs/decisions/0002-service-and-consumer-boundary.md): product scope, responsibilities and first-release boundaries.

CI runs the same `make check` command on the supported Go release line. Add private implementation packages under `internal/` and executable wiring under `cmd/` as behavior is introduced; public contracts belong in deliberately exported packages.
