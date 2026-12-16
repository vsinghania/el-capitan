# ADR 0001: Module identity and Go baseline

- Status: Accepted
- Date: 2026-11-28

[ADR 0031](0031-el-capitan-repository-identity.md) updates the module path for
the first public release.

## Context

The engine needs a Go module identity and a toolchain baseline before implementation begins. Consumers must be able to use independently published versions without sibling checkouts or local path replacements.

## Decision

- Use `github.com/vsinghania/workflow-engine` as the module path, following the owner's existing GitHub namespace and this workspace's project name.
- Name the root Go package `workflow`.
- Set the minimum Go version to `1.27.0`. Initially support the Go 1.27 release line and use its latest patch for development and CI.
- Start without third-party dependencies. Add and pin dependencies when the implementation needs them.
- Use Go's standard formatting, vetting, testing and build commands through a small Makefile. CI runs the same checks.

## Consequences

The eventual GitHub repository must match this path before publishing the module. Creating this scaffold does not create or publish a remote repository. Changing the module path later requires updating imports and consumer guidance.

The root package is a documentation-only scaffold until useful public contracts are implemented. Application wiring and private implementation packages will be added as needed.

This decision does not select persistence, polling, a broker, a transport framework or deployment infrastructure. Those choices remain subject to separate ADRs.
