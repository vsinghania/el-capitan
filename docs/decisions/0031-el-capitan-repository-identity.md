# ADR 0031 — El Capitan repository identity

Status accepted for public release preparation.

Rename the existing GitHub repository to `vsinghania/el-capitan` before the
first public release. The server module is `github.com/vsinghania/el-capitan`,
the Go SDK module is `github.com/vsinghania/el-capitan/worker-sdk/go`, and
the public container image is `ghcr.io/vsinghania/el-capitan`. These paths
align distribution with the El Capitan product name.

The Go SDK keeps its `workflow` package name and nested `worker-sdk/go/` tag
prefix. Existing Go consumers must update their imports and module requirement
together. The npm package remains `workflow-engine-worker`, the executable
remains `workflow-engine`, and runtime identifiers and protocols retain their
existing contracts.

The repository owner performs the rename in GitHub after the migration merges,
with the repository still private. Using the existing repository preserves its
identity, history, and review records. The [release guide](../release.md)
describes the cutover and separate public release checks.
