# ADR 0031 — El Capitan release identities

Status accepted for the first public release. This updates the distribution
identities recorded in [ADR 0001](0001-module-and-toolchain.md) and
[ADR 0026](0026-sdk-modules-and-protocol.md).

The owner will rename the existing repository to `vsinghania/el-capitan`
while it is private. The server module is `github.com/vsinghania/el-capitan`.
Both language SDKs live under `sdk/` because each provides a client and a
worker. The Go SDK keeps the `workflow` package name (until
[ADR 0040](0040-sdk-naming-and-task-handlers.md)) and uses the module
`github.com/vsinghania/el-capitan/sdk/go` and tag `sdk/go/v0.1.0`. The npm
package is `el-capitan-sdk`, and the container image is
`ghcr.io/vsinghania/el-capitan`.

Consumers of the old Go SDK path must update their imports and module
requirement together. TypeScript consumers of the prior package name must
update the dependency and import specifiers. The executable was
`workflow-engine` until it was [renamed](#executable-name) as well. The existing
HTTP and worker protocols, configuration names and persisted identifiers carry
forward.

Renaming the repository preserves its GitHub identity and review history.
The [release guide](../release.md#rename-and-verify-while-private) records
the cutover and verification sequence.

## Executable name

After release 0.5.0 the executable became `el-capitan`, built from
`cmd/el-capitan`, so that commands carry the product's name. The binary archives of
later releases are named after it. There is no alias for the old name, because
callers would keep depending on it. Released tags and assets stay as they are.

The Compose project, service and local image originally retained the old name
for compatibility. After release 0.6.0 they were renamed to `el-capitan`
(with local image tag `el-capitan:dev`). The shared network aliases and
protocols are unchanged. The old data volumes remain available by choosing the
previous project name explicitly; see the [upgrade notes](../configuration.md#upgrade-from-the-old-compose-project-name).
