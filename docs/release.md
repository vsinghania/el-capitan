# Releasing El Capitan

The first public release aligns the engine and Go SDK at `v0.1.0`, the TypeScript
SDK at `0.1.0`, and the container image at
`ghcr.io/vsinghania/workflow-engine:0.1.0`. The repository and Go module
paths retain their existing names. The HTTP API and worker protocol each stay
at `v1`.

The root tag is `v0.1.0`. The Go SDK module at
`github.com/vsinghania/workflow-engine/worker-sdk/go` uses the nested tag
`worker-sdk/go/v0.1.0`. Follow Semantic Versioning for artifacts. Before 1.0,
minor releases can make breaking changes with an explicit migration path.
Patch releases are for compatible fixes. Internal D0.x milestones are
historical. Components may version independently after the initial coordinated
release. Update the applicable workflow's version validation when releasing a
component separately.

## Rehearse the release

Run `npm ci --prefix worker-sdk/typescript`, `make check test-race`, and the
[integration and fault checks](reliability.md). Run `make demo` from a clean
checkout and confirm that all four DAG nodes finish. Run the security scans
and review results before deciding to publish.

| Artifact | Verification before publication |
| --- | --- |
| Go SDK | `scripts/check-go-sdk-release.sh local` runs tests with `GOWORK=off` and builds a separate external consumer using a temporary local replacement. Compiled examples and consumers use only public SDK packages. |
| TypeScript SDK | Run `npm test --prefix worker-sdk/typescript` and `scripts/check-npm-release.sh /path/to/existing/artifact-directory`. It builds, inventories and packs the tarball, then installs it in an independent ESM project and compiles and runs client and worker examples. Run both TypeScript integration targets for live execution. |
| Binaries | Build with Go 1.27.5 using `GOWORK=off` and `CGO_ENABLED=0` for linux/amd64 and linux/arm64. Inspect the packaged attribution and check `SHA256SUMS`. |
| Containers | Build for linux/amd64 and linux/arm64. Run `scripts/smoke-release-image.sh IMAGE` for each local image. It verifies migration completion, both operational endpoints, the non-root UID, and bundled license material. Use separate `SMOKE_HTTP_PORT`, `SMOKE_POSTGRES_PORT` and `SMOKE_RABBITMQ_PORT` values when needed. |
| Security and licensing | Check each image's vulnerability results, CycloneDX SBOM and APK version/license metadata. Review the exact release image's required notices and corresponding-source materials before publication. See [distribution licenses](distribution-licenses.md). |
| Documentation | Check local links, compare public API examples with the current SDKs and check installation links after publication. |

The GitHub release workflows generate dry-run artifacts on relevant PRs. A
manual run on `main` defaults to validation only. Publication requires
`publish=true`, public visibility, both release tags pointing to the selected
`main` commit, and the `public-release` environment. Only publisher jobs
receive write or OIDC permissions.

## Owner checklist for GitHub and registries

- Keep the name `workflow-engine`, product El Capitan and default branch
  `main`. Set the description to “Durable, multi-tenant workflow orchestration
  engine with Go and TypeScript SDKs.” Suggested topics include
  `workflow-engine`, `workflow-orchestration`, `durable-execution`,
  `distributed-systems`, `golang`, `typescript`, `postgresql`, `rabbitmq`,
  `multi-tenancy`, `dag`, and `task-queue`.
- Protect `main` with a branch ruleset or branch protection. Require pull
  requests and the successful `check` and `integration` jobs, plus
  `dependencies`, `secrets` and `container` after verifying their stable GitHub
  check names. Keep independent approvals optional for a sole maintainer.
  Block force pushes and branch deletion. Set tag rules for the two release
  namespaces if supported. Review historical branch deletion candidates
  privately before enabling automatic deletion of subsequently merged branches.
- Keep repository Actions permissions read-only by default. Enable Dependabot
  alerts, secret scanning and push protection, and private vulnerability
  reporting. Keep CodeQL advanced workflow permissions scoped to analysis.
  Public visibility activates `codeql.yml` automatically. A supported private
  repository can set `ENABLE_PRIVATE_CODEQL=true` after enabling Code Security.
  Public and private feature availability varies by GitHub plan. Confirm each
  setting in the repository after publication.
- Configure a `public-release` environment allowing deployments from
  `main`. If reviewers are available and the repository supports approval
  rules, configure a reviewer. Otherwise the maintainer's explicit dispatch
  is the release approval.
- Confirm npm availability and ownership of `workflow-engine-worker`.
  If the package has never been published, the owner can bootstrap the exact
  verified tarball from a local npm account with publish access and 2FA.
  That first manual publish does not use Actions OIDC provenance. Configure
  the trusted publisher afterward for `vsinghania/workflow-engine`,
  `release-npm.yml`, environment `public-release`. The workflow uses a
  GitHub-hosted runner, Node.js 22 and a compatible npm 11 CLI. Use the
  trusted workflow for subsequent eligible publishes. npm provenance requires
  a public source repository and package. Check the current
  [npm setup and expiry rules](https://docs.npmjs.com/trusted-publishers/).
- Check the [container registry permissions](https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-container-registry).
  GHCR package visibility is managed separately from repository visibility.
  Link the package to this repository for Actions access and explicitly make
  the approved version available to anonymous consumers. Publish versioned
  manifests and use their digests for immutable deployments.

## Publication order

1. After explicit owner approval, merge the readiness PRs in phase order.
   Confirm no open security or privacy blockers. Resolve any approved history
   or credential remediation before the visibility change.
2. Make the repository public. Configure and verify security controls.
   Clone anonymously from a clean environment and confirm the expected
   revision, SDK names and image path.
3. At the approved release revision, create and push the two version tags.
   Dispatch the npm release workflow with publishing enabled, or use the
   first-publication bootstrap if the package does not exist yet.
4. Dispatch **Container release** with publishing enabled. Verify that the
   published manifest has both platform digests. Record and retain the exact
   published digests, SBOMs and license materials.
5. Dispatch **GitHub release** with publishing enabled. It uses the existing
   root tag, changelog notes, binary archives and checksums. It creates no tag.
6. Verify all public assets, links and independent installations.

## Verify after publication

- In a fresh environment, run
  `scripts/check-go-sdk-release.sh v0.1.0` with the normal Go proxy.
  Confirm the module's license and public import path from a clean module cache.
- Install `workflow-engine-worker@0.1.0` from npm in an external Node.js ESM
  project. Compile the two consumer examples against its declarations. Verify
  client and worker creation and npm provenance when published through OIDC.
- Pull the versioned GHCR image anonymously on each architecture. Check digest,
  OCI metadata, configured user, migrations and health. Use
  `scripts/smoke-release-image.sh IMAGE` to exercise the pulled image.
- Submit and inspect a task and DAG using public v1 APIs and exercise the Go
  and TypeScript workers in the same run. Check the GitHub release notes,
  artifact checksums, SDK and image links, and documentation after confirming
  access from an independent consumer environment.
