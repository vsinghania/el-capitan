# Releasing El Capitan

The first public release aligns the engine and Go SDK at `v0.1.0`, the TypeScript
SDK at `0.1.0`, and the container image at
`ghcr.io/vsinghania/el-capitan:0.1.0`. The product is El Capitan, the
[GitHub repository](https://github.com/vsinghania/el-capitan) is `el-capitan`,
and the root Go module is `github.com/vsinghania/el-capitan`. The executable
is `workflow-engine` and the npm package is `workflow-engine-worker`.
The HTTP API and worker protocol each stay at `v1`.

The root tag is `v0.1.0`. The Go SDK module at
`github.com/vsinghania/el-capitan/worker-sdk/go` uses the nested tag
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

The three release workflows build on relevant PRs and support manual
`rehearse`, `prepare`, and `publish` runs. Rehearsal is the default. It is
available while the repository is private. Use `prepare` on public `main` at
the tagged release commit to create a candidate eligible for publication.

## Review and approve the candidate

1. Open the successful preparation run. Download its candidate artifact and
   record the version, commit, run ID, and SHA-256 of `REVIEW-SHA256SUMS` from
   the run summary. Confirm the digest locally and run
   `sha256sum -c REVIEW-SHA256SUMS` from the extracted directory.
2. Review the exact files listed in that manifest. For containers, review the
   archive, image config identity, CycloneDX SBOM, APK version and license
   inventory, and bundled attribution for **each** architecture. Review the
   high and critical vulnerability report, including unfixed findings, and
   resolve applicable Alpine notice and corresponding-source requirements.
   For npm and binaries, check the tarballs, included licenses and notices,
   and the audit or checksum evidence. Keep the downloaded evidence and record
   the disposition privately before authorizing publication.
3. Dispatch the same workflow from `main` in `publish` mode with the reviewed
   version, candidate run ID, and checksum-list SHA-256. For a sole maintainer,
   supplying those values after review is the approval step. The publisher
   requires a successful preparation run from the same workflow, repository,
   and `main` commit. It downloads and verifies that candidate's complete
   file inventory and publishes the reviewed bytes without rebuilding.
   If the artifact expires or `main` advances, prepare and review a new
   candidate. Preserve the review evidence outside Actions before artifact
   retention expires.

The `public-release` environment can add a second approval when available.
Only the publisher jobs receive the workflow's publishing permission.
Each publisher checks the **remote** engine and Go SDK tags again immediately
before a registry write or GitHub release creation. Both tags must resolve to
the prepared commit, including through annotated tags. Container promotion also
verifies the loaded image config IDs and matches both pushed manifests to the
reviewed identities before creating the versioned index.

## Owner checklist for GitHub and registries

- Verify the repository name is `el-capitan`, product El Capitan and default branch
  `main`. Set the description to “Durable, multi-tenant workflow orchestration
  engine with Go and TypeScript SDKs.” Suggested topics include
  `workflow-engine`, `workflow-orchestration`, `durable-execution`,
  `distributed-systems`, `golang`, `typescript`, `postgresql`, `rabbitmq`,
  `multi-tenancy`, `dag`, and `task-queue`.
- Protect `main` with a branch ruleset or branch protection. Require pull
  requests and the successful `check` and `integration` jobs, plus
  `dependencies`, `secrets` and `container` after verifying their stable GitHub
  check names. Keep independent approvals optional for a sole maintainer.
  Block force pushes and branch deletion. Apply [tag rulesets](https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/managing-rulesets/available-rules-for-rulesets)
  to `v*` and `worker-sdk/go/v*` before creating the release tags. Use a
  creation ruleset with a maintainer bypass and a separate ruleset that
  restricts updates and deletions without that bypass. Review historical branch deletion
  candidates privately before enabling automatic deletion of subsequently
  merged branches.
- Keep repository Actions permissions read-only by default. Enable Dependabot
  alerts, secret scanning and push protection, and private vulnerability
  reporting. Keep CodeQL advanced workflow permissions scoped to analysis.
  Public visibility activates `codeql.yml` automatically. A supported private
  repository can set `ENABLE_PRIVATE_CODEQL=true` after enabling Code Security.
  Public and private feature availability varies by GitHub plan. Confirm each
  setting in the repository after publication.
- Configure a `public-release` environment allowing deployments from
  `main`. If reviewers are available and the repository supports approval
  rules, configure a reviewer. A sole maintainer can use the separate
  candidate review and explicit publish dispatch described above.
- Check `npm view workflow-engine-worker version maintainers --registry https://registry.npmjs.org`.
  The readiness check returned HTTP 404 for this name. Confirm its status
  again, and confirm the publishing account's identity and permissions. If
  the package is new, the maintainer needs an authenticated npm account with
  2FA to bootstrap the exact reviewed tarball. Revalidate the checksum and run
  `scripts/check-release-tags.sh VERSION REVIEWED_COMMIT` just before the
  authorized manual publish. The first manual publish has no Actions OIDC
  provenance. Configure
  the trusted publisher afterward for `vsinghania/el-capitan`,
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

1. After explicit owner approval, merge the three readiness PRs and the
   migration PR in stack order. Complete the
   [private repository cutover](#private-repository-cutover). Confirm no open
   security or privacy blockers. Resolve any approved history or credential
   remediation before the visibility change.
2. Make the repository public. Configure and verify security controls.
   Clone anonymously from a clean environment and confirm the expected
   revision, SDK names and image path.
3. At the approved release revision, create and push the two version tags.
   Run all three workflows in `prepare` mode and review their candidates.
4. Publish the reviewed npm candidate through its workflow, or use the manual
   first-publication bootstrap for a new package.
5. Publish the reviewed **Container release** candidate. Verify the final
   manifest has both platform digests. Retain the manifest digests, SBOMs,
   APK inventories, attribution and review record.
6. Publish the reviewed **GitHub release** candidate at the existing root tag.
   The candidate contains the changelog notes, binary archives and checksums.
7. Verify all public assets, links and independent installations.

## Private repository cutover

After all four PRs have merged and their checks have passed, the repository
owner opens **Settings → General**, changes the repository name to
`el-capitan`, and confirms the rename. Keep the repository private during
this cutover.

1. Check the canonical URL and confirm the repository still has GitHub ID
   `1485734737` and private visibility. Confirm commit history, historical
   issues and PRs, and intended branches are accessible.
2. Update `origin` in existing checkouts. Choose the command for your transport.

   ```sh
   git remote set-url origin git@github.com:vsinghania/el-capitan.git
   # For HTTPS instead
   git remote set-url origin https://github.com/vsinghania/el-capitan.git
   ```

   ```sh
   git remote -v
   git fetch --all --prune
   ```

   Existing checkouts and linked worktrees can stay in place. If you move a
   checkout separately, update any path-based trust entries in the local
   Codex configuration and any development scripts that point to it.
3. Verify workflow recognition, run correctness, integration and security CI,
   and run all three release workflows in `rehearse` mode. Confirm that the
   release scripts target `vsinghania/el-capitan`. Live `prepare` and
   `publish` checks require the approved public release revision and remote
   tags.
4. Verify branch protection, rulesets, connected apps and integrations, and
   Dependabot settings. Review the intended npm trusted publisher repository
   and GHCR destination against the owner checklist above.
5. Coordinate the SDK path change with private consumers. Knowledge Park's
   workflow integration pins an SDK pseudo-version under the previous path
   and fetches an engine commit from the previous repository URL. Update its
   imports, module pin, checksums and source-fetch URL together when moving
   to a revision that declares the renamed SDK.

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
