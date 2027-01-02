# Releasing El Capitan

Release 0.9.0 publishes the Go SDK at `v0.9.0` and the TypeScript SDK at `0.9.0`.
The engine source has changed since 0.3.0, but this release includes no binaries
or container image. Build the engine from the `v0.9.0` tag. The canonical
repository is `vsinghania/el-capitan` and the TypeScript package is
`el-capitan-sdk`. The HTTP API and worker protocol each stay at `v1`.

The approved release commit receives three tags. The root tag `v0.9.0` and the Go
module tag `sdk/go/v0.9.0` are both required by the release workflows. The
TypeScript tarball is attached to a GitHub prerelease tagged
`typescript-sdk-v0.9.0`. Earlier tags remain unchanged.
Follow Semantic Versioning for artifacts. Before 1.0,
minor releases can make breaking changes with an explicit migration path.
Patch releases are for compatible fixes. Internal D0.x milestones are
historical. Components may version independently after the initial coordinated
release. Update the applicable workflow's version validation when releasing a
component separately.

## Engine compatibility

Release 0.3.0 includes [migration 14](configuration.md#upgrade-to-schema-14).
Workflow schedule management and scheduled run provenance require a schema 14
engine. The migration requires stopping all engine replicas and taking a
PostgreSQL backup; the down migration refuses to discard schedule data.

[Migration 13](configuration.md#upgrade-to-schema-13) pauses overall task
timeouts during durable suspension. When upgrading from schema 12 or earlier,
also stop workers and follow the schema 13 upgrade instructions before starting
the new revision. Task-wide timeouts require schema 12 or later. The previous
0.2.0 TypeScript prerelease supports timeouts and suspension operations over v1
but does not expose schedule management.

Both SDKs keep the existing v1 contracts, and workers from earlier releases can
share queues with 0.9.0 workers. Schedule operations need SDK 0.3.0 or later and a
schema 14 engine. See the [schedule API](../api/schedules-v1.md) for creation
replay and deletion semantics.

Release 0.4.0 renamed the worker concurrency option and keeps notifications
unacknowledged while tasks run. Deployments must raise the RabbitMQ
acknowledgement timeout before the new workers connect.
[Upgrade steps](operations.md#upgrade-workers-to-per-subscription-capacity)

Release 0.5.0 added `GetCurrentTenant` and `tenants.current()`, which need a
[schema 15](configuration.md#upgrade-to-schema-15) engine. The other operations
of both SDKs work with schema 14 and later. Tenant administration has no SDK client,
so its breaking change affects only direct HTTP and CLI callers.

Release 0.6.0 added an option to both SDKs that permits plain HTTP to one exact origin
outside loopback. It needs no engine change. The engine source at that version uses
[schema 16](configuration.md#upgrade-to-schema-16) and names its executable
`el-capitan`. Neither affects SDK users.

Release 0.7.0 renamed the product-level SDK types and turned task handlers into objects,
which broke existing SDK code. Follow the [migration guide](sdk-0.7-migration.md). The
SDK and engine can be upgraded separately. The release also added `GetBrokerCredentials`
and `tenants.getBrokerCredentials()`, which need a
[schema 17](configuration.md#upgrade-to-schema-17) engine and an API key with
`can_read_broker_credentials`. Existing operations and the worker protocol do not
change.

Release 0.8.0 added [display names](../api/task-definitions-v1.md#display-names) and changed
no existing operation. Both SDKs added an `update` operation for task and workflow
definitions and a display name in registrations and responses. These need a
[schema 18](configuration.md#upgrade-to-schema-18) engine, and an earlier engine rejects a
registration that contains a display name. Code that uses SDK 0.7.0 needs no change,
except a TypeScript class that implements a definition client interface itself, such as a
test double, which must add `update`. The SDK and engine can be upgraded separately.

Release 0.9.0 adds [one-time schedules](../api/schedules-v1.md#create-a-schedule), which
need a [schema 19](configuration.md#upgrade-to-schema-19) engine. An earlier engine
rejects their creation. Code that uses SDK 0.8.0 needs no change, except an exhaustive
TypeScript `switch` over the schedule types or statuses. Upgrade every client that reads
schedules before anyone creates a one-time schedule, because SDKs up to 0.8.0 cannot decode a
schedule list that contains one. Version 0.8.0 was prepared but not published, so 0.9.0 is
also the first published release with display names.

## Rehearse the release

Run `npm ci --prefix sdk/typescript`, `make check test-race`, and the
[integration and fault checks](reliability.md). Run `make demo` from a clean
checkout and confirm that all four DAG nodes finish. Run the security scans
and review results before deciding to publish.

| Artifact | Verification before publication |
| --- | --- |
| Go SDK | `scripts/check-go-sdk-release.sh local` runs tests with `GOWORK=off` and builds a separate external consumer using a temporary local replacement. Compiled examples and consumers use only public SDK packages. |
| TypeScript SDK | Run `npm test --prefix sdk/typescript` and `scripts/check-npm-release.sh /path/to/existing/artifact-directory`. It builds, inventories and packs the tarball, then installs it in an independent ESM project and compiles and runs client and worker examples. Run both TypeScript integration targets for live execution. |
| Binaries | Build `./cmd/el-capitan` as `el-capitan` with Go 1.27.5 using `GOWORK=off` and `CGO_ENABLED=0` for linux/amd64 and linux/arm64. Inspect the packaged attribution and check `SHA256SUMS`. |
| Containers | Build for linux/amd64 and linux/arm64. Run `scripts/smoke-release-image.sh IMAGE` for each local image. It verifies migration completion, both operational endpoints, administrative commands, the non-root UID, and bundled license material. Use separate `SMOKE_HTTP_PORT`, `SMOKE_POSTGRES_PORT` and `SMOKE_RABBITMQ_PORT` values when needed. |
| Security and licensing | Check each image's vulnerability results, CycloneDX SBOM and APK version/license metadata. Review the exact release image's required notices and corresponding-source materials before publication. See [distribution licenses](distribution-licenses.md). |
| Documentation | Check local links, compare public API examples with the current SDKs and check installation links after publication. |

Run **Extended verification**, **Security** and **CodeQL** deliberately on
the candidate revision. Review the results alongside the [PR checks](../CONTRIBUTING.md#github-actions).
The three release workflows support manual `rehearse`, `prepare`, and
`publish` runs. Rehearsal is the default and works in a private repository.
Use `prepare` on protected, public `main` at the tagged release commit to
create a candidate eligible for publication.

Container builds and tests pull Docker Official Images from Docker's verified
Amazon ECR Public namespace. Security and release scans pull the same
digest-pinned Trivy image from Aqua Security's public GHCR package. These
pulls work without registry credentials.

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

- Confirm the name `el-capitan`, product El Capitan and default branch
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
  to `v*` and `sdk/go/v*` before creating the release tags. Use a
  creation ruleset with a maintainer bypass and a separate ruleset that
  restricts updates and deletions without that bypass. Review historical branch deletion
  candidates privately before enabling automatic deletion of subsequently
  merged branches.
- Keep repository Actions permissions read-only by default. Enable Dependabot
  alerts, secret scanning and push protection, and private vulnerability
  reporting. Keep CodeQL advanced workflow permissions scoped to analysis.
  Dispatch `codeql.yml` manually on a public repository. A supported private
  repository can set `ENABLE_PRIVATE_CODEQL=true` after enabling Code Security.
  Public and private feature availability varies by GitHub plan. Confirm each
  setting in the repository after publication.
- Configure a `public-release` environment allowing deployments from
  `main`. If reviewers are available and the repository supports approval
  rules, configure a reviewer. A sole maintainer can use the separate
  candidate review and explicit publish dispatch described above.
- Check `npm view el-capitan-sdk version maintainers --registry https://registry.npmjs.org`.
  The release preparation check returned HTTP 404 for this name; the prior
  TypeScript releases were GitHub tarballs. Confirm npm status again before
  publication, and confirm the publishing account's identity and permissions. If
  the package is new, the maintainer needs an authenticated npm account with
  2FA to bootstrap the exact reviewed tarball. Revalidate the checksum and run
  `scripts/check-release-tags.sh VERSION REVIEWED_COMMIT` just before the
  authorized manual publish. The first manual publish has no Actions OIDC
  provenance. Configure
  the trusted publisher afterward for `vsinghania/el-capitan`,
  `release-npm.yml`, environment `public-release`, with direct publish
  enabled. The workflow uses a GitHub-hosted runner, Node.js 22 and a
  compatible npm 11 CLI. Configure trust close to the first OIDC publish so
  the configuration can bind within npm's two-day window. npm generates
  provenance automatically for eligible OIDC publishes from a public
  repository to a public package. Check the current
  [npm setup and expiry rules](https://docs.npmjs.com/trusted-publishers/).
- Check the [container registry permissions](https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-container-registry).
  GHCR package visibility is managed separately from repository visibility.
  Link the package to this repository for Actions access and explicitly make
  the approved version available to anonymous consumers. Publish versioned
  manifests and use their digests for immutable deployments.

## Rename and verify while private

1. After explicit owner approval, merge the readiness PRs in phase order.
2. Check target-name availability from the owner account and record the current
   GitHub repository ID. Rename the existing repository to `el-capitan` in
   GitHub Settings. Verify the ID, private visibility, history, branches,
   PRs and issues after the rename.
3. Update each checkout's `origin` to the canonical repository and fetch. Review
   worktree and workspace links before moving any local directories.

   ```sh
   git remote set-url origin https://github.com/vsinghania/el-capitan.git
   git remote -v
   git fetch --all --prune
   ```

4. Run correctness and integration CI, security, the demo and the three release
   rehearsals. Confirm the repository identity in the release guards, SDK
   metadata, integrations, repository rules and registry configuration.
   Live preparation and publication require public visibility.
5. Review the private security audit, including historical personal
   information and unavailable surfaces. Review any previously pinned SDK
   consumers and the attribution and corresponding-source obligations.
   Resolve open blockers before the visibility change.

## Publication order

1. Obtain explicit owner approval for the coordinated release after the release
   preparation PR passes verification and is merged.
2. Confirm public repository visibility and security controls. Clone anonymously
   from a clean environment and confirm the expected revision and SDK identities.
3. At the approved `main` revision, create and push `v0.9.0` and
   `sdk/go/v0.9.0` at that same commit. The Go SDK is public once its tag is
   pushed, and the Go proxy keeps it permanently.
4. Run the **npm release** workflow in `prepare` mode with version `0.9.0` and
   review its candidate as described above.
5. Attach the reviewed tarball to a GitHub prerelease, without rebuilding it.
   `NOTES_FILE` holds the changelog section, install command, source commit,
   preparation run and tarball SHA-256.

   ```sh
   gh release create typescript-sdk-v0.9.0 el-capitan-sdk-0.9.0.tgz \
     --repo vsinghania/el-capitan --target REVIEWED_COMMIT --prerelease \
     --title "El Capitan TypeScript SDK 0.9.0" --notes-file NOTES_FILE
   ```

   If the package moves to the npm registry, publish the same candidate through
   the workflow, or use the manual first-publication bootstrap above.
6. If this release includes the engine, run the **Container release** and
   **GitHub release** workflows in `prepare` mode, then publish their reviewed
   candidates. Verify that the final manifest has both platform digests. Retain
   the manifest digests, SBOMs, APK inventories, attribution and review record.
7. Verify all public assets, links and independent installations. Then give
   consumers the version, tag, artifact URL and SHA-256.

## Verify after publication

- In a fresh environment, run
  `scripts/check-go-sdk-release.sh v0.9.0` with the normal Go proxy.
  Confirm the module's license and public import path from a clean module cache.
- Install the TypeScript SDK from its release URL in an external Node.js ESM
  project. Compare the tarball with the reviewed SHA-256. Compile the two
  consumer examples against its declarations. Verify client and worker creation,
  and npm provenance when published through OIDC.
- If an image was published, pull it anonymously on each architecture. Check digest,
  OCI metadata, configured user, migrations and health. Use
  `scripts/smoke-release-image.sh IMAGE` to exercise the pulled image.
- Submit and inspect a task and DAG using public v1 APIs and exercise the Go
  and TypeScript workers in the same run. Check the GitHub release notes,
  artifact checksums, SDK and image links, and documentation after confirming
  access from an independent consumer environment.
