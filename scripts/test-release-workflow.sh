#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
mkdir "$scratch/bin" "$scratch/candidate"

# Exercise both tag representations and change the simulated remote after review.
GITHUB_SHA=$(git rev-parse HEAD)
export GITHUB_SHA
export GITHUB_RUN_ID=456 REVIEWED_RUN_ID=456 RELEASE_MODE=prepare
RELEASE_VERSION=$(node -p 'require("./sdk/typescript/package.json").version')
export RELEASE_VERSION
export GITHUB_REPOSITORY=vsinghania/el-capitan
export GITHUB_REF=refs/heads/main GITHUB_REF_PROTECTED=true RELEASE_REPOSITORY_VISIBILITY=public
export GITHUB_STEP_SUMMARY="$scratch/summary" REMOTE_REFS="$scratch/refs" RUN_RESPONSE="$scratch/run"
export PATH="$scratch/bin:$PATH"
export REAL_GIT
REAL_GIT=$(command -v git)
cat > "$scratch/bin/git" <<'STUB'
#!/bin/sh
set -eu
if [ "$1" = ls-remote ]; then
    test "$3" = https://github.com/vsinghania/el-capitan.git
    cat "$REMOTE_REFS"
else
    exec "$REAL_GIT" "$@"
fi
STUB
cat > "$scratch/bin/gh" <<'STUB'
#!/bin/sh
set -eu
test "$1" = api && test "$2" = repos/vsinghania/el-capitan/actions/runs/456
cat "$RUN_RESPONSE"
STUB
chmod +x "$scratch/bin/git" "$scratch/bin/gh"

expect_failure() {
    if "$@" >/dev/null 2>&1; then
        printf 'Unexpected success from %s\n' "$1" >&2
        exit 1
    fi
}

printf '%s\trefs/tags/v%s\n' "$GITHUB_SHA" "$RELEASE_VERSION" > "$REMOTE_REFS"
engine_only=$(cat "$REMOTE_REFS")
printf '%s\trefs/tags/sdk/go/v%s\n%s\trefs/tags/sdk/go/v%s^{}\n' \
    1111111111111111111111111111111111111111 "$RELEASE_VERSION" "$GITHUB_SHA" "$RELEASE_VERSION" >> "$REMOTE_REFS"
"$root/scripts/check-release-tags.sh" "$RELEASE_VERSION" "$GITHUB_SHA"
"$root/scripts/check-release-ref.sh" "$RELEASE_VERSION" prepare
"$root/scripts/check-release-ref.sh" "$RELEASE_VERSION" publish
GITHUB_REPOSITORY=vsinghania/workflow-engine expect_failure "$root/scripts/check-release-ref.sh" "$RELEASE_VERSION" publish
RELEASE_REPOSITORY_VISIBILITY=private expect_failure "$root/scripts/check-release-ref.sh" "$RELEASE_VERSION" prepare
GITHUB_REF=refs/heads/unreviewed expect_failure "$root/scripts/check-release-ref.sh" "$RELEASE_VERSION" publish
GITHUB_REF_PROTECTED=false expect_failure "$root/scripts/check-release-ref.sh" "$RELEASE_VERSION" publish
GITHUB_SHA=3333333333333333333333333333333333333333 expect_failure "$root/scripts/check-release-ref.sh" "$RELEASE_VERSION" prepare
GITHUB_REPOSITORY=vsinghania/workflow-engine RELEASE_REPOSITORY_VISIBILITY=private \
    "$root/scripts/check-release-ref.sh" "$RELEASE_VERSION" rehearse
printf '%s\n' "$engine_only" > "$REMOTE_REFS"
expect_failure "$root/scripts/check-release-tags.sh" "$RELEASE_VERSION" "$GITHUB_SHA"
printf '%s\trefs/tags/worker-sdk/go/v%s\n' "$GITHUB_SHA" "$RELEASE_VERSION" >> "$REMOTE_REFS"
expect_failure "$root/scripts/check-release-tags.sh" "$RELEASE_VERSION" "$GITHUB_SHA"
printf '%s\n' "$engine_only" > "$REMOTE_REFS"
printf '%s\trefs/tags/sdk/go/v%s\n' 2222222222222222222222222222222222222222 "$RELEASE_VERSION" >> "$REMOTE_REFS"
expect_failure "$root/scripts/check-release-tags.sh" "$RELEASE_VERSION" "$GITHUB_SHA"

printf 'reviewed content\n' > "$scratch/candidate/image.tar"
"$root/scripts/release-candidate.sh" seal "$scratch/candidate"
export REVIEWED_SHA256
REVIEWED_SHA256=$(sha256sum "$scratch/candidate/REVIEW-SHA256SUMS" | cut -d ' ' -f 1)
"$root/scripts/release-candidate.sh" verify "$scratch/candidate"
REVIEWED_SHA256=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa \
    expect_failure "$root/scripts/release-candidate.sh" verify "$scratch/candidate"
printf 'additional input\n' > "$scratch/candidate/extra-file"
expect_failure "$root/scripts/release-candidate.sh" verify "$scratch/candidate"
rm "$scratch/candidate/extra-file"
printf 'changed input\n' > "$scratch/candidate/image.tar"
expect_failure "$root/scripts/release-candidate.sh" verify "$scratch/candidate"
RELEASE_MODE=rehearse "$root/scripts/release-candidate.sh" seal "$scratch/candidate"
REVIEWED_SHA256=$(sha256sum "$scratch/candidate/REVIEW-SHA256SUMS" | cut -d ' ' -f 1)
expect_failure "$root/scripts/release-candidate.sh" verify "$scratch/candidate"

jq -n --arg sha "$GITHUB_SHA" '{
    path: ".github/workflows/release-containers.yml",
    event: "workflow_dispatch",
    head_branch: "main",
    head_repository: {full_name: "vsinghania/el-capitan"},
    head_sha: $sha,
    conclusion: "success"
}' > "$RUN_RESPONSE"
"$root/scripts/release-candidate.sh" check-run release-containers.yml
expect_failure "$root/scripts/release-candidate.sh" check-run release-npm.yml
jq '.event = "pull_request"' "$RUN_RESPONSE" > "$scratch/pull-request"
mv "$scratch/pull-request" "$RUN_RESPONSE"
expect_failure "$root/scripts/release-candidate.sh" check-run release-containers.yml
