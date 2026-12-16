#!/usr/bin/env bash
set -euo pipefail

candidate_checksums() {
    test -z "$(find . ! -type d ! -type f -print -quit)" || return 1
    find . -type f ! -path './REVIEW-SHA256SUMS' -print0 |
        LC_ALL=C sort -z |
        xargs -0 sha256sum
}

validate_review_inputs() {
    printf '%s\n' "${REVIEWED_RUN_ID:?Supply the reviewed preparation run ID}" | grep -Eq '^[1-9][0-9]*$'
    printf '%s\n' "${REVIEWED_SHA256:?Supply the reviewed checksum-list digest}" | grep -Eq '^[a-f0-9]{64}$'
}

case "$1" in
    seal)
        cd "$2"
        jq -n --arg version "$RELEASE_VERSION" --arg mode "$RELEASE_MODE" --arg commit "$GITHUB_SHA" \
            --arg run "$GITHUB_RUN_ID" '{version: $version, mode: $mode, commit: $commit, run: $run}' > candidate.json
        candidate_checksums > REVIEW-SHA256SUMS
        digest=$(sha256sum REVIEW-SHA256SUMS | cut -d ' ' -f 1)
        printf 'Review checksum list SHA-256: `%s`\n' "$digest" >> "$GITHUB_STEP_SUMMARY"
        ;;
    check-run)
        validate_review_inputs
        test "$GITHUB_REPOSITORY" = vsinghania/workflow-engine
        gh api "repos/$GITHUB_REPOSITORY/actions/runs/$REVIEWED_RUN_ID" |
            jq -e --arg path ".github/workflows/$2" --arg repo "$GITHUB_REPOSITORY" --arg commit "$GITHUB_SHA" '
                .path == $path and .event == "workflow_dispatch" and .head_branch == "main"
                and .head_repository.full_name == $repo and .head_sha == $commit and .conclusion == "success"
            ' >/dev/null
        ;;
    verify)
        validate_review_inputs
        cd "$2"
        printf '%s  REVIEW-SHA256SUMS\n' "$REVIEWED_SHA256" | sha256sum -c -
        actual=$(candidate_checksums)
        printf '%s\n' "$actual" | cmp -s - REVIEW-SHA256SUMS
        jq -e --arg version "$RELEASE_VERSION" --arg commit "$GITHUB_SHA" --arg run "$REVIEWED_RUN_ID" \
            '.version == $version and .commit == $commit and .run == $run and .mode == "prepare"' \
            candidate.json >/dev/null
        ;;
    *) exit 2 ;;
esac
