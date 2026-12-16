#!/bin/sh
set -eu

version=${1:?Expected a release version without the v prefix}
publish=${2:-false}

printf '%s\n' "$version" | grep -Eq '^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$'
git check-ref-format "refs/tags/v$version"
git check-ref-format "refs/tags/worker-sdk/go/v$version"
grep -Fqx "## [$version]" CHANGELOG.md
test "$(node -p 'require("./worker-sdk/typescript/package.json").version')" = "$version"
test "$(node -p 'require("./worker-sdk/typescript/package-lock.json").packages[""].version')" = "$version"
case "$publish" in
    false) ;;
    true)
        test "${GITHUB_REPOSITORY:-}" = vsinghania/workflow-engine
        test "${GITHUB_REF:-}" = refs/heads/main
        test "${RELEASE_REPOSITORY_VISIBILITY:-}" = public
        revision=$(git rev-parse HEAD)
        test "$revision" = "${GITHUB_SHA:?}"
        test "$revision" = "$(git rev-parse "refs/tags/v$version^{commit}")"
        test "$revision" = "$(git rev-parse "refs/tags/worker-sdk/go/v$version^{commit}")"
        ;;
    *) exit 2 ;;
esac
