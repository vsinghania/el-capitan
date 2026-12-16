#!/bin/sh
set -eu

version=${1:?Expected a release version without the v prefix}
mode=${2:-rehearse}

printf '%s\n' "$version" | grep -Eq '^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$'
git check-ref-format "refs/tags/v$version"
git check-ref-format "refs/tags/sdk/go/v$version"
grep -Fqx "## [$version]" CHANGELOG.md
test "$(node -p 'require("./sdk/typescript/package.json").version')" = "$version"
test "$(node -p 'require("./sdk/typescript/package-lock.json").packages[""].version')" = "$version"
case "$mode" in
    rehearse) ;;
    prepare|publish)
        test "${GITHUB_REPOSITORY:-}" = vsinghania/el-capitan
        test "${GITHUB_REF:-}" = refs/heads/main
        test "${GITHUB_REF_PROTECTED:-}" = true
        test "${RELEASE_REPOSITORY_VISIBILITY:-}" = public
        revision=$(git rev-parse HEAD)
        test "$revision" = "${GITHUB_SHA:?}"
        scripts/check-release-tags.sh "$version" "$revision"
        ;;
    *) exit 2 ;;
esac
