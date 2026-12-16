#!/bin/sh
set -eu

if [ "$#" -lt 1 ] || [ "$#" -gt 2 ] || [ -z "$1" ] || [ -e "$1" ]; then
    printf '%s\n' 'Usage: scripts/collect-go-licenses.sh NEW_OUTPUT_DIRECTORY [engine]' >&2
    exit 2
fi
case "${2:-all}" in all|engine) ;; *) exit 2 ;; esac

mkdir -p "$1"
output=$(cd "$1" && pwd)
cd "$(dirname "$0")/.."
export GOWORK=off CGO_ENABLED=0

collect_modules() (
    destination=$1
    shift
    modules=$(go list -mod=readonly -deps -f '{{with .Module}}{{if not .Main}}{{.Path}}{{"\t"}}{{.Version}}{{"\t"}}{{.Dir}}{{end}}{{end}}' "$@")
    mkdir -p "$destination"
    printf '%s\n' "$modules" | sort -u | sed '/^$/d' > "$destination/modules.tsv"
    while IFS="$(printf '\t')" read -r module version source; do
        target="$destination/$module@$version"
        mkdir -p "$target"
        found_license=false
        for file in "$source"/LICENSE* "$source"/License* "$source"/LICENCE* "$source"/COPYING* "$source"/NOTICE* \
            "$source"/COPYRIGHT* "$source"/PATENTS* "$source"/AUTHORS*; do
            if [ -f "$file" ]; then
                cp "$file" "$target/"
                case "${file##*/}" in
                    LICENSE*|License*|LICENCE*|COPYING*) found_license=true ;;
                esac
            fi
        done
        if [ "$found_license" = false ]; then
            printf 'Review license for %s@%s\n' "$module" "$version" >&2
            exit 1
        fi
    done < "$destination/modules.tsv"
    cut -f 1,2 "$destination/modules.tsv" > "$destination/modules"
    rm "$destination/modules.tsv"
)

cp LICENSE "$output/LICENSE"
mkdir "$output/go"
go_root=$(go env GOROOT)
cp "$go_root/LICENSE" "$go_root/PATENTS" "$output/go/"
if [ -d "$go_root/src/vendor" ]; then
    (
        cd "$go_root/src"
        find vendor -type f \( -name 'LICENSE*' -o -name 'NOTICE*' -o -name 'PATENTS*' \) | while IFS= read -r file; do
            mkdir -p "$output/go/$(dirname "$file")"
            cp "$file" "$output/go/$file"
        done
    )
fi
collect_modules "$output/engine" ./cmd/workflow-engine
if [ "${2:-all}" = all ]; then
    (
        cd worker-sdk/go
        collect_modules "$output/go-sdk" . ./stdlib
    )
fi
