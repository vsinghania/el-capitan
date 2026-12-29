#!/bin/sh
set -eu

# Deletes this Compose project's containers, network and volumes after the user
# confirms it in a terminal. The dark-platform network and other projects stay.
cd "$(dirname "$0")/.."

if [ ! -t 0 ]; then
    printf '%s\n' 'make reset deletes data and needs a terminal to confirm it. Nothing was deleted.' >&2
    exit 1
fi

project=$(docker compose config --no-interpolate | sed -n 's/^name: //p')
if [ -z "$project" ]; then
    printf '%s\n' 'Could not determine the Compose project. Nothing was deleted.' >&2
    exit 1
fi

printf 'This permanently deletes the containers and volumes of the Compose project %s:\n' "$project"
docker volume ls --filter "label=com.docker.compose.project=$project" --format '  {{.Name}}'
printf 'Type the project name to continue: '
answer=
read -r answer || true
if [ "$answer" != "$project" ]; then
    printf '%s\n' 'Cancelled. Nothing was deleted.' >&2
    exit 1
fi
docker compose down --volumes --remove-orphans
