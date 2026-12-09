#!/bin/sh
set -eu
cd "$(dirname "$0")"
stamp=$(mktemp -d)
project="qd376-$(basename "$stamp" | tr '[:upper:].' '[:lower:]-')"
compose() { docker compose --project-name "$project" "$@"; }
cleanup() {
    rc=$?
    trap - EXIT
    compose down --remove-orphans || rc=1
    containers=$(docker ps -aq --filter "label=com.docker.compose.project=$project") || rc=1
    networks=$(docker network ls -q --filter "label=com.docker.compose.project=$project") || rc=1
    rmdir "$stamp" || rc=1
    if [ -n "$containers$networks" ]; then rc=1; fi
    printf 'project=%s containers=%s networks=%s cleanup_exit=%s\n' "$project" "${containers:-0}" "${networks:-0}" "$rc"
    exit "$rc"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
docker image inspect --format '{{.Id}} {{.Os}}/{{.Architecture}}' "${DISPATCH_IMAGE:-solo-lite-verifier:20261126-v3}"
compose up -d broker old new
rc=0
compose run --rm --no-deps -T client || rc=$?
printf 'demo_exit=%s\n' "$rc"
exit "$rc"
