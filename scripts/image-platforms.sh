#!/usr/bin/env bash
# Prints "<os>/<arch> <ref>" for each platform <ref> holds: itself when the
# daemon has it, else each platform of its registry index, by digest.
set -euo pipefail

ref=${1:?usage: image-platforms.sh <ref>}

if docker image inspect "$ref" >/dev/null 2>&1; then
  docker image inspect --format "{{.Os}}/{{.Architecture}} $ref" "$ref"
  exit
fi
repo=${ref%@*}
[[ ${repo##*/} == *:* ]] && repo=${repo%:*}
# Attestation manifests carry the platform unknown/unknown.
docker buildx imagetools inspect --format '{{json .Manifest}}' "$ref" \
  | jq -er --arg repo "$repo" '[.manifests[]? | select(.platform.os != "unknown")] | select(length > 0)[]
      | "\(.platform.os)/\(.platform.architecture) \($repo)@\(.digest)"'
