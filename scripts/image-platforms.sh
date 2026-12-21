#!/usr/bin/env bash
# Prints "<os>/<arch> <ref>" for each platform <ref> holds: from the daemon when
# it names no registry host, else from the registry, each platform of an index
# by digest.
set -euo pipefail

ref=${1:?usage: image-platforms.sh <ref>}

# A registry host is a first path segment with a . or :
if [[ $ref != */* || ${ref%%/*} != *[.:]* ]]; then
  docker image inspect --format "{{.Os}}/{{.Architecture}} $ref" "$ref"
  exit
fi
repo=${ref%@*}
[[ ${repo##*/} == *:* ]] && repo=${repo%:*}
# Attestation manifests carry the platform unknown/unknown.
docker buildx imagetools inspect --format '{{json .}}' "$ref" \
  | jq -er --arg ref "$ref" --arg repo "$repo" 'if .manifest.manifests then
      .manifest.manifests[] | select(.platform.os != "unknown") | "\(.platform.os)/\(.platform.architecture) \($repo)@\(.digest)"
    else "\(.image.os)/\(.image.architecture) \($ref)" end'
