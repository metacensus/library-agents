#!/usr/bin/env bash
# Reads each docker.io/metacensus/<image>:<tag> back anonymously, as a consumer
# would, and checks it is <digest> for both platforms and keeps what <image> promises
# by $IMAGE_CHECK, this directory's image-check.sh when unset.
set -euo pipefail

usage='usage: image-readback.sh <image> <digest> <tag>...'
image=${1:?$usage}
digest=${2:?$usage}
shift 2
[ $# -gt 0 ] || { echo "$usage" >&2; exit 2; }

# buildx may be a plugin under the old config, so the new one keeps it.
plugins=${DOCKER_CONFIG:-$HOME/.docker}/cli-plugins
DOCKER_CONFIG=$(mktemp -d)
export DOCKER_CONFIG
[ ! -d "$plugins" ] || ln -s "$plugins" "$DOCKER_CONFIG/cli-plugins"

for tag in "$@"; do
  manifest=$(docker buildx imagetools inspect "docker.io/metacensus/$image:$tag" --format '{{json .Manifest}}')
  [ "$(jq -r .digest <<<"$manifest")" = "$digest" ] || { echo "$image:$tag is not $digest" >&2; exit 1; }
  for platform in linux/amd64 linux/arm64; do
    jq -e --arg p "$platform" '.manifests[] | select("\(.platform.os)/\(.platform.architecture)" == $p)' <<<"$manifest" >/dev/null \
      || { echo "$image:$tag lacks $platform" >&2; exit 1; }
  done
done
"${IMAGE_CHECK:-$(dirname "$0")/image-check.sh}" "$image" "docker.io/metacensus/$image@$digest"
