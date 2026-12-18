#!/usr/bin/env bash
# Prints BaseImage, the image the built-in sandbox types pull, from types.go
# at <git-ref>, or in the working tree.
# image-scan.yml reads old releases, which name it sandboxImage.
set -euo pipefail

file=lib/sandbox/v1/types.go
if [ $# -gt 0 ]; then
  src=$(git show "$1:$file")
else
  src=$(cat "$file")
fi
ref=$(sed -nE 's/^[[:space:]]*(BaseImage|sandboxImage) *= *"([^"]*)"/\2/p' <<<"$src")
[ "${ref%:*}" = docker.io/metacensus/sandbox-base ] || { echo "BaseImage is '$ref'" >&2; exit 1; }
echo "$ref"
