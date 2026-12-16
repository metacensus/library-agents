#!/usr/bin/env bash
# Prints sandboxImage, the image the built-in sandbox types pull, from types.go
# at <git-ref>, or in the working tree.
set -euo pipefail

file=lib/sandbox/v1/types.go
if [ $# -gt 0 ]; then
  src=$(git show "$1:$file")
else
  src=$(cat "$file")
fi
ref=$(sed -n 's/^[[:space:]]*sandboxImage *= *"\([^"]*\)"/\1/p' <<<"$src")
[ "${ref%:*}" = docker.io/metacensus/sandbox-base ] || { echo "sandboxImage is '$ref'" >&2; exit 1; }
echo "$ref"
