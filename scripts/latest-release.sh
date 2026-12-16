#!/usr/bin/env bash
# Prints the newest tag release.yml publishes, prereleases included.
set -euo pipefail

# versionsort.suffix sorts v1.0.0-rc.1 before v1.0.0.
git -c versionsort.suffix=- tag --list 'v*' --sort=-v:refname \
  | grep -E '^v[0-9]+\.[0-9]+\.[0-9]+(-.+)?$' | sed -n 1p
