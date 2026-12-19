#!/usr/bin/env bash
# Prints the newest tag release.yml publishes, prereleases included, then the
# newest release without a prerelease suffix when that is older.
set -euo pipefail

tags=$(git -c versionsort.suffix=- tag --list 'v*' --sort=-v:refname | grep -E '^v[0-9]+\.[0-9]+\.[0-9]+(-.+)?$')
newest=$(sed -n 1p <<<"$tags")
stable=$(grep -E '^v[0-9]+\.[0-9]+\.[0-9]+$' <<<"$tags" | sed -n 1p || true)
echo "$newest"
[ -z "$stable" ] || [ "$stable" = "$newest" ] || echo "$stable"
