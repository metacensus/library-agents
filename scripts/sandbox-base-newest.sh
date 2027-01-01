#!/usr/bin/env bash
# Prints the newest sandbox-base tag of <release>: its newest daily rebuild,
# <release>-<YYYYMMDD>, else the release's own tag. A rebuild supersedes the
# tag it rebuilt, so this is the image a consumer of <release> pulls.
set -euo pipefail

release=${1:?usage: sandbox-base-newest.sh <release>}
url="https://hub.docker.com/v2/namespaces/metacensus/repositories/sandbox-base/tags?name=$release-&page_size=100&ordering=last_updated"

curl -fsS --retry 3 --retry-all-errors "$url" | jq -r --arg r "$release" \
  '[.results[].name | select(startswith($r + "-") and (ltrimstr($r + "-") | test("^[0-9]{8}$")))] | max // $r'
