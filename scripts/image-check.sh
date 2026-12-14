#!/usr/bin/env bash
# Usage: image-check.sh <image> <ref>
# Checks, by running it, what the README says <ref> promises of <image>.
set -euo pipefail

image=${1:?usage: image-check.sh <image> <ref>}
ref=${2:?usage: image-check.sh <image> <ref>}

failed=0
# probe runs a shell snippet in the image as its own user; the sidecar and the
# workers set an entrypoint, so it is replaced.
probe() {
  docker run --rm --entrypoint sh "$ref" -c "$1" >/dev/null 2>&1
}
expect() {
  local what=$1 script=$2
  if probe "$script"; then
    echo "ok   $image: $what"
  else
    echo "FAIL $image: $what" >&2
    failed=1
  fi
}

has_worker() { expect '/bin/worker exists' 'test -x /bin/worker'; }

# A git binary on PATH or in git's exec path, which ships git-http-backend.
no_git='! command -v git && ! command -v git-http-backend && ! ls /usr/libexec/git-core/git /usr/libexec/git-core/git-http-backend'

case $image in
  worker-agents-sandboxes | worker-agents-infra)
    has_worker
    ;;
  worker-agents-sidecar)
    has_worker
    expect '/bin/execd exists' 'test -x /bin/execd'
    expect 'has no git or git-http-backend' "$no_git"
    ;;
  sandbox-base)
    expect 'runs as sandbox (uid 1000)' '[ "$(id -un):$(id -u)" = sandbox:1000 ]'
    expect 'has sh and bash' 'command -v sh && command -v bash'
    expect 'has the GNU tools' 'grep --version | grep -q GNU && sed --version | grep -q GNU && find --version | grep -q GNU && awk --version | grep -q GNU && ls --version | grep -q GNU'
    expect 'has perl, python3, curl, jq and make' 'perl -v && python3 --version && curl --version && jq --version && make --version'
    expect 'has tar, gzip and unzip' 'tar --version && gzip --version && unzip -v'
    expect 'has neither git nor gh' "$no_git && ! command -v gh"
    ;;
  *)
    echo "unknown image: $image" >&2
    exit 2
    ;;
esac

exit "$failed"
