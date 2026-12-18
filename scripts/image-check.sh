#!/usr/bin/env bash
# Checks <ref> against what the README's "What an image promises" says of <image>.
set -euo pipefail

image=${1:?usage: image-check.sh <image> <ref>}
ref=${2:?usage: image-check.sh <image> <ref>}

case $image in
  worker-agents-sandboxes | worker-agents-infra | worker-agents-sidecar | sandbox-base) ;;
  *)
    echo "unknown image: $image" >&2
    exit 2
    ;;
esac

# A ref that cannot be fetched is not a failed promise.
if ! docker image inspect "$ref" >/dev/null 2>&1 && ! docker pull -q "$ref" >/dev/null; then
  echo "could not fetch $ref" >&2
  exit 2
fi
if ! docker run --rm --entrypoint sh "$ref" -c true >/dev/null; then
  echo "could not run $ref" >&2
  exit 2
fi

failed=0
# The sidecar and the workers set an entrypoint, so --entrypoint sh replaces it.
# Arguments after the script are docker run's.
expect() {
  local what=$1 script=$2 err
  shift 2
  if err=$(docker run --rm "$@" --entrypoint sh "$ref" -c "$script" 2>&1 >/dev/null); then
    echo "ok   $image: $what"
  else
    echo "FAIL $image: $what" >&2
    [ -z "$err" ] || sed 's/^/     /' <<<"$err" >&2
    failed=1
  fi
}

# git-http-backend lives in git's exec path, off PATH.
no_git='! command -v git && ! command -v git-http-backend && ! test -e /usr/libexec/git-core/git && ! test -e /usr/libexec/git-core/git-http-backend'

case $image in
  worker-agents-sandboxes | worker-agents-infra)
    expect '/bin/worker exists' 'test -x /bin/worker'
    ;;
  worker-agents-sidecar)
    expect '/bin/worker exists' 'test -x /bin/worker'
    expect '/bin/execd exists' 'test -x /bin/execd'
    expect 'has no git or git-http-backend' "$no_git"
    ;;
  sandbox-base)
    expect 'has sh and bash' 'test -x /bin/sh && command -v bash'
    expect 'has the GNU tools' 'for t in grep sed find awk ls; do "$t" --version | grep -q GNU || { echo "$t is not GNU" >&2; exit 1; }; done'
    expect 'has perl, python3, curl, jq and make' 'perl -v && python3 --version && curl --version && jq --version && make --version'
    expect 'has tar, gzip and unzip' 'tar --version && gzip --version && unzip -v'
    expect 'has neither git nor gh' "$no_git && ! command -v gh"
    expect 'runs as 1000:1000 on a read-only root, writing only HOME (/home/sandbox), /tmp and /workspace' \
      'test "$(id -u):$(id -g)" = 1000:1000 && test "$HOME" = /home/sandbox && touch "$HOME/probe" /tmp/probe /workspace/probe && grep -Eq "^[^ ]+ / [^ ]+ ro[, ]" /proc/self/mounts' \
      --read-only --tmpfs /home/sandbox:mode=1777 --tmpfs /tmp --tmpfs /workspace
    ;;
esac

exit "$failed"
