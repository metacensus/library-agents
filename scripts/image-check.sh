#!/usr/bin/env bash
# Checks <ref> against what the README's "What an image promises" says of <image>.
set -euo pipefail

image=${1:?usage: image-check.sh <image> <ref>}
ref=${2:?usage: image-check.sh <image> <ref>}

# Each promise is its name, then an sh script that exits 0 while it holds.
promises=()
expect() {
  promises+=("$1" "$2")
}

# git-http-backend lives in git's exec path, off PATH. Each one found is printed.
no_git='found=$(command -v git; command -v git-http-backend; ls /usr/libexec/git-core/git /usr/libexec/git-core/git-http-backend 2>/dev/null); [ -z "$found" ] || { echo "$found" >&2; exit 1; }'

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
    expect 'has neither git nor gh' "$no_git; ! command -v gh >&2"
    ;;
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
for ((i = 0; i < ${#promises[@]}; i += 2)); do
  what=${promises[i]}
  # The sidecar and the workers set an entrypoint, so --entrypoint sh replaces it.
  if err=$(docker run --rm --entrypoint sh "$ref" -c "${promises[i + 1]}" 2>&1 >/dev/null); then
    echo "ok   $image: $what"
  else
    echo "FAIL $image: $what" >&2
    [ -z "$err" ] || sed 's/^/     /' <<<"$err" >&2
    failed=1
  fi
done

exit "$failed"
