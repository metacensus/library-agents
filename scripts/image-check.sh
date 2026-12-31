#!/usr/bin/env bash
# Checks <ref> against what the README's "What an image promises" says of <image>.
set -euo pipefail

image=${1:?usage: image-check.sh <image> <ref>}
ref=${2:?usage: image-check.sh <image> <ref>}

# Each promise is its name, an sh script that exits 0 while it holds, and the
# docker run arguments it needs, space-separated.
promises=()
expect() {
  promises+=("$1" "$2" "${*:3}")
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
  service-agents-codec)
    expect '/bin/codec exists' 'test -x /bin/codec'
    expect 'refuses to start with no allowed origins' 'out=$(/bin/codec 2>&1) && exit 1; echo "$out" | grep -q CODEC_ALLOWED_ORIGINS'
    # The body cap is read from the environment: 15 bytes pass a cap of 20, and 23 bytes of valid JSON, which pass without it, do not.
    expect 'reads its body cap from CODEC_MAX_BODY' \
      '/bin/codec & pid=$!; for i in 1 2 3 4 5 6 7 8 9 10; do wget -q -O /dev/null http://127.0.0.1:8081/healthz && break; sleep 0.5; done; wget -q -O /dev/null --post-data="{\"payloads\":[]}" http://127.0.0.1:8081/decode && ! wget -q -O /dev/null --post-data="{\"payloads\":[{},{},{}]}" http://127.0.0.1:8081/decode; status=$?; kill $pid; exit $status' \
      -e CODEC_ALLOWED_ORIGINS=http://ui -e CODEC_MAX_BODY=20 -e CODEC_ADDR=127.0.0.1:8081
    ;;
  sandbox-base)
    expect 'has sh and bash' 'test -x /bin/sh && command -v bash'
    expect 'has the GNU tools' 'for t in grep sed find awk ls; do "$t" --version | grep -q GNU || { echo "$t is not GNU" >&2; exit 1; }; done'
    expect 'has perl, python3, curl, jq and make' 'perl -v && python3 --version && curl --version && jq --version && make --version'
    expect 'has tar, gzip and unzip' 'tar --version && gzip --version && unzip -v'
    expect 'has Poppler, which renders a PDF page' 'pdfinfo -v && pdftoppm -v'
    expect 'has neither git nor gh' "$no_git; ! command -v gh >&2"
    expect 'runs as 1000:1000 on a read-only root, writing only HOME (/home/sandbox), /tmp and /workspace' \
      'test "$(id -u):$(id -g)" = 1000:1000 && test "$HOME" = /home/sandbox && touch "$HOME/probe" /tmp/probe /workspace/probe && grep -Eq "^[^ ]+ / [^ ]+ ro[, ]" /proc/self/mounts' \
      --read-only --tmpfs /home/sandbox:mode=1777 --tmpfs /tmp --tmpfs /workspace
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
# Every image runs as a user other than root, by name or number.
user=$(docker image inspect --format '{{.Config.User}}' "$ref")
case $user in
  '' | root | 0 | 0:* | root:*)
    echo "FAIL $image: runs as a user other than root (Config.User is '$user')" >&2
    failed=1
    ;;
  *) echo "ok   $image: runs as a user other than root ($user)" ;;
esac
for ((i = 0; i < ${#promises[@]}; i += 3)); do
  what=${promises[i]}
  read -ra args <<<"${promises[i + 2]}"
  # The sidecar and the workers set an entrypoint, so --entrypoint sh replaces it.
  if err=$(docker run --rm ${args[@]+"${args[@]}"} --entrypoint sh "$ref" -c "${promises[i + 1]}" 2>&1 >/dev/null); then
    echo "ok   $image: $what"
  else
    echo "FAIL $image: $what" >&2
    [ -z "$err" ] || sed 's/^/     /' <<<"$err" >&2
    failed=1
  fi
done

exit "$failed"
