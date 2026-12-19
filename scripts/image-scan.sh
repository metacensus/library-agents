#!/usr/bin/env bash
# Scans each platform of each <ref> with Trivy and exits 3 on a HIGH or CRITICAL
# finding with a fix, printing those findings as a Markdown table, to $FINDINGS
# as well when set.
set -euo pipefail

[ $# -gt 0 ] || { echo 'usage: image-scan.sh <ref>...' >&2; exit 2; }
findings=${FINDINGS:-/dev/null}

# Version and checksum match metacensus/skills' image-scan.yml, at the SHA
# .github/workflows/image-scan.yml calls; bump them together.
version=0.76.2
sha256=bc0fc726e017b8927a62b2d3531d7a84ee01769daf5c99ed866dced54089fdbf

dir=$(mktemp -d)
archive="trivy_${version}_Linux-64bit.tar.gz"
curl -fsSL -o "$dir/$archive" "https://github.com/aquasecurity/trivy/releases/download/v$version/$archive"
echo "$sha256  $dir/$archive" | sha256sum --check
tar -xzf "$dir/$archive" -C "$dir" trivy
for ref; do
  platforms=$("$(dirname "$0")/image-platforms.sh" "$ref")
  while read -r platform target; do
    echo "Scanning $ref for $platform"
    "$dir/trivy" image --pkg-types os,library --severity HIGH,CRITICAL --ignore-unfixed --format json --output "$dir/scan.json" "$target" </dev/null
    jq --arg p "$platform" '[.Results[]?.Vulnerabilities[]? | .Platform = $p]' "$dir/scan.json" >>"$dir/found.json"
  done <<<"$platforms"
done
table=$(jq -rs 'add | sort_by(.Platform, .PkgName, .VulnerabilityID) | select(length > 0)
  | "| Advisory | Severity | Package | Platform | Installed | Fixed |", "|---|---|---|---|---|---|",
    (.[] | "| \(.VulnerabilityID) | \(.Severity) | \(.PkgName) | \(.Platform) | \(.InstalledVersion) | \(.FixedVersion) |")' "$dir/found.json")
: >"$findings"
if [ -z "$table" ]; then
  echo "$* has no HIGH or CRITICAL finding with a fix"
  exit 0
fi
echo "$table" | tee "$findings"
exit 3
