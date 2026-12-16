#!/usr/bin/env bash
# Scans <ref> with Trivy and exits 3 on a HIGH or CRITICAL finding with a fix,
# printing those findings as a Markdown table, to <findings> as well when given.
set -euo pipefail

ref=${1:?usage: image-scan.sh <ref> [<findings>]}
findings=${2:-/dev/null}

# Version and checksum match metacensus/skills' image-scan.yml, at the SHA
# .github/workflows/image-scan.yml calls; bump them together.
version=0.76.2
sha256=bc0fc726e017b8927a62b2d3531d7a84ee01769daf5c99ed866dced54089fdbf

dir=$(mktemp -d)
archive="trivy_${version}_Linux-64bit.tar.gz"
curl -fsSL -o "$dir/$archive" "https://github.com/aquasecurity/trivy/releases/download/v$version/$archive"
echo "$sha256  $dir/$archive" | sha256sum --check
tar -xzf "$dir/$archive" -C "$dir" trivy
"$dir/trivy" image --pkg-types os,library --severity HIGH,CRITICAL --ignore-unfixed --format json --output "$dir/scan.json" "$ref"
table=$(jq -r '[.Results[]?.Vulnerabilities[]?] | sort_by(.PkgName, .VulnerabilityID) | select(length > 0)
  | "| Advisory | Severity | Package | Installed | Fixed |", "|---|---|---|---|---|",
    (.[] | "| \(.VulnerabilityID) | \(.Severity) | \(.PkgName) | \(.InstalledVersion) | \(.FixedVersion) |")' "$dir/scan.json")
: >"$findings"
if [ -z "$table" ]; then
  echo "$ref has no HIGH or CRITICAL finding with a fix"
  exit 0
fi
echo "$table" | tee "$findings"
exit 3
