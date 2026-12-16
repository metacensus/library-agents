#!/usr/bin/env bash
# Scans <ref> with Trivy, on Linux x64, and exits 3 on a HIGH or CRITICAL finding with a fix.
set -euo pipefail

ref=${1:?usage: image-scan.sh <ref>}

# Version and checksum match metacensus/skills' image-scan.yml, at the SHA
# .github/workflows/image-scan.yml calls; bump them together.
version=0.76.2
sha256=bc0fc726e017b8927a62b2d3531d7a84ee01769daf5c99ed866dced54089fdbf

dir=$(mktemp -d)
archive="trivy_${version}_Linux-64bit.tar.gz"
curl -fsSL -o "$dir/$archive" "https://github.com/aquasecurity/trivy/releases/download/v$version/$archive"
echo "$sha256  $dir/$archive" | sha256sum --check
tar -xzf "$dir/$archive" -C "$dir" trivy
"$dir/trivy" image --pkg-types os,library --severity HIGH,CRITICAL --ignore-unfixed --exit-code 3 "$ref"
