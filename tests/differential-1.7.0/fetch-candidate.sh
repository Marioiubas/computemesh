#!/bin/bash
# Download the published ComputeMesh v1.7.0 release and check it against the digest pinned here.
#
# Usage: tests/differential-1.7.0/fetch-candidate.sh DIR     (needs `gh` with read access)
#
# SHA256SUMS must have the digest below, every archive must match SHA256SUMS, and every .buildinfo must name the pinned
# commit. `evidence/release-candidates` holds nothing for 1.7.0 (looked up 2027-01-01), so the digest was taken from the
# release itself. These are research pins of this harness only.
set -euo pipefail
tag=v1.7.0
commit=88b176efd77a075d137f4952217bd346a0bf7f95
sums_sha256=0c57713807d2e0bfd4460117093c1378417fbc2325d85c381c9c5c9a1f11dba7
repo=${GITHUB_REPOSITORY:-Marioiubas/computemesh}
mkdir -p "$1"; dir=$(cd "$1" && pwd)
[ -z "$(ls -A "$dir")" ] || { echo "$dir is not empty" >&2; exit 1; }
sums() { if command -v sha256sum >/dev/null; then sha256sum -c "$1"; else shasum -a 256 -c "$1"; fi; }
gh api "repos/$repo/releases/tags/$tag" --jq '.assets[] | [.id, .name] | @tsv' | while read -r id name; do
  case "$name" in */*|.*) echo "unexpected asset name $name" >&2; exit 1 ;; esac
  gh api -H "Accept: application/octet-stream" "repos/$repo/releases/assets/$id" > "$dir/$name" < /dev/null
done
cd "$dir"
echo "$sums_sha256  SHA256SUMS" > pinned.txt
sums pinned.txt
rm pinned.txt
sums SHA256SUMS
for f in cmesh-*.buildinfo; do
  grep -qx "commit: *$commit" "$f" || { echo "$f does not name $commit" >&2; exit 1; }
done
