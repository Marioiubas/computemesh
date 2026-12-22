#!/bin/bash
# Download the published ComputeMesh v1.3.0 release and check it against the committed evidence.
#
# Usage: tests/differential-1.3.0/fetch-candidate.sh DIR     (needs `gh` with read access, and the evidence commit)
#
# SHA256SUMS and every .buildinfo must be byte-identical to the copies on `evidence/release-candidates` at the commit
# pinned here, and every archive must match SHA256SUMS. These are research pins of this harness only.
set -euo pipefail
tag=v1.3.0
evidence=aec53a569bdf2119614e52d05451293ac5f53ed3
repo=${GITHUB_REPOSITORY:-Marioiubas/computemesh}
root=$(cd "$(dirname "$0")/../.." && pwd)
mkdir -p "$1"; dir=$(cd "$1" && pwd)
[ -z "$(ls -A "$dir")" ] || { echo "$dir is not empty" >&2; exit 1; }
sums() { if command -v sha256sum >/dev/null; then sha256sum -c "$1"; else shasum -a 256 -c "$1"; fi; }
gh api "repos/$repo/releases/tags/$tag" --jq '.assets[] | [.id, .name] | @tsv' | while read -r id name; do
  case "$name" in */*|.*) echo "unexpected asset name $name" >&2; exit 1 ;; esac
  gh api -H "Accept: application/octet-stream" "repos/$repo/releases/assets/$id" > "$dir/$name" < /dev/null
done
for f in $(git -C "$root" ls-tree --name-only "$evidence:1.3.0" | grep -E '^(SHA256SUMS|cmesh-.*\.buildinfo)$'); do
  git -C "$root" show "$evidence:1.3.0/$f" | cmp - "$dir/$f"
done
(cd "$dir" && sums SHA256SUMS)
