#!/bin/bash
# Download the frozen 1.3.0-rc.9 package and check it against the committed evidence.
#
# Usage: tests/differential-rc9/fetch-candidate.sh DIR     (needs `gh` with read access to Actions)
#
# The package is the CI artifact release-candidate-e4a7c96…, which PROVENANCE.md on `evidence/release-candidates`
# names (it expires 2027-03-21). SHA256SUMS and every .buildinfo must be byte-identical to that branch's copies, at
# the commit pinned here, and every archive must match SHA256SUMS. These are research pins of this harness only.
set -euo pipefail
artifact=17420788490
evidence=18a1cd7
repo=${GITHUB_REPOSITORY:-Marioiubas/computemesh}
root=$(cd "$(dirname "$0")/../.." && pwd)
mkdir -p "$1"; dir=$(cd "$1" && pwd)
[ -z "$(ls -A "$dir")" ] || { echo "$dir is not empty" >&2; exit 1; }
gh api "repos/$repo/actions/artifacts/$artifact/zip" > "$dir.zip"
python3 -I -m zipfile -e "$dir.zip" "$dir"
rm "$dir.zip"
for f in SHA256SUMS $(cd "$dir" && ls ./*.buildinfo); do
  git -C "$root" show "$evidence:1.3.0-rc.9/${f#./}" | cmp - "$dir/$f"
done
(cd "$dir" && sha256sum -c SHA256SUMS)
