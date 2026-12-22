#!/bin/bash
# Complete a CI bundle: what ran it (environment.json), how to repeat it (REPRODUCE.md), and a hash of every file.
#
# Usage: tests/differential-1.3.0/ci-bundle.sh OUT_DIR OUTCOME SCENARIO RUNS RETENTION_DAYS
set -euo pipefail
out=$1
rm -rf "$out/_bin" # the unpacked release; every observation carries its hashes
head=$(git rev-parse HEAD)
jq -n --arg harness_revision "$head" --arg outcome "$2" --arg scenario "$3" --arg runs "$4" --arg days "$5" \
  --arg workflow_run "${GITHUB_SERVER_URL:-}/${GITHUB_REPOSITORY:-}/actions/runs/${GITHUB_RUN_ID:-}" \
  --arg run_attempt "${GITHUB_RUN_ATTEMPT:-}" --arg kernel "$(uname -srm)" --arg python "$(python3 -V)" \
  --arg finished_utc "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  '{schema: "computemesh-differential-ci-environment/2", system_revision: "95f7339c7f9099fa372057793c5578b85b93ba39",
    system: "computemesh 1.3.0 (published release)", harness_revision: $harness_revision, scenario: $scenario,
    outcome: $outcome, runs: ($runs | tonumber), retention_days: ($days | tonumber), workflow_run: $workflow_run,
    run_attempt: $run_attempt, kernel: $kernel, python: $python, finished_utc: $finished_utc,
    evidence_class: "implementation test (ComputeMesh, CI runner)", regression_contracts: []}' > "$out/environment.json"
cat > "$out/REPRODUCE.md" <<END
# Reproducing this run

\`\`\`sh
git checkout $head
tests/differential-1.3.0/fetch-candidate.sh CANDIDATE
tests/differential-1.3.0/run.sh CANDIDATE OUT $3:$4
\`\`\`

A real run is not deterministic: a rerun repeats the scenario and its fault schedule, not the same event order.
Verdicts come from Chronos (\`rust/\`), not from here:

\`\`\`sh
chronos predict differential/1.3.0/$3.json PREDICTED runs=20
chronos compare PREDICTED/$3-prediction.json $3/run-*/observation.json COMPARED
\`\`\`

These are implementation tests on one CI runner, not production observations, and no count is a performance figure.
END
(cd "$out" && find . -type f ! -name SHA256SUMS -print0 | LC_ALL=C sort -z | xargs -0 sha256sum > SHA256SUMS)
