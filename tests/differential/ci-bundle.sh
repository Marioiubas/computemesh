#!/bin/sh
# Completes a differential-harness artifact bundle after a run, passed or failed.
#
#   tests/differential/ci-bundle.sh BUNDLE_DIR TEST_EXIT_STATUS
#
# BUNDLE_DIR already holds observations/ (with logs-* when CHRONOS_KEEP_LOGS=1)
# and test-output.txt. This adds environment.json, REPRODUCE.md, README.md and,
# last, SHA256SUMS over every other file. Run from the repository root.
set -eu

bundle=$1
status=$2
mkdir -p "$bundle/observations"

head=$(git rev-parse HEAD)
if git diff --quiet 101532e42e9cbb011858aa4f836abb805122bd1b -- src Cargo.toml Cargo.lock build.rs 2>/dev/null; then
    system=101532e42e9cbb011858aa4f836abb805122bd1b
else
    system=$head
fi
observations=$(find "$bundle/observations" -name '*-observed.json' | wc -l | tr -d ' ')

jq -n \
    --arg schema "computemesh-differential-ci-environment/1" \
    --arg harness_revision "$head" \
    --arg system_revision "$system" \
    --arg test_exit_status "$status" \
    --arg runs "${CHRONOS_RUNS:-1}" \
    --arg test "${DIFFERENTIAL_TEST:-all}" \
    --arg retention_days "${DIFFERENTIAL_RETENTION_DAYS:-30}" \
    --arg observation_files "$observations" \
    --arg event "${GITHUB_EVENT_NAME:-local}" \
    --arg repository "${GITHUB_REPOSITORY:-local}" \
    --arg workflow_run "${GITHUB_RUN_ID:+${GITHUB_SERVER_URL:-}/${GITHUB_REPOSITORY:-}/actions/runs/$GITHUB_RUN_ID}" \
    --arg run_attempt "${GITHUB_RUN_ATTEMPT:-}" \
    --arg runner_os "${RUNNER_OS:-$(uname -s)}" \
    --arg runner_arch "${RUNNER_ARCH:-$(uname -m)}" \
    --arg kernel "$(uname -srm)" \
    --arg rustc "$(rustc -vV | tr '\n' ';')" \
    --arg cargo "$(cargo -V)" \
    --arg finished_utc "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
    '{schema: $schema, harness_revision: $harness_revision, system_revision: $system_revision,
      test_exit_status: ($test_exit_status | tonumber), test: $test, runs_per_scenario: ($runs | tonumber),
      retention_days: ($retention_days | tonumber),
      observation_files: ($observation_files | tonumber), event: $event, repository: $repository,
      workflow_run: $workflow_run, run_attempt: $run_attempt, runner_os: $runner_os,
      runner_arch: $runner_arch, kernel: $kernel, rustc: $rustc, cargo: $cargo,
      finished_utc: $finished_utc,
      evidence_class: "implementation test (ComputeMesh, CI runner)",
      regression_contracts: []}' > "$bundle/environment.json"

cat > "$bundle/REPRODUCE.md" <<EOF
# Reproducing this run

Check out the harness revision and run the same command:

\`\`\`sh
git checkout $head
cargo build --release
CHRONOS_OBSERVATION_DIR=/some/dir CHRONOS_RUNS=${CHRONOS_RUNS:-1} CHRONOS_KEEP_LOGS=1 \\
    cargo test --release --test differential -- --ignored --test-threads 1 ${DIFFERENTIAL_TEST:+--exact $DIFFERENTIAL_TEST}
\`\`\`

A real run is not deterministic: operating-system scheduling and wall-clock timers order its events, so a rerun
reproduces the scenario and its fault schedule, not the same event order. Each observation file records its
scenario (\`scenario.file\`, \`scenario.sha256\`) and the faults injected (\`injected\`).

Verdicts come from Chronos, not from this repository. In a Chronos checkout (\`rust/\`), for each scenario:

\`\`\`sh
chronos predict differential/SCENARIO.json OUT
chronos compare OUT/SCENARIO-prediction.json observations/SCENARIO-observed.json OUT
chronos verify-evidence OUT
\`\`\`

Check this bundle first: \`sha256sum -c SHA256SUMS\`.
EOF

cat > "$bundle/README.md" <<EOF
# Differential-harness artifact bundle

Implementation tests of ComputeMesh on one CI runner; not production observations, and no count is a performance
figure. Harness revision \`$head\`; system revision \`$system\`; test \`${DIFFERENTIAL_TEST:-all}\`, ${CHRONOS_RUNS:-1}
run(s) per scenario; test exit status $status; kept ${DIFFERENTIAL_RETENTION_DAYS:-30} days, subject to the repository's
limit.

| Content | File | Notes |
|---|---|---|
| Raw observation files | \`observations/*-observed.json\` | \`chronos-observation/2\`; missing for a scenario whose test failed before writing |
| Execution traces | \`observations/logs-SCENARIO-RUN/*.log\`, \`test-output.txt\` | coordinator and worker logs, and the harness's own output; a real run has no Chronos trace |
| Failure schedules and seeds | \`injected\` in each observation file | the fault schedule; a real run has no seed |
| Invariant violation reports | \`properties\` in each observation file, \`test-output.txt\` | the harness's pass/fail per property and its assertion messages; verdicts against a prediction come from Chronos \`compare\` |
| Regression contract ID and version | \`environment.json\` (\`regression_contracts\`) | empty: no regression contract exists yet |
| Repository commit SHAs | \`environment.json\`, each observation's \`system\` and \`harness\` | |
| Environment manifest | \`environment.json\` | runner, kernel, toolchain, workflow run |
| SHA-256 manifest | \`SHA256SUMS\` | over every other file in the bundle |
| Reproduction commands | \`REPRODUCE.md\` | |
EOF

(cd "$bundle" && find . -type f ! -name SHA256SUMS | LC_ALL=C sort | sed 's|^\./||' | tr '\n' '\0' | xargs -0 sha256sum > SHA256SUMS)
