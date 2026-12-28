#!/bin/sh
# Runs ComputeMesh's broker tests against a real Sandbox build, in required
# mode: a missing component, a skipped test, a failing test or a nonzero
# Cargo exit is a failure.
#
#   scripts/broker-acceptance.sh /path/to/sandbox/code/target/debug/broker
#
# The broker's `brokerd` and `broker-sandbox-shim` must sit beside it. The
# script prints the broker's identity (contract, backend, policy) and the
# ComputeMesh commit so a run can be recorded as evidence; it does not record
# anything itself and is not an acceptance verdict.
#
# Everything runs in a broker home of its own: the broker under test never
# opens the policy, audit log or daemon of the user who runs this.
#
# CMESH_ACCEPTANCE_CARGO overrides the cargo command; it exists only so
# scripts/test-broker-acceptance.sh can inject faults.
set -eu

# Each of these must appear as "<name> ... ok" in the test output.
REQUIRED_TESTS="broker_jobs_run_sandboxed_end_to_end a_worker_whose_broker_is_missing_refuses_to_start"

fail() {
    echo "FAIL: $*" >&2
    exit 1
}

broker=${1:?usage: $0 /path/to/broker}
case $broker in /*) ;; *) broker=$(pwd)/$broker ;; esac
for f in "$broker" "$(dirname "$broker")/brokerd" "$(dirname "$broker")/broker-sandbox-shim"; do
    [ -f "$f" ] && [ -x "$f" ] || fail "$f is missing or not executable"
done

cd "$(dirname "$0")/.."
# In /tmp to keep it short: the path of the daemon's socket is limited.
home=$(mktemp -d /tmp/cmba.XXXXXX)
out=$(mktemp)
trap 'rm -rf "${home:?}"; rm -f "$out"' EXIT
mkdir "$home/config"
echo 'version = 1' > "$home/config/broker.toml"
export BROKER_HOME="$home" BROKER_DAEMON_IDLE_SECS=5

echo "computemesh $(git describe --always --dirty 2>/dev/null || echo unknown) $(grep -m1 '^version' Cargo.toml)"
"$broker" capabilities || fail "broker capabilities exited $?"

cargo=${CMESH_ACCEPTANCE_CARGO:-cargo}
# No pipeline: under POSIX sh a pipeline's status is its last command's,
# so `cargo ... | tee` would hide a failing cargo. Capture, then show.
status=0
CMESH_REQUIRE_BROKER=1 CMESH_TEST_BROKER=$broker \
    $cargo test --locked --test broker -- --nocapture --test-threads=1 > "$out" 2>&1 || status=$?
cat "$out"

[ "$status" -eq 0 ] || fail "cargo test exited $status"
! grep -q 'SKIPPED' "$out" || fail "a required broker test was skipped"
! grep -Eq '(FAILED|panicked)' "$out" || fail "a broker test failed"
grep -Eq '^test result: ok\. [1-9][0-9]* passed; 0 failed' "$out" || fail "no passing test summary"
for t in $REQUIRED_TESTS; do
    grep -Eq "^test $t \.\.\. ok\$" "$out" || fail "required test $t did not report ok"
done
echo "PASS: broker tests ran against $broker"
