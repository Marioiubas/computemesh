#!/bin/sh
# Runs ComputeMesh's broker tests against a real Sandbox build, in required
# mode: a missing broker, a skipped test or a failing one is a failure.
#
#   scripts/broker-acceptance.sh /path/to/sandbox/code/target/debug/broker
#
# The broker's `brokerd` and `broker-sandbox-shim` must sit beside it. The
# script prints the broker's identity (contract, backend, policy) and the
# ComputeMesh commit so a run can be recorded as evidence; it does not record
# anything itself and is not an acceptance verdict.
set -eu

broker=${1:?usage: $0 /path/to/broker}
case $broker in /*) ;; *) broker=$(pwd)/$broker ;; esac
for f in "$broker" "$(dirname "$broker")/brokerd" "$(dirname "$broker")/broker-sandbox-shim"; do
    if [ ! -x "$f" ]; then
        echo "FAIL: $f is missing or not executable" >&2
        exit 1
    fi
done

cd "$(dirname "$0")/.."
echo "computemesh $(git describe --always --dirty 2>/dev/null || echo unknown) $(grep -m1 '^version' Cargo.toml)"
"$broker" capabilities

out=$(mktemp)
trap 'rm -f "$out"' EXIT
CMESH_REQUIRE_BROKER=1 CMESH_TEST_BROKER=$broker \
    cargo test --locked --test broker -- --nocapture --test-threads=1 2>&1 | tee "$out"
# Belt and braces: required mode already fails on a skip, but a run that
# printed SKIPPED or ran no test must never be reported as a pass.
if grep -q 'SKIPPED' "$out" || ! grep -q 'test result: ok\. [1-9]' "$out"; then
    echo "FAIL: a required broker test was skipped or none ran" >&2
    exit 1
fi
echo "PASS: broker tests ran against $broker"
