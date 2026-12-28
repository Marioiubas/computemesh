#!/bin/sh
# Regression tests for scripts/broker-acceptance.sh: it must never report
# PASS unless cargo exited 0 and every required test reported ok. Uses fake
# broker binaries and a fake cargo; needs no Rust build and no Sandbox.
#
#   sh scripts/test-broker-acceptance.sh
set -u

here=$(cd "$(dirname "$0")" && pwd)
script="$here/broker-acceptance.sh"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
failures=0

# A complete fake broker install. It fails unless the script gave it a home
# of its own, so a run can never use the user's broker.
unset BROKER_HOME
mkdir -p "$tmp/broker"
for f in broker brokerd broker-sandbox-shim; do
    printf '#!/bin/sh\n[ -f "$BROKER_HOME/config/broker.toml" ] || exit 4\necho "contract broker.exec/v1"\n' > "$tmp/broker/$f"
    chmod +x "$tmp/broker/$f"
done

# fake_cargo <exit-status> <output-file>: a cargo that prints the file and
# exits with the status.
fake_cargo() {
    printf '#!/bin/sh\ncat "%s"\nexit %s\n' "$2" "$1" > "$tmp/cargo"
    chmod +x "$tmp/cargo"
}

good="$tmp/good.out"
cat > "$good" <<'OUT'
running 2 tests
test a_worker_whose_broker_is_missing_refuses_to_start ... ok
test broker_jobs_run_sandboxed_end_to_end ... ok

test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 4.96s
OUT

# expect <want: pass|fail> <description> <broker path>
expect() {
    want=$1 what=$2 broker=$3
    if CMESH_ACCEPTANCE_CARGO="$tmp/cargo" sh "$script" "$broker" > "$tmp/run.log" 2>&1; then
        got=pass
    else
        got=fail
    fi
    if [ "$got" = "$want" ] && { [ "$got" = fail ] || grep -q '^PASS:' "$tmp/run.log"; }; then
        echo "ok   $what"
    else
        echo "FAIL $what: wanted $want, got $got"
        sed 's/^/     | /' "$tmp/run.log"
        failures=$((failures + 1))
    fi
}

fake_cargo 0 "$good"
expect pass "all required tests ok and cargo exits 0" "$tmp/broker/broker"

fake_cargo 101 "$good"
expect fail "cargo exits nonzero after a successful-looking summary" "$tmp/broker/broker"

fake_cargo 1 /dev/null
expect fail "cargo fails with no output (subprocess failure)" "$tmp/broker/broker"

printf 'SKIPPED: CMESH_TEST_BROKER is not set\n' > "$tmp/skip.out"
cat "$good" >> "$tmp/skip.out"
fake_cargo 0 "$tmp/skip.out"
expect fail "a skipped test alongside a passing summary" "$tmp/broker/broker"

printf 'running 0 tests\n\ntest result: ok. 0 passed; 0 failed; 0 ignored\n' > "$tmp/none.out"
fake_cargo 0 "$tmp/none.out"
expect fail "no test ran" "$tmp/broker/broker"

grep -v broker_jobs_run_sandboxed "$good" > "$tmp/missing-test.out"
fake_cargo 0 "$tmp/missing-test.out"
expect fail "a required test is absent though the summary is ok" "$tmp/broker/broker"

sed 's/broker_jobs_run_sandboxed_end_to_end ... ok/broker_jobs_run_sandboxed_end_to_end ... FAILED/' "$good" > "$tmp/failed.out"
fake_cargo 0 "$tmp/failed.out"
expect fail "a test reports FAILED but cargo exits 0" "$tmp/broker/broker"

fake_cargo 0 "$good"
expect fail "the broker binary is missing" "$tmp/nowhere/broker"

mkdir -p "$tmp/partial" && cp "$tmp/broker/broker" "$tmp/broker/brokerd" "$tmp/partial/"
expect fail "the sandbox shim is missing" "$tmp/partial/broker"

mkdir -p "$tmp/noexec" && cp "$tmp/broker/"* "$tmp/noexec/" && chmod -x "$tmp/noexec/brokerd"
expect fail "brokerd is not executable" "$tmp/noexec/broker"

mkdir -p "$tmp/badcaps" && cp "$tmp/broker/"* "$tmp/badcaps/"
printf '#!/bin/sh\necho "cannot start brokerd" >&2\nexit 3\n' > "$tmp/badcaps/broker"
chmod +x "$tmp/badcaps/broker"
expect fail "broker capabilities fails" "$tmp/badcaps/broker"

if [ "$failures" -ne 0 ]; then
    echo "$failures regression check(s) failed"
    exit 1
fi
echo "all broker-acceptance regression checks passed"
