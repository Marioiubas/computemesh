#!/usr/bin/env bash
# Rollback check for a maintenance release: a database written by NEW must
# still open in OLD, with its finished jobs, its stored output and its
# pending work intact.
#
#   scripts/check-db-rollback.sh /path/to/new/cmesh /path/to/old/cmesh [port]
#
# Prints RESULT: PASS or FAIL and exits 0 or 1. A reviewer aid, not the
# acceptance contract.
set -u
new=${1:?usage: $0 NEW_CMESH OLD_CMESH [port]} old=${2:?usage: $0 NEW_CMESH OLD_CMESH [port]}
port=${3:-47942}
st=$(mktemp -d "${TMPDIR:-/tmp}/cmrollback.XXXXXX")
pids=()
cleanup() { kill "${pids[@]}" 2>/dev/null; wait 2>/dev/null; rm -rf "$st"; }
trap cleanup EXIT
fail() { echo "$*"; echo "RESULT: FAIL"; exit 1; }

coordinator() { # bin log
    "$1" coordinator --listen "127.0.0.1:$port" --state-dir "$st/c" > "$st/$2.log" 2>&1 &
    cp=$!; pids+=("$cp")
    for _ in $(seq 60); do grep -q "sha256:" "$st/$2.log" 2>/dev/null && break; sleep 0.25; done
    export CMESH_COORDINATOR="127.0.0.1:$port"
    CMESH_FINGERPRINT=$(grep -o 'sha256:[0-9a-f]\{64\}' "$st/$2.log" | head -1)
    CMESH_ADMIN_TOKEN=$(python3 -c "import json,sys;print(json.load(open(sys.argv[1]))['admin_token'])" "$st/c/credentials.json")
    wt=$(python3 -c "import json,sys;print(json.load(open(sys.argv[1]))['worker_token'])" "$st/c/credentials.json")
    export CMESH_FINGERPRINT CMESH_ADMIN_TOKEN
}
worker() { # bin name
    "$1" worker -c "$CMESH_COORDINATOR" -f "$CMESH_FINGERPRINT" -t "$wt" --name "$2" --state-dir "$st/$2" > "$st/$2.log" 2>&1 &
    wp=$!; pids+=("$wp")
}

echo "new: $("$new" --version)  old: $("$old" --version)"
coordinator "$new" new
worker "$new" w-new
"$new" submit -r 1:3 --name written-by-new --wait -- echo out-{i} || fail "new: job 1 did not succeed"
kill "$wp"; wait "$wp" 2>/dev/null; sleep 1
"$new" submit -r 1:2 --name pending-from-new -- echo later-{i} >/dev/null || fail "new: submit failed"
kill -TERM "$cp"; wait "$cp" 2>/dev/null

coordinator "$old" old
"$old" status | grep -q written-by-new || fail "old: job 1 missing"
[ "$("$old" job 1 --output | grep -c out-)" -ge 3 ] || fail "old: stored output missing"
worker "$old" w-old
"$old" wait 2 || fail "old: pending job did not succeed"
"$old" submit -r 1:1 --name new-in-old --wait -- echo x | grep -q "job 3 " || fail "old: job numbering did not continue"
echo "RESULT: PASS"
