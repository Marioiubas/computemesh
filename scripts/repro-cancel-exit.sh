#!/usr/bin/env bash
# Reproduces the steps of Noetform Alpha 001's cancellation case against a
# `cmesh` binary: two running tasks, `cancel`, then `wait` must print
# "2 cancelled" and exit nonzero (not 0, not a 124 timeout), and no task
# process may remain.
#
#   scripts/repro-cancel-exit.sh /path/to/cmesh [port]
#
# Expected: cmesh 1.2.1 prints "RESULT: FAIL" (wait exits 0), 1.2.2 and
# later print "RESULT: PASS". Exits 0 on PASS, 1 on FAIL. A reproduction
# aid for reviewers, not the acceptance contract.
set -u
bin=${1:?usage: $0 /path/to/cmesh [port]}
port=${2:-47913}
secs=$((6000 + RANDOM % 900))
st=$(mktemp -d "${TMPDIR:-/tmp}/cmrepro.XXXXXX")
cleanup() { kill "${wp:-}" "${cp:-}" 2>/dev/null; wait 2>/dev/null; rm -rf "$st"; }
trap cleanup EXIT

"$bin" --version
"$bin" coordinator --listen "127.0.0.1:$port" --state-dir "$st/c" --heartbeat-timeout 5 > "$st/c.log" 2>&1 &
cp=$!
for _ in $(seq 60); do grep -q "admin token" "$st/c.log" 2>/dev/null && break; sleep 0.5; done
fp=$(grep -o 'sha256:[0-9a-f]\{64\}' "$st/c.log" | head -1)
wt=$(awk '/worker token:/ {print $3}' "$st/c.log" | head -1)
CMESH_ADMIN_TOKEN=$(awk '/admin token:/ {print $3}' "$st/c.log" | head -1)
export CMESH_ADMIN_TOKEN CMESH_COORDINATOR="127.0.0.1:$port" CMESH_FINGERPRINT="$fp"
"$bin" worker -c "127.0.0.1:$port" -f "$fp" -t "$wt" --slots 2 --name acc-w --state-dir "$st/w" > "$st/w.log" 2>&1 &
wp=$!
for _ in $(seq 30); do "$bin" status 2>/dev/null | grep -q acc-w && break; sleep 0.5; done

job=$("$bin" submit -r 0:1 --name cancel-me -- sleep "$secs" 2>&1 | grep -o 'job [0-9]*' | head -1 | cut -d' ' -f2)
running=0
for _ in $(seq 40); do
    running=$(pgrep -xf "sleep $secs" | wc -l | tr -d ' ')
    [ "$running" = 2 ] && break
    sleep 0.5
done
"$bin" cancel "$job"; cancel_rc=$?
"$bin" wait "$job" > "$st/wait.txt" 2>&1; wait_rc=$?
left=1
for _ in $(seq 40); do
    left=$(pgrep -xf "sleep $secs" | wc -l | tr -d ' ')
    [ "$left" = 0 ] && break
    sleep 0.25
done
cat "$st/wait.txt"
echo "running before cancel: $running; cancel exit: $cancel_rc; wait exit: $wait_rc; processes left: $left"

result=PASS
[ "$running" = 2 ] || { result=FAIL; echo "expected 2 running task processes"; }
[ "$cancel_rc" = 0 ] || { result=FAIL; echo "cancel must exit 0"; }
grep -q '2 cancelled' "$st/wait.txt" || { result=FAIL; echo "wait must report 2 cancelled"; }
{ [ "$wait_rc" != 0 ] && [ "$wait_rc" != 124 ]; } || { result=FAIL; echo "wait must exit nonzero (not 0, not 124) for a cancelled job"; }
[ "$left" = 0 ] || { result=FAIL; echo "task processes outlived the cancel"; }
echo "RESULT: $result"
[ "$result" = PASS ]
