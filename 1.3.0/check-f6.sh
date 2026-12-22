#!/bin/bash
# F-6: check-f6.sh <new cmesh> <rc.10 cmesh>. Isolation options after the
# command must be refused, not run natively; rc.10 is the control.
set -u
NEW=$1 OLD=$2; W=$(mktemp -d); PORT=$((20000 + RANDOM % 20000)); fail=0
"$NEW" coordinator --listen 127.0.0.1:$PORT --state-dir "$W/c" >"$W/c.log" 2>&1 & C=$!
trap 'kill $C ${K:-} 2>/dev/null; wait 2>/dev/null; rm -rf "$W"' EXIT
for _ in $(seq 50); do "$NEW" coordinator --show-credentials --state-dir "$W/c" >"$W/creds" 2>/dev/null && grep -q admin "$W/creds" && break; sleep 0.1; done
get() { awk -v k="$1" 'index($0,k":"){print $NF}' "$W/creds"; }
export CMESH_COORDINATOR=127.0.0.1:$PORT CMESH_FINGERPRINT=$(get fingerprint) CMESH_ADMIN_TOKEN=$(get "admin token") CMESH_LOG=error
"$NEW" worker -c 127.0.0.1:$PORT -f "$CMESH_FINGERPRINT" -t "$(get 'worker token')" --state-dir "$W/w" >"$W/w.log" 2>&1 & K=$!
sleep 1.5
printf '#!/bin/sh\necho "ran $*" >> "%s/ran"\n' "$W" >"$W/tool.sh"; chmod +x "$W/tool.sh"
P=sha256:$(printf '0%.0s' $(seq 64))
t() { # name, expected exit, expected line in ran ("" = must not run), args...
  local n=$1 e=$2 l=$3; shift 3; rm -f "$W/ran"; local o; o=$("$@" 2>&1 </dev/null); local x=$?
  local got; got=$(cat "$W/ran" 2>/dev/null)
  if [ $x = "$e" ] && [ "$got" = "$l" ]; then echo "PASS $n (exit $x, ran: '${got}')"; else fail=1; echo "FAIL $n: exit $x (want $e), ran '$got' (want '$l'): $o"; fi; }
t "control: rc.10 runs it natively" 0 "ran --isolation broker --broker-policy $P" "$OLD" submit --wait "$W/tool.sh" --isolation broker --broker-policy $P
t "refused after the command" 2 "" "$NEW" submit --wait "$W/tool.sh" --isolation broker --broker-policy $P
t "refused, = form" 2 "" "$NEW" submit --wait "$W/tool.sh" --isolation=broker
t "refused, service run" 2 "" "$NEW" service run "$W/tool.sh" --isolation broker
t "refused with --json" 2 "" "$NEW" submit --json --wait "$W/tool.sh" --broker-network x
t "-- before the command: its own option" 0 "ran --isolation broker" "$NEW" submit --wait -- "$W/tool.sh" --isolation broker
t "-- after the command word" 0 "ran -- --isolation broker" "$NEW" submit --wait "$W/tool.sh" -- --isolation broker
t "other options still passed on" 0 "ran --timeout 5 --require x" "$NEW" submit --wait "$W/tool.sh" --timeout 5 --require x
rm -f "$W/ran"; "$NEW" submit --isolation broker --broker-policy $P "$W/tool.sh" >/dev/null; x=$?; sleep 1.5
if [ $x = 0 ] && [ ! -e "$W/ran" ] && "$NEW" status | grep -q "0/1\|pending\|blocked\|waiting"; then echo "PASS options before the command: the job waits and does not run"; else fail=1; echo "FAIL options before the command: exit $x"; "$NEW" status; fi
[ $fail = 0 ] && echo "VERDICT: PASS" || { echo "VERDICT: FAIL"; exit 1; }
