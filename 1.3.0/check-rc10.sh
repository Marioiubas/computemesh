#!/bin/bash
# Behaviour check of the 1.3.0-rc.10 changes on real binaries:
#   F-1  broker grants without --broker-policy are refused, no job is created
#   O-1  a service without --port shows its ready replicas (also mixed versions)
#   hint a blocked broker job names `cmesh status`
# usage: check-rc10.sh <rc.10 cmesh> <rc.9 cmesh>
set -u
new=$1; old=$2; fail=0; pids=(); st=$(mktemp -d)
cleanup() { for p in "${pids[@]}"; do kill -TERM "$p" 2>/dev/null; done; sleep 1; for p in "${pids[@]}"; do kill -9 "$p" 2>/dev/null; done; pkill -9 -f "$st/mark" 2>/dev/null; rm -rf "$st"; }
trap cleanup EXIT
ok() { echo "ok   $*"; }; bad() { echo "FAIL $*"; fail=1; }
mesh() { # name port coordinator-binary worker-binary
  local d=$st/$1; mkdir -p "$d"
  "$3" coordinator --listen 127.0.0.1:$2 --state-dir "$d/c" > "$d/c.log" 2>&1 & pids+=($!)
  for _ in $(seq 100); do grep -q "admin token" "$d/c.log" && break; sleep 0.1; done
  export CMESH_COORDINATOR=127.0.0.1:$2 CMESH_FINGERPRINT=$(grep -o 'sha256:[0-9a-f]\{64\}' "$d/c.log" | head -1)
  export CMESH_ADMIN_TOKEN=$(awk '/admin token:/ {print $3}' "$d/c.log" | head -1)
  "$4" worker -c $CMESH_COORDINATOR -f $CMESH_FINGERPRINT -t $(awk '/worker token:/ {print $3}' "$d/c.log" | head -1) --slots 8 --name w --state-dir "$d/w" > "$d/w.log" 2>&1 & pids+=($!)
  for _ in $(seq 100); do "$new" status 2>/dev/null | grep -q ' w ' && break; sleep 0.1; done; }
jobs_n() { "$new" status --json | python3 -c 'import sys,json; print(len(json.load(sys.stdin)["jobs"]))'; }
ready() { "$1" service list --json | python3 -c 'import sys,json; s=json.load(sys.stdin)["services"][0]; print(s["ready"], len(s["endpoints"]))'; }
until_ready() { for _ in $(seq 50); do [ "$(ready "$1")" = "$2" ] && return 0; sleep 0.2; done; return 1; }

mesh a 47611 "$new" "$new"
for f in --broker-network --broker-credential --broker-mcp; do for iso in "" "--isolation native" "--isolation broker"; do
  "$new" submit -r 0:0 $iso $f x -- "touch $st/ran-new" > "$st/o" 2>&1; rc=$?
  [ $rc = 2 ] && grep -q -- --broker-policy "$st/o" && ok "F-1 rc.10 $f ${iso:-(no --isolation)}: exit 2" || bad "F-1 rc.10 $f $iso: exit $rc: $(head -1 "$st/o")"
done; done
sleep 1; [ "$(jobs_n)" = 0 ] && [ ! -e "$st/ran-new" ] && ok "F-1 rc.10: no job created, nothing ran" || bad "F-1 rc.10: jobs $(jobs_n)"
"$old" submit -r 0:0 --broker-network x -- "touch $st/ran-old" > /dev/null 2>&1
for _ in $(seq 50); do [ -e "$st/ran-old" ] && break; sleep 0.1; done
[ -e "$st/ran-old" ] && ok "contrast: the rc.9 CLI ran the same job natively" || bad "contrast: rc.9 did not reproduce F-1"
"$new" submit -r 0:0 --isolation broker --broker-policy sha256:$(printf '0%.0s' $(seq 64)) -- true > /dev/null 2>&1; sleep 0.5
h=$("$new" status --json; "$new" status); echo "$h" | grep -q 'cmesh status' && ! echo "$h" | grep -q 'cmesh workers' && ok "hint names cmesh status" || bad "hint: $(echo "$h" | grep -o 'needs broker.*' | head -1)"

"$new" service run --name s -r 2 -- "sleep 1000 # $st/mark" > /dev/null
until_ready "$new" "2 0" && ok "O-1 rc.10: ready 2 with 0 endpoints" || bad "O-1 rc.10: $(ready "$new")"
"$new" service list | tee "$st/t"; [ "$(ready "$old")" = "0 0" ] && ok "rc.9 client, rc.10 coordinator: works, still counts endpoints" || bad "rc.9 client: $(ready "$old")"

mesh b 47612 "$old" "$new"
"$new" service run --name p -r 2 --port -- "sleep 1000 # $st/mark" > /dev/null
until_ready "$new" "2 2" && ok "rc.10 client+worker, rc.9 coordinator: ready 2 from endpoints" || bad "mixed: $(ready "$new")"
mesh c 47613 "$new" "$old"
"$new" service run --name q -r 2 -- "sleep 1000 # $st/mark" > /dev/null
until_ready "$new" "2 0" && ok "rc.10 coordinator, rc.9 worker: ready 2" || bad "mixed worker: $(ready "$new")"
[ $fail = 0 ] && echo "RESULT: PASS" || echo "RESULT: FAIL"
