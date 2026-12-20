#!/bin/bash
# Behaviour check of CM13-01 (health-check process trees) and D-1 (restarts)
# on a real cmesh binary: coordinator + worker processes, real signals.
set -u
bin=$1; port=${2:-47990}
st=$(mktemp -d); pids=()
cleanup() { for p in "${pids[@]}"; do kill -9 "$p" 2>/dev/null; done; pkill -f "$st/starts" 2>/dev/null; rm -rf "$st"; }
trap cleanup EXIT
# Usage: check-rc4-services.sh <cmesh binary> [port]. Unix only.
fail=0
alive() { kill -0 "$1" 2>/dev/null; }
alldead() { # file, what
  local n=0 left=""; for p in $(cat "$1" 2>/dev/null); do n=$((n+1)); alive "$p" && left="$left $p"; done
  if [ "$n" -eq 0 ]; then echo "FAIL $2: no pids recorded"; fail=1
  elif [ -n "$left" ]; then echo "FAIL $2: alive:$left"; kill -9 $left 2>/dev/null; fail=1
  else echo "ok   $2 ($n health-check processes, all gone)"; fi; }
start_coord() {
  "$bin" coordinator --listen "127.0.0.1:$port" --state-dir "$st/c" --heartbeat-timeout 4 >> "$st/c.log" 2>&1 & cp=$!; pids+=($cp)
  for _ in $(seq 60); do grep -q "admin token" "$st/c.log" 2>/dev/null && break; sleep 0.5; done; }
start_coord
fp=$(grep -o 'sha256:[0-9a-f]\{64\}' "$st/c.log" | head -1)
wt=$(awk '/worker token:/ {print $3}' "$st/c.log" | head -1)
export CMESH_ADMIN_TOKEN=$(awk '/admin token:/ {print $3}' "$st/c.log" | head -1) CMESH_COORDINATOR="127.0.0.1:$port" CMESH_FINGERPRINT="$fp"
worker() { "$bin" worker -c "127.0.0.1:$port" -f "$fp" -t "$wt" --slots 4 --name "$1" --state-dir "$st/$1" > "$st/$1.log" 2>&1 & echo $!; }
wa=$(worker wa); pids+=($wa)
for _ in $(seq 30); do "$bin" status 2>/dev/null | grep -q wa && break; sleep 0.5; done
svc() { "$bin" service run --json "$@" | python3 -c 'import sys,json; d=json.load(sys.stdin); print(d.get("job_id") or d["job"]["id"])'; }
restarts() { "$bin" service list --json | python3 -c "
import sys,json; d=json.load(sys.stdin)
for s in d.get('services',[]):
  if s.get('id')==$1 or s.get('job_id')==$1: print(s['restarts'])"; }

# 1. A health check that exits 0 but leaves a child behind, every second.
h1=$(svc --name h1 --health "exec:sleep 300 & echo \$! >> $st/hc1; exit 0" --start-period 0 --health-interval 1 -- sleep 1000)
sleep 4; cp1=$(cat $st/hc1); sleep 2; echo "$cp1" > $st/hc1-early; alldead $st/hc1-early "check exits normally"
"$bin" service stop $h1 >/dev/null; sleep 2; alldead $st/hc1 "after service stop"

# 2. A long-running check, then the worker is stopped (SIGTERM).
h2=$(svc --name h2 --health "exec:sleep 300 & echo \$! >> $st/hc2; wait" --start-period 0 --health-interval 1 -- sleep 1000)
r=$(svc --name r -- "echo \$\$ >> $st/starts; exec sleep 1000")
for _ in $(seq 40); do [ -s $st/hc2 ] && break; sleep 0.25; done
sleep 1; echo "restarts before: $(restarts $r)"
kill -TERM $wa; for _ in $(seq 40); do alive $wa || break; sleep 0.25; done
sleep 1; alldead $st/hc2 "worker stopped (SIGTERM)"

# 3. D-1: the replica restarts on a new worker, then the coordinator restarts.
wb=$(worker wb); pids+=($wb)
n=""; for _ in $(seq 60); do n=$(restarts $r); [ "$n" = 1 ] && break; sleep 0.5; done
[ "$n" = 1 ] && echo "ok   restarts after lost worker = 1" || { echo "FAIL restarts after lost worker = $n"; fail=1; }
# Only a replica that is running when the coordinator stops is restarted.
for _ in $(seq 60); do [ "$(wc -l < $st/starts)" -ge 2 ] && break; sleep 0.5; done
echo "     replica starts before coordinator restart: $(wc -l < $st/starts | tr -d ' ')"
kill -TERM $cp; wait $cp 2>/dev/null; start_coord
n=""; for _ in $(seq 80); do n=$(restarts $r 2>/dev/null); [ "$n" = 2 ] && break; sleep 0.5; done
for _ in $(seq 40); do [ "$(wc -l < $st/starts)" -ge 3 ] && break; sleep 0.5; done
echo "     replica starts after coordinator restart: $(wc -l < $st/starts | tr -d ' ')"
[ "$n" = 2 ] && echo "ok   restarts after coordinator restart = 2" || { echo "FAIL restarts after coordinator restart = $n"; fail=1; }
"$bin" service stop $h2 >/dev/null 2>&1; "$bin" service stop $r >/dev/null 2>&1
[ $fail = 0 ] && echo "RESULT: PASS" || echo "RESULT: FAIL"
