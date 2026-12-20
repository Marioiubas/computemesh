#!/bin/bash
# CM13-04: a replica starts before its `running` state is committed.
# Holds SQLite's write lock, starts a service, kills the coordinator (SIGKILL)
# before the write commits, restarts it, and compares replica starts with
# the reported restarts. Prints CONSISTENT when restarts equals starts - 1.
# Needs python3 and sqlite3. Unix only.
# Usage: scripts/repro-cm13-04.sh <cmesh> [port]
set -u
bin=$1; port=${2:-47995}; st=$(mktemp -d); pids=()
cleanup() { for p in "${pids[@]}"; do kill -TERM "$p" 2>/dev/null; done; sleep 2; for p in "${pids[@]}"; do kill -9 "$p" 2>/dev/null; done; pkill -f "$st/starts" 2>/dev/null; rm -rf "$st"; }
trap cleanup EXIT
sc() { "$bin" coordinator --listen "127.0.0.1:$port" --state-dir "$st/c" --durable-fsync --heartbeat-timeout 4 >> "$st/c.log" 2>&1 & cp=$!; pids+=($cp)
  for _ in $(seq 60); do [ "$(grep -c 'admin token' "$st/c.log")" -ge "$1" ] && break; sleep 0.25; done; }
sc 1
fp=$(grep -o 'sha256:[0-9a-f]\{64\}' "$st/c.log" | head -1); wt=$(awk '/worker token:/ {print $3}' "$st/c.log" | head -1)
export CMESH_ADMIN_TOKEN=$(awk '/admin token:/ {print $3}' "$st/c.log" | head -1) CMESH_COORDINATOR="127.0.0.1:$port" CMESH_FINGERPRINT="$fp"
"$bin" worker -c "127.0.0.1:$port" -f "$fp" -t "$wt" --slots 2 --name w --state-dir "$st/w" > "$st/w.log" 2>&1 & pids+=($!)
for _ in $(seq 40); do "$bin" status 2>/dev/null | grep -q ' w ' && break; sleep 0.25; done
# The service needs 3 slots and the first worker has 2, so it stays
# pending. The write lock is then taken, and a 4-slot worker joins: the
# replica's dispatch write waits on the lock.
python3 - "$st/c/state.db" "$st/locked" "$st/release" <<'PY' & lp=$!; pids+=($lp)
import sqlite3, sys, os, time
db, locked, release = sys.argv[1:]
c = sqlite3.connect(db, timeout=30, isolation_level=None)
while not os.path.exists(release + ".go"): time.sleep(0.01)
c.execute("BEGIN EXCLUSIVE"); open(locked, "w").close()
while not os.path.exists(release): time.sleep(0.02)
c.execute("ROLLBACK")
PY
"$bin" service run --name r --replicas 1 --cpus 3 -- "echo \$\$ >> $st/starts; exec sleep 1000" >/dev/null 2>&1
touch "$st/release.go"; for _ in $(seq 100); do [ -e "$st/locked" ] && break; sleep 0.02; done
"$bin" worker -c "127.0.0.1:$port" -f "$fp" -t "$wt" --slots 4 --name w2 --state-dir "$st/w2" > "$st/w2.log" 2>&1 & pids+=($!)
for _ in $(seq 100); do [ -s "$st/starts" ] && break; sleep 0.05; done
echo "replica started under the lock: $(wc -l < "$st/starts" | tr -d ' ')"
sqlite3 "file:$st/c/state.db?mode=ro" "select status, attempts, losses from tasks" 2>&1 | head -2 | sed 's/^/  stored before kill: /'
kill -9 $cp; wait $cp 2>/dev/null; touch "$st/release"; wait $lp
echo "  stored after kill: $(sqlite3 "$st/c/state.db" "select status||' attempts='||attempts||' losses='||losses from tasks")"
sc 2
for _ in $(seq 80); do [ "$(wc -l < "$st/starts")" -ge 2 ] && break; sleep 0.25; done; sleep 1
starts=$(wc -l < "$st/starts" | tr -d ' ')
restarts=$("$bin" service list --json | python3 -c 'import sys,json; print(sum(s["restarts"] for s in json.load(sys.stdin)["services"]))')
echo "actual starts: $starts  expected restarts: $((starts-1))  reported restarts: $restarts"
[ "$restarts" = "$((starts-1))" ] && echo "RESULT: CONSISTENT" || echo "RESULT: CM13-04 REPRODUCED"
