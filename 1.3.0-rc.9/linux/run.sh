#!/bin/bash
# Runs inside the container as a non-root user. $1 = arm64 | x86_64, $2 = runs per case
A=$1; N=${2:-3}; B=/t/bin-$A/cmesh; O=/t/old-$A/cmesh; cd /t; export TMPDIR=/tmp
echo "version: $($B --version) on $(uname -m)"
for i in $(seq $N); do echo "cm13-04 run$i: $(./repro-cm13-04.sh $B 2>&1 | tail -1)"; done
bash ./check-rc4-services.sh $B > logs/rc4-$A.log 2>&1; echo "rc4-services: $(grep RESULT logs/rc4-$A.log | tail -1)"
echo "cancel-exit: $(./repro-cancel-exit.sh $B 2>&1 | tail -1)"
echo "db 1.2.3->rc.9: $(./check-db-rollback.sh $O $B 47962 2>&1 | tail -1)"
st=$(mktemp -d); $B coordinator --listen 127.0.0.1:47964 --state-dir $st/c > $st/n.log 2>&1 & p=$!; sleep 3; kill $p; wait $p 2>/dev/null
$O coordinator --listen 127.0.0.1:47964 --state-dir $st/c > $st/o.log 2>&1 & q=$!; sleep 3; kill $q 2>/dev/null; wait $q 2>/dev/null
echo "rc.9 db opened by 1.2.3: $(grep -o 'schema version 4 is newer[^;]*' $st/o.log || echo NOT-REFUSED)"
cd cases
for c in e6-failed-start-counted e10-stop-during-backoff e11-worker-lost-no-replacement e12-two-replicas-stop-during-backoff; do for i in $(seq $N); do
  out=/t/logs/$A-case-$c-run$i.log; BIN=$B LOGROOT=/t/logs/runs-$A ./case-$c.sh > $out 2>&1
  echo "case-$c run$i: $(grep -E 'RESULT|VERDICT' $out | sed 's/^\[[0-9:]*\] //' | tr '\n' ' ' | cut -c1-260)"; done; done
for c in a b c d e1-stop-while-committing e2-two-workers-lost e3-coord-crash-after-commit e4-repeated-recovery e5-worker-reconnects e9-crashloop-no-undercount; do
  [ -f ./case-$c.sh ] || continue; out=/t/logs/$A-case-$c-run1.log; BIN=$B LOGROOT=/t/logs/runs-$A ./case-$c.sh > $out 2>&1
  echo "case-$c run1: $(grep -E 'RESULT|VERDICT' $out | sed 's/^\[[0-9:]*\] //' | tr '\n' ' ' | cut -c1-260)"; done
echo "leftover cmesh: $(pgrep -c cmesh || true)"
