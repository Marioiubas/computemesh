#!/bin/bash
# Runs in the container as a non-root user: run2.sh <arm64|x86_64> <runs of core cases> <parallel>
A=$1 N=$2 P=$3; B=/t/bin-$A/cmesh O=/t/old-$A/cmesh; cd /t; export TMPDIR=/tmp L=/t/logs/$A; mkdir -p $L; rm -f $L/*.log
echo "version: $($B --version) on $(uname -m), $(id -un)"
{ for i in $(seq $N); do echo "cm13-04-$i|./repro-cm13-04.sh $B $((47620+i))"
    for c in e6-failed-start-counted e10-stop-during-backoff e11-worker-lost-no-replacement e12-two-replicas-stop-during-backoff; do echo "$c-$i|cd cases; BIN=$B LOGROOT=$L/runs ./case-$c.sh"; done; done
  echo "rc4-services|bash ./check-rc4-services.sh $B"; echo "cancel-exit|./repro-cancel-exit.sh $B"; echo "f6|bash ./check-f6.sh $B /t/rc10-$A/cmesh"; echo "rc10-checks|bash ./check-rc10.sh $B /t/rc9-$A/cmesh"; echo "db-123-to-130|./check-db-rollback.sh $O $B 47962"
  for c in a b c d e1-stop-while-committing e2-two-workers-lost e3-coord-crash-after-commit e4-repeated-recovery e5-worker-reconnects e9-crashloop-no-undercount; do echo "$c|cd cases; BIN=$B LOGROOT=$L/runs ./case-$c.sh"; done; } > $L/tasks
cat > /tmp/one <<'X'
n=${1%%|*}; bash -c "${1#*|}" > $L/$n.log 2>&1; echo "$n: $(grep -E 'RESULT|VERDICT' $L/$n.log | sed 's/^\[[0-9:]*\] //' | tr '\n' ' ' | cut -c1-260)"
X
tr '\n' '\0' < $L/tasks | xargs -0 -n1 -P$P bash /tmp/one
st=$(mktemp -d); $B coordinator --listen 127.0.0.1:47964 --state-dir $st/c > $st/n.log 2>&1 & p=$!; sleep 3; kill $p; wait $p 2>/dev/null
$O coordinator --listen 127.0.0.1:47964 --state-dir $st/c > $st/o.log 2>&1 & q=$!; sleep 3; kill $q 2>/dev/null; wait $q 2>/dev/null
echo "1.3.0 db opened by 1.2.3: $(grep -o 'schema version 4 is newer[^;]*' $st/o.log || echo NOT-REFUSED)"
echo "leftover cmesh: $(pgrep -c cmesh || true)"
