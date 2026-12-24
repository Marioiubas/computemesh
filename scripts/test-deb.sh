#!/bin/sh
# Installs a .deb, runs a job through its systemd worker, and removes it.
#
#   sudo sh scripts/test-deb.sh <package.deb>
#
# Needs systemd and root, and changes the system: run it on a throwaway
# machine. The Reproducible build workflow does, on both Linux targets.
set -eu

deb=$(realpath "${1:?usage: $0 <package.deb>}")
[ "$(id -u)" = 0 ] || { echo "error: run as root" >&2; exit 1; }
if [ -e /etc/computemesh ] || id computemesh > /dev/null 2>&1; then
    echo "error: this machine already has a ComputeMesh setup; not touching it" >&2
    exit 1
fi

dir=$(mktemp -d)
coord=
cleanup() {
    rc=$?
    if [ "$rc" -ne 0 ]; then
        echo "--- coordinator"; cat "$dir/coord.log" 2> /dev/null || true
        echo "--- worker"; journalctl -u cmesh-worker --no-pager -n 50 || true
    fi
    [ -z "$coord" ] || kill "$coord" 2> /dev/null || true
    rm -rf "$dir"
    exit "$rc"
}
trap cleanup EXIT
ok() { echo "ok: $*"; }
fail() { echo "FAILED: $*" >&2; exit 1; }

DEBIAN_FRONTEND=noninteractive apt-get install -y "$deb"
version=$(dpkg-deb -f "$deb" Version | tr '~' '-')
[ "$(cmesh --version)" = "cmesh $version" ] || fail "cmesh --version is not $version"
[ -z "$(dpkg -V computemesh)" ] || fail "installed files differ from the package"
ok "installed cmesh $version"

systemd-analyze verify /usr/lib/systemd/system/cmesh-worker.service
id computemesh
! systemctl is-enabled --quiet cmesh-worker || fail "the worker is enabled after install"
! systemctl is-active --quiet cmesh-worker || fail "the worker runs after install"
systemctl start cmesh-worker
! systemctl is-active --quiet cmesh-worker || fail "the worker runs without a configuration"
ok "the unit is valid and does nothing until it is configured"

cmesh coordinator --listen 127.0.0.1:47999 --state-dir "$dir/coord" > "$dir/coord.log" 2>&1 &
coord=$!
i=0
until grep -q 'admin token:' "$dir/coord.log"; do
    i=$((i + 1)); [ "$i" -lt 100 ] || fail "the coordinator did not start"
    sleep 0.1
done
field() { sed -n "s/^  $1: *//p" "$dir/coord.log"; }
fp=$(field fingerprint)
at=$(field 'admin token')
wt=$(field 'worker token')

install -D -m 600 /usr/share/doc/computemesh/examples/worker.env /etc/computemesh/worker.env
sed -i -e 's|^CMESH_COORDINATOR=.*|CMESH_COORDINATOR=127.0.0.1:47999|' \
    -e "s|^CMESH_FINGERPRINT=.*|CMESH_FINGERPRINT=$fp|" \
    -e "s|^CMESH_WORKER_TOKEN=.*|CMESH_WORKER_TOKEN=$wt|" \
    -e 's|^#CMESH_WORKER_ARGS=.*|CMESH_WORKER_ARGS=--slots 2 --tag from-deb|' /etc/computemesh/worker.env
systemctl enable --now cmesh-worker

# A shipped program must run in the workspace, as the service's user, with
# the options of worker.env, and without seeing the token.
cat > "$dir/tool" <<'TOOL'
#!/bin/sh
mkdir out
{ id -un; env | grep -c WORKER_TOKEN || true; } > "out/$1.txt"
TOOL
chmod +x "$dir/tool"
export CMESH_COORDINATOR=127.0.0.1:47999 CMESH_FINGERPRINT="$fp" CMESH_ADMIN_TOKEN="$at"
timeout 60 cmesh submit -r 1:3 --require from-deb --input "$dir/tool" --collect 'out/*' --wait -- ./tool '{i}'
cmesh fetch 1 --out "$dir/out"
for i in 1 2 3; do
    [ "$(tr '\n' ' ' < "$dir/out/$i/out/$i.txt")" = "computemesh 0 " ] || fail "task $i: $(cat "$dir/out/$i/out/$i.txt")"
done
ok "the systemd worker ran a job as computemesh"

# Installing again (as an upgrade does) keeps the settings and the worker.
pid=$(systemctl show -p MainPID --value cmesh-worker)
dpkg -i "$deb"
[ "$(systemctl show -p MainPID --value cmesh-worker)" = "$pid" ] || fail "an upgrade restarted the worker"
grep -q "$wt" /etc/computemesh/worker.env || fail "an upgrade changed worker.env"
ok "an upgrade leaves the running worker and its settings alone"

apt-get purge -y computemesh
! systemctl is-active --quiet cmesh-worker || fail "the worker still runs after removal"
[ ! -e /usr/bin/cmesh ] || fail "cmesh is still installed"
[ -e /etc/computemesh/worker.env ] || fail "removal deleted worker.env"
ok "removal stops the worker and keeps its settings"
