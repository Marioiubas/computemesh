#!/usr/bin/env python3
"""Differential harness for ComputeMesh 1.3.0-rc.4 (Chronos ADR-0053).

It drives a checksummed `cmesh` binary from outside and writes what it saw as
`chronos-observation/1` files. It reads only:

- `computemesh.cli/v1` JSON from `cmesh status|job|wait|service list --json`,
  and the exit code of `cmesh wait`;
- a copy of the coordinator's state directory (its SQLite database);
- the process table (`ps` on macOS, `/proc` on Linux);
- marker files that the task and replica commands write about themselves.

Nothing in ComputeMesh is changed or instrumented. Python standard library only.
The harness records what happened; Chronos predicts the intended contract on
its own and gives the verdicts.

Usage:
  harness.py run   --bin CMESH --buildinfo FILE --out DIR --scenario NAME [--runs N]
  harness.py stamp --out DIR [--chronos-scenarios DIR]
  harness.py list
"""

import argparse
import datetime
import hashlib
import json
import os
import platform
import re
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import threading
import time
import traceback

TICK = 0.25  # seconds: one Chronos tick, as in the 1.2.1 harness
OBSERVED_CLASS = "implementation test (ComputeMesh, local host)"
HARNESS_NAME = "computemesh tests/differential-rc4"
MAX_ATTEMPTS = 3  # the job's --attempts (default)
MAX_LOSSES = 5    # failure-semantics.md: a task fails after 5 lost workers
HERE = os.path.dirname(os.path.abspath(__file__))
DEFAULT_CHRONOS = os.path.expanduser("~/intelligenceos/chronos/rust/differential/rc4")

# ---------------------------------------------------------------------------
# Scenarios. Names match the Chronos files under rust/differential/rc4/ on the
# Chronos branch proposed/computemesh-1.3.0-rc.4-differential.
# ---------------------------------------------------------------------------

def batch(file, workers, slots, ticks, tasks, faults, horizon, durable=False, relayed=()):
    return dict(kind="batch", file=file, workers=workers, slots=slots, task_ticks=ticks,
                tasks=tasks, submit_at=5, faults=faults, horizon=horizon,
                durable_fsync=durable, relayed=list(relayed))

SCENARIOS = {
    "cancel-running": batch("cancel-running.json", ["n2", "n3"], 2, (80, 120), 6,
                            [(60, "cancel", None)], 600),
    "worker-kill": batch("worker-kill.json", ["n2", "n3", "n4"], 2, (20, 60), 12,
                         [(30, "kill-worker", "n3"), (50, "restart-worker", "n3")], 1200),
    "stale-partition": batch("stale-partition.json", ["n2", "n3", "n4"], 2, (100, 140), 4,
                             [(20, "partition", "n2"), (200, "heal", "n2")], 1200, relayed=["n2"]),
    "worker-stop": batch("worker-stop.json", ["n2", "n3", "n4"], 2, (80, 120), 6,
                         [(30, "stop-worker", "n3"), (130, "continue-worker", "n3")], 1200),
    "publish-restart": batch("publish-restart.json", ["n2", "n3", "n4"], 2, (20, 60), 6,
                             [(45, "kill-coordinator", None), (65, "restart-coordinator", None)],
                             1200, durable=True),
    "worker-loss-bound": batch("worker-loss-bound.json", ["n2"], 1, (400, 400), 1,
                               [(t, f, "n2") for k in (40, 120, 200, 280, 360)
                                for (t, f) in ((k, "kill-worker"), (k + 5, "restart-worker"))], 900),
    "cancel-then-worker-kill": batch("cancel-then-worker-kill.json", ["n2", "n3"], 2, (80, 120), 6,
                                     [(60, "cancel", None), (61, "kill-worker", "n3"),
                                      (80, "restart-worker", "n3")], 600),
    "service-replica-exit": dict(
        kind="service", file="service-replica-exit.json", workers=["n2", "n3"], slots=2, replicas=2,
        faults=[(60, "exit", 0), (120, "exit", 0)], horizon=400,
        fault_text="kill -9 of the replica process of slot 0 at ticks 60 and 120"),
    "service-worker-kill": dict(
        kind="service", file="service-worker-kill.json", workers=["n2", "n3"], slots=1, replicas=1,
        faults=[(60, "kill-worker", "n2")], horizon=400,
        fault_text="SIGKILL of cmesh worker process n2, which runs the replica, at tick 60; it is not restarted"),
    "service-coordinator-kill-before-commit": dict(
        kind="service", file="service-coordinator-kill-before-commit.json", workers=["n2"], slots=2, replicas=1,
        lock=True, durable_fsync=True, heartbeat_timeout=4,
        time_mapping="none: event-driven. The 5 s commit window of the model stands in for SQLite's write lock, "
                     "which the harness holds while the replica is dispatched",
        fault_text="CM13-04: the service is submitted with no worker connected; SQLite's write lock is held on "
                   "state.db; worker n2 joins and the replica starts while its running row waits on the lock; "
                   "SIGKILL of the coordinator (--durable-fsync) before that row commits; the lock is released; "
                   "the coordinator starts again on its state directory and port"),
    "service-coordinator-kill-after-commit": dict(
        kind="service", file="service-coordinator-kill-after-commit.json", workers=["n2"], slots=2, replicas=1,
        durable_fsync=True, expect_committed=True,
        faults=[(80, "kill-coordinator", None), (90, "restart-coordinator", None)], horizon=400,
        fault_text="the CM13-04 control: SIGKILL of the coordinator (--durable-fsync) at tick 80, after the "
                   "replica's running row has committed (checked in a copy of state.db), and a restart on its "
                   "state directory and port at tick 90"),
}

# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------

def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()

def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port

def now_iso():
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="milliseconds")

def git(*args, cwd=HERE):
    try:
        return subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True,
                              check=True).stdout.strip()
    except Exception:
        return None

def harness_revision():
    rev = git("rev-parse", "HEAD") or "unknown"
    dirty = git("status", "--porcelain", "--", ".")
    return rev + ("+dirty" if dirty else "")

def tcp_open(host, port, timeout=0.5):
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False

# ---------------------------------------------------------------------------
# The process table: /proc on Linux, ps elsewhere
# ---------------------------------------------------------------------------

def proc_table():
    """{pid: (ppid, state, command)} for every process."""
    table = {}
    if os.path.isdir("/proc/self"):
        for d in os.listdir("/proc"):
            if not d.isdigit():
                continue
            try:
                with open(f"/proc/{d}/stat") as f:
                    stat = f.read()
                rest = stat[stat.rindex(")") + 2:].split()
                with open(f"/proc/{d}/cmdline", "rb") as f:
                    cmd = f.read().replace(b"\0", b" ").decode(errors="replace").strip()
                table[int(d)] = (int(rest[1]), rest[0], cmd)
            except (OSError, ValueError):
                pass
        return table
    out = subprocess.run(["ps", "-axo", "pid=,ppid=,stat=,command="], capture_output=True,
                         text=True).stdout
    for line in out.splitlines():
        parts = line.split(None, 3)
        if len(parts) >= 3 and parts[0].isdigit():
            table[int(parts[0])] = (int(parts[1]), parts[2], parts[3] if len(parts) > 3 else "")
    return table

def alive_in(table, pid):
    e = table.get(pid)
    return e is not None and not e[1].startswith("Z")

def alive(pid):
    return alive_in(proc_table(), pid)

def kill_ours(pids, marker_dir, log):
    """SIGKILL each live pid (and its process group if it leads one) whose command names our markers."""
    table = proc_table()
    killed = 0
    for pid in pids:
        if not alive_in(table, pid) or marker_dir not in table[pid][2]:
            continue
        try:
            if os.getpgid(pid) == pid:
                os.killpg(pid, signal.SIGKILL)
            else:
                os.kill(pid, signal.SIGKILL)
            killed += 1
            log(f"killed leftover pid {pid}")
        except OSError:
            pass
    return killed

# ---------------------------------------------------------------------------
# A run: processes, cmesh client calls and the bundle
# ---------------------------------------------------------------------------

class Run:
    def __init__(self, cfg, bundle):
        self.cfg = cfg
        self.bundle = bundle
        self.work = os.path.join(bundle, "work")
        self.markers = os.path.join(bundle, "markers")
        os.makedirs(self.work)
        os.makedirs(self.markers)
        self.port = free_port()
        self.addr = f"127.0.0.1:{self.port}"
        self.coord = None
        self.coord_starts = 0
        self.workers = {}
        self.epochs = []
        self.creds = None
        self.cmdlog = open(os.path.join(bundle, "commands.log"), "w")
        self.eventlog = open(os.path.join(bundle, "events.log"), "w")
        self.t0 = time.monotonic()
        self.secrets = []

    # -- logging --------------------------------------------------------------
    def redact(self, text):
        for s in self.secrets:
            text = text.replace(s, "<redacted>")
        return text

    def log(self, msg):
        line = f"{time.monotonic() - self.t0:9.3f} {msg}"
        self.eventlog.write(self.redact(line) + "\n")
        self.eventlog.flush()

    # -- processes ------------------------------------------------------------
    def start_coordinator(self):
        args = [self.cfg["bin"], "coordinator", "--listen", self.addr,
                "--state-dir", os.path.join(self.work, "c")]
        if self.cfg["durable_fsync"]:
            args.append("--durable-fsync")
        if self.cfg.get("heartbeat_timeout"):
            args += ["--heartbeat-timeout", str(self.cfg["heartbeat_timeout"])]
        logf = open(os.path.join(self.work, "coordinator.log"), "a")
        self.coord = subprocess.Popen(args, stdout=logf, stderr=subprocess.STDOUT,
                                      start_new_session=True)
        self.coord_starts += 1
        self.log(f"coordinator start #{self.coord_starts} pid {self.coord.pid}: {' '.join(args[1:])}")
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            text = open(os.path.join(self.work, "coordinator.log"), errors="replace").read()
            found = re.findall(r"listening on \S+ \(TLS, epoch (\d+)", text)
            if len(found) >= self.coord_starts:
                self.epochs.append(int(found[-1]))
                if self.creds is None:
                    fp = re.search(r"sha256:[0-9a-f]{64}", text).group(0)
                    wt = re.search(r"worker token:\s+(\S+)", text).group(1)
                    at = re.search(r"admin token:\s+(\S+)", text).group(1)
                    self.creds = dict(fingerprint=fp, worker=wt, admin=at)
                    self.secrets += [wt, at]
                return
            if self.coord.poll() is not None:
                raise RuntimeError("coordinator exited during start")
            time.sleep(0.05)
        raise RuntimeError("coordinator did not start in 30 s")

    def start_worker(self, name, addr=None, slots=None):
        slots = slots or self.cfg["slots"]
        args = [self.cfg["bin"], "worker", "-c", addr or self.addr, "-f", self.creds["fingerprint"],
                "-t", self.creds["worker"], "--slots", str(slots), "--name", name,
                "--state-dir", os.path.join(self.work, f"w-{name}"), "--gpus", "none"]
        logf = open(os.path.join(self.work, f"worker-{name}.log"), "a")
        p = subprocess.Popen(args, stdout=logf, stderr=subprocess.STDOUT, start_new_session=True)
        self.workers[name] = p
        self.log(f"worker {name} start pid {p.pid} slots {slots} via {addr or self.addr}")
        return p

    def signal_proc(self, p, sig, what):
        try:
            os.kill(p.pid, sig)
        except OSError as e:
            self.log(f"{what}: {e}")
        if sig == signal.SIGKILL:
            p.wait()

    # -- the client -------------------------------------------------------------
    def cmesh(self, *args, timeout=60, check_json=True):
        env = dict(os.environ, CMESH_COORDINATOR=self.addr,
                   CMESH_FINGERPRINT=self.creds["fingerprint"], CMESH_ADMIN_TOKEN=self.creds["admin"])
        t = time.monotonic()
        try:
            r = subprocess.run([self.cfg["bin"], *args], env=env, capture_output=True, text=True,
                               timeout=timeout)
            rc, out, err = r.returncode, r.stdout, r.stderr
        except subprocess.TimeoutExpired as e:
            rc, out, err = None, e.stdout or "", "timeout"
            out = out if isinstance(out, str) else out.decode(errors="replace")
        rec = dict(t=round(t - self.t0, 3), ms=int((time.monotonic() - t) * 1000), argv=["cmesh", *args],
                   exit=rc, stdout=out[-4000:], stderr=(err or "")[-1000:])
        self.cmdlog.write(self.redact(json.dumps(rec)) + "\n")
        self.cmdlog.flush()
        doc = None
        if check_json and out.strip():
            try:
                doc = json.loads(out)
            except ValueError:
                doc = None
        return rc, doc

    def workers_joined(self):
        rc, doc = self.cmesh("status", "--json")
        if doc and doc.get("kind") == "status":
            return sorted((w["id"], w["name"]) for w in doc["workers"])
        return None

    def wait_joined(self, n, limit=30):
        deadline = time.monotonic() + limit
        while time.monotonic() < deadline:
            j = self.workers_joined()
            if j is not None and len(j) >= n:
                return j
            time.sleep(0.05)
        raise RuntimeError(f"only {self.workers_joined()} joined, wanted {n}")

    def job(self, jid):
        rc, doc = self.cmesh("job", "--json", str(jid))
        return doc if doc and doc.get("kind") == "job" else None

    def services(self):
        rc, doc = self.cmesh("service", "list", "--json")
        return doc["services"] if doc and doc.get("kind") == "services" else None

    # -- state copies -------------------------------------------------------------
    def copy_state(self, label):
        """Copy the coordinator's state directory, minus its private key and credentials."""
        src = os.path.join(self.work, "c")
        dst = os.path.join(self.bundle, f"state-{label}")
        shutil.copytree(src, dst, ignore=shutil.ignore_patterns(
            "coordinator-key.pem", "credentials.json", "artifacts"))
        self.log(f"copied state to {os.path.basename(dst)}")
        return dst

    def stop_all(self):
        for name, p in self.workers.items():
            if p.poll() is None:
                try:
                    os.kill(p.pid, signal.SIGCONT)
                    os.kill(p.pid, signal.SIGTERM)
                except OSError:
                    pass
        for p in self.workers.values():
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
        if self.coord and self.coord.poll() is None:
            self.coord.terminate()
            try:
                self.coord.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.coord.kill()
                self.coord.wait()

    def finish_bundle(self):
        # Logs (tokens redacted) go next to the observation; worker workspaces and caches are dropped.
        for f in os.listdir(self.work):
            p = os.path.join(self.work, f)
            if f.endswith(".log"):
                with open(p, errors="replace") as src, open(os.path.join(self.bundle, f), "w") as dst:
                    dst.write(self.redact(src.read()))
        shutil.rmtree(self.work, ignore_errors=True)
        self.cmdlog.close()
        self.eventlog.close()

# ---------------------------------------------------------------------------
# Marker monitor: which task/replica processes exist and when they were alive
# ---------------------------------------------------------------------------

class Monitor(threading.Thread):
    """Samples marker files and the process table every 100 ms."""

    def __init__(self, run, kind):
        super().__init__(daemon=True)
        self.run_, self.kind = run, kind
        self.procs = {}  # pid -> dict(index, attempt, ppid, created, first, last)
        self.stop_ev = threading.Event()
        self.lock = threading.Lock()

    def read_markers(self):
        m = self.run_.markers
        if self.kind == "batch":
            for f in os.listdir(m):
                mt = re.fullmatch(r"pid-(\d+)-(\d+)-(\d+)", f)
                if not mt or int(mt.group(3)) in self.procs:
                    continue
                try:
                    pid, ppid = map(int, open(os.path.join(m, f)).read().split()[:2])
                except (OSError, ValueError):
                    continue
                self.procs[pid] = dict(index=int(mt.group(1)), attempt=int(mt.group(2)), ppid=ppid,
                                       created=os.stat(os.path.join(m, f)).st_mtime,
                                       first=None, last=None)
        else:
            try:
                lines = open(os.path.join(m, "starts")).read().splitlines()
            except OSError:
                return
            for n, line in enumerate(lines):
                try:
                    pid, ppid = map(int, line.split()[:2])
                except ValueError:
                    continue
                if pid not in self.procs:
                    self.procs[pid] = dict(start=n + 1, ppid=ppid, created=time.time(),
                                           first=None, last=None)

    def sample(self):
        with self.lock:
            self.read_markers()
            table = proc_table()
            t = time.monotonic() - self.run_.t0
            for pid, r in self.procs.items():
                if alive_in(table, pid):
                    r["first"] = r["first"] if r["first"] is not None else t
                    r["last"] = t
            return table

    def run(self):
        while not self.stop_ev.is_set():
            try:
                self.sample()
            except Exception:
                pass
            self.stop_ev.wait(0.1)

    def snapshot(self):
        with self.lock:
            return {p: dict(r) for p, r in self.procs.items()}

    def finish(self):
        self.stop_ev.set()
        self.join()
        self.sample()
        return self.snapshot()

# ---------------------------------------------------------------------------
# The TCP relay used for stale-partition: stops forwarding without closing sockets
# ---------------------------------------------------------------------------

class Relay:
    def __init__(self, upstream_port):
        self.up = upstream_port
        self.open = threading.Event()
        self.open.set()
        self.srv = socket.socket()
        self.srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.srv.bind(("127.0.0.1", 0))
        self.srv.listen(16)
        self.port = self.srv.getsockname()[1]
        self.closed = False
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self):
        while not self.closed:
            try:
                c, _ = self.srv.accept()
            except OSError:
                return
            threading.Thread(target=self.connect, args=(c,), daemon=True).start()

    def connect(self, c):
        self.open.wait()
        try:
            u = socket.create_connection(("127.0.0.1", self.up))
        except OSError:
            c.close()
            return
        for a, b in ((c, u), (u, c)):
            threading.Thread(target=self.pump, args=(a, b), daemon=True).start()

    def pump(self, a, b):
        try:
            while True:
                data = a.recv(65536)
                if not data:
                    break
                self.open.wait()
                b.sendall(data)
        except OSError:
            pass
        for s in (a, b):
            try:
                s.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def set(self, is_open):
        (self.open.set if is_open else self.open.clear)()

    def close(self):
        self.closed = True
        self.open.set()
        self.srv.close()

# ---------------------------------------------------------------------------
# Batch scenarios
# ---------------------------------------------------------------------------

def task_command(markers, lo, hi):
    span = hi - lo + 1
    return (f"echo $$ $PPID > {markers}/pid-{{i}}-$CMESH_ATTEMPT-$$; "
            f"T=$(( ({lo} + ({{i}} * 7) % {span}) * 250 )); "
            f"sleep $((T / 1000)).$(printf %03d $((T % 1000))); "
            f"echo {{i}} $CMESH_ATTEMPT > out.txt")

def outcome_of(jid, tasks):
    letter = dict(pending="P", running="R", succeeded="S", failed="F", cancelled="C")
    return f"{jid}:" + "".join(letter.get(t["status"], "?") for t in sorted(tasks, key=lambda t: t["slot"]))

def db_tasks(state_dir, jid):
    c = sqlite3.connect(os.path.join(state_dir, "state.db"))
    rows = c.execute("select slot, status, attempts, losses, last_json from tasks where job_id=? "
                     "order by slot", (jid,)).fetchall()
    c.close()
    return [dict(slot=s, status=st, attempts=a, losses=l, last=json.loads(lj) if lj else None)
            for s, st, a, l, lj in rows]

def run_batch(run, s):
    cfg = run.cfg
    relay = None
    run.start_coordinator()
    if s["relayed"]:
        relay = Relay(run.port)
    for n, w in enumerate(s["workers"]):
        run.start_worker(w, addr=f"127.0.0.1:{relay.port}" if w in s["relayed"] else None)
        run.wait_joined(n + 1)
    join_order = [name for _, name in run.workers_joined()]
    if join_order != s["workers"]:
        raise RuntimeError(f"workers joined out of order: {join_order}")

    run.t0 = time.monotonic()
    at = lambda tick: run.t0 + tick * TICK
    mon = Monitor(run, "batch")
    mon.start()
    sleep_until(at(s["submit_at"]))
    rc, doc = run.cmesh("submit", "--json", "-r", f"1:{s['tasks']}", "-n", s["file"][:-5],
                        "--collect", "out.txt", "--attempts", str(MAX_ATTEMPTS), "--",
                        task_command(run.markers, *s["task_ticks"]))
    if rc != 0 or not doc or doc.get("kind") != "submitted":
        raise RuntimeError(f"submit failed: {rc} {doc}")
    jid = doc["job_id"]
    submitted = time.monotonic() - run.t0

    faults, inconclusive = [], []
    cancel_acked = None
    killed_worker_pids, orphans = set(), set()
    before_crash = None
    restarts = 0
    for tick, kind, target in s["faults"]:
        sleep_until(at(tick))
        late_ms = int((time.monotonic() - at(tick)) * 1000)
        snap = mon.snapshot()
        table = proc_table()
        running_now = [p for p, r in snap.items() if alive_in(table, p)]
        rec = dict(tick=tick, fault=kind, target=target, late_ms=late_ms,
                   task_processes_alive=len(running_now))
        if kind == "cancel":
            if not running_now:
                inconclusive.append(f"no task process was running at the cancel (tick {tick})")
            rc, _ = run.cmesh("cancel", "--json", str(jid))
            cancel_acked = time.time()
            rec["exit"] = rc
        elif kind == "kill-worker":
            p = run.workers.pop(target)
            on_it = [q for q in running_now if snap[q]["ppid"] == p.pid]
            rec["task_processes_on_worker"] = len(on_it)
            if not on_it and s["file"] != "cancel-then-worker-kill.json":
                inconclusive.append(f"worker {target} ran no task process at its kill (tick {tick})")
            killed_worker_pids.add(p.pid)
            run.signal_proc(p, signal.SIGKILL, f"kill {target}")
            time.sleep(0.5)
            mon.sample()
            table = proc_table()
            for q, r in mon.snapshot().items():
                if r["ppid"] in killed_worker_pids and alive_in(table, q):
                    orphans.add(q)
        elif kind == "restart-worker":
            run.start_worker(target)
        elif kind in ("stop-worker", "continue-worker"):
            p = run.workers[target]
            if kind == "stop-worker":
                on_it = [q for q in running_now if snap[q]["ppid"] == p.pid]
                rec["task_processes_on_worker"] = len(on_it)
                if not on_it:
                    inconclusive.append(f"worker {target} ran no task process when stopped")
            run.signal_proc(p, signal.SIGSTOP if kind == "stop-worker" else signal.SIGCONT, kind)
        elif kind == "kill-coordinator":
            before_crash = run.job(jid)
            if before_crash and before_crash["job"]["finished"]:
                inconclusive.append("the job had finished before the coordinator was killed")
            run.signal_proc(run.coord, signal.SIGKILL, "kill coordinator")
            run.copy_state("after-kill")
        elif kind == "restart-coordinator":
            run.start_coordinator()
            restarts += 1
        elif kind in ("partition", "heal"):
            if kind == "partition":
                on_it = [q for q in running_now
                         if snap[q]["ppid"] == run.workers[target].pid]
                rec["task_processes_on_worker"] = len(on_it)
                if not on_it:
                    inconclusive.append(f"worker {target} ran no task process at the partition")
            relay.set(kind == "heal")
        if late_ms > 1000:
            inconclusive.append(f"{kind} at tick {tick} was {late_ms} ms late")
        faults.append(rec)
        run.log(f"fault {json.dumps(rec)}")

    # The end: the job finished, 5 s after the last fault, and no task process alive; or the horizon.
    last = max([f[0] for f in s["faults"]] or [0])
    settle, horizon = at(last) + 5, at(s["horizon"])
    final = None
    while True:
        view = run.job(jid)
        busy = any(alive_in(proc_table(), p) for p in mon.snapshot())
        if view:
            final = view
            if view["job"]["finished"] and time.monotonic() >= settle and not busy:
                break
        if time.monotonic() >= horizon:
            inconclusive.append("the horizon passed before the job finished and settled")
            break
        time.sleep(0.25)
    ended = time.monotonic() - run.t0
    runs = mon.finish()
    wait_rc, wait_doc = run.cmesh("wait", "--json", str(jid), timeout=30)
    fetched = os.path.join(run.bundle, "fetched")
    fetch_rc, _ = run.cmesh("fetch", "-o", fetched, str(jid), check_json=False)
    leftovers = kill_ours(list(runs), run.markers, run.log)
    run.stop_all()
    if relay:
        relay.close()
    state = run.copy_state("final")
    stored = db_tasks(state, jid)

    tasks = final["tasks"] if final else []
    props, notes = {}, []
    by_slot = {t["slot"]: t for t in stored}
    # i3 (proxy): each finished task's recorded result carries the highest attempt number of its processes.
    # Only tasks with a stored result exercise it: a task failed by its 5th lost worker has none.
    fin = [t for t in tasks if t["status"] in ("succeeded", "failed")
           and (by_slot.get(t["slot"]) or {}).get("last")]
    if fin:
        ok = True
        for t in fin:
            rec = by_slot[t["slot"]]["last"]
            seen = [r["attempt"] for r in runs.values() if r["index"] == t["index"]]
            ok = ok and bool(seen) and rec["attempt"] == max(seen)
        props["i3-fenced-results"] = "pass" if ok else "fail"
        notes.append("i3 is a proxy: each finished task's result in the copied state database carries the "
                     "highest CMESH_ATTEMPT any of its processes ran under; two assignments with one number "
                     "(after a coordinator restart) cannot be told apart")
    leases = [t["last"]["lease"] for t in stored if t["last"]]
    if leases:
        props["i4-unique-leases"] = "pass" if len(set(leases)) == len(leases) else "fail"
        notes.append("i4 is partial: only the leases of the stored results are visible")
    props["i6-bounded-counters"] = "pass" if all(
        t["attempts"] <= MAX_ATTEMPTS and t["losses"] <= MAX_LOSSES for t in stored) and stored else "fail"
    notes.append("i6 reads attempts and losses from the copied state database (attempts <= 3, losses <= 5)")
    if cancel_acked is not None:
        after = [p for p, r in runs.items() if r["created"] > cancel_acked]
        props["i7-no-requeue-after-cancel"] = "pass" if not after else "fail"
    else:
        props["i7-no-requeue-after-cancel"] = "not_exercised"
    if not fin and any(t["status"] in ("succeeded", "failed") for t in tasks):
        props["i3-fenced-results"] = "not_exercised"
    succ = [t for t in tasks if t["status"] == "succeeded"]
    if not succ:
        props["h2-published-matches-record"] = "not_exercised"
    else:
        ok = fetch_rc == 0
        for t in succ:
            rec = (by_slot.get(t["slot"]) or {}).get("last") or {}
            try:
                got = open(os.path.join(fetched, str(t["index"]), "out.txt")).read().strip()
            except OSError:
                got = None
            ok = ok and got == f"{t['index']} {rec.get('attempt')}"
        props["h2-published-matches-record"] = "pass" if ok else "fail"
    if restarts:
        job_kept = bool(final) and final["job"]["id"] == jid and final["job"]["total"] == s["tasks"]
        rise = all(b > a for a, b in zip(run.epochs, run.epochs[1:]))
        kept = True
        if before_crash and before_crash["job"]["durable"]:
            fs = {t["slot"]: t["status"] for t in tasks}
            kept = all(fs.get(t["slot"]) == t["status"] for t in before_crash["tasks"])
        props["h3-acknowledged-survives-restart"] = "pass" if job_kept and rise and kept else "fail"
    else:
        props["h3-acknowledged-survives-restart"] = "not_exercised"
    props["h4-no-orphans"] = ("not_exercised" if not killed_worker_pids
                              else "pass" if not orphans else "fail")

    started = len(runs)
    indices = {r["index"] for r in runs.values()}
    overlapping = 0
    for i in indices:
        spans = [(r["first"], r["last"]) for r in runs.values()
                 if r["index"] == i and r["first"] is not None]
        if any(a[0] < b[1] and b[0] < a[1] for n, a in enumerate(spans) for b in spans[n + 1:]):
            overlapping += 1
    meas = dict(runs_started=started, tasks_run=len(indices), reruns=started - len(indices),
                overlapping_tasks=overlapping, orphaned_runs=len(orphans), restarts=restarts)

    state_word = final["job"]["state"] if final else None
    wait_expected = WAIT_EXIT_BY_STATE.get(state_word)
    props["exit-code"], wait_code = exit_code_verdict(state_word, wait_rc)
    if wait_code is not None:
        meas["wait_exit_code"] = wait_code
    volatile = dict(
        join_order=join_order, job=jid, epochs=run.epochs, durable=final["job"]["durable"] if final else None,
        finished=final["job"]["finished"] if final else None, state=state_word,
        submitted_s_after_tick0=round(submitted, 3), ended_s_after_tick0=round(ended, 3), faults=faults,
        wait=dict(exit=wait_rc, expected_by_json_output_md=wait_expected, matches=wait_rc == wait_expected,
                  kind=(wait_doc or {}).get("kind")),
        fetch_exit=fetch_rc, leftover_task_processes_killed=leftovers,
        stored_tasks=[dict(slot=t["slot"], status=t["status"], attempts=t["attempts"], losses=t["losses"],
                           attempt=(t["last"] or {}).get("attempt"), lease=(t["last"] or {}).get("lease"))
                      for t in stored],
        task_runs=[dict(index=r["index"], attempt=r["attempt"], pid=p, ppid=r["ppid"],
                        seen_s=[r["first"], r["last"]]) for p, r in sorted(runs.items())],
        notes=notes)
    injected = [f"workload: {s['tasks']} tasks of {s['task_ticks'][0]}-{s['task_ticks'][1]} ticks submitted "
                f"at tick {s['submit_at']} to {len(s['workers'])} worker processes of {s['slots']} slots"]
    injected += [describe_fault(t, k, x) for t, k, x in s["faults"]]
    if s["durable_fsync"]:
        injected.append("the coordinator runs with --durable-fsync (the model's sync full)")
    return dict(outcome=outcome_of(jid, tasks) if tasks else None, properties=props, measurements=meas,
                volatile=volatile, injected=injected, inconclusive=inconclusive)

def describe_fault(tick, kind, target):
    return {
        "cancel": f"cmesh cancel of the job at tick {tick}",
        "kill-worker": f"SIGKILL of cmesh worker process {target} at tick {tick}",
        "restart-worker": f"cmesh worker {target} started again on its name and state directory at tick {tick}",
        "stop-worker": f"SIGSTOP of cmesh worker process {target} at tick {tick}",
        "continue-worker": f"SIGCONT of cmesh worker process {target} at tick {tick}",
        "kill-coordinator": f"SIGKILL of the cmesh coordinator process at tick {tick}",
        "restart-coordinator": f"cmesh coordinator started again on its state directory and port at tick {tick}",
        "partition": f"a TCP relay in front of {target} stops forwarding, closing no socket, at tick {tick}",
        "heal": f"the relay in front of {target} forwards again at tick {tick}",
    }[kind]

def sleep_until(t):
    d = t - time.monotonic()
    if d > 0:
        time.sleep(d)

# ---------------------------------------------------------------------------
# Service scenarios
# ---------------------------------------------------------------------------

def replica_command(markers):
    os.makedirs(os.path.join(markers, "www"), exist_ok=True)
    # The replica records its pid and its worker's pid, then serves on the port the worker gave it.
    # The markers path in its command line lets the harness recognise it in the process table.
    return (f"echo $$ $PPID >> {markers}/starts; "
            f"exec python3 -m http.server {{port}} --bind 127.0.0.1 --directory {markers}/www")

def service_view(run, jid):
    svcs = run.services() or []
    for sv in svcs:
        if sv["id"] == jid:
            return sv
    return None

def wait_for(pred, limit, step=0.25):
    deadline = time.monotonic() + limit
    while time.monotonic() < deadline:
        v = pred()
        if v:
            return v
        time.sleep(step)
    return None

def starts_count(run):
    try:
        return len(open(os.path.join(run.markers, "starts")).read().splitlines())
    except OSError:
        return 0

def replica_pids(run, jid, procs):
    """{slot: (pid or None, task view)} for the replicas the coordinator lists, matched by port."""
    view = run.job(jid)
    table = proc_table()
    out = {}
    for t in (view or {}).get("tasks", []):
        pid = None
        if t.get("endpoint"):
            port = t["endpoint"].rsplit(":", 1)[1]
            for p in procs:
                if alive_in(table, p) and re.search(rf"http\.server {port}( |$)", table[p][2]):
                    pid = p
        out[t["slot"]] = (pid, t)
    return out

def stored_rows(state_dir, jid):
    try:
        rows = db_tasks(state_dir, jid)
    except sqlite3.Error as e:
        return f"unreadable: {e}"
    return [dict(slot=t["slot"], status=t["status"], attempts=t["attempts"], losses=t["losses"])
            for t in rows] or "no task row for the replica: nothing about it is committed (it reads as pending)"

def run_service(run, s):
    inconclusive, facts, faults = [], {}, []
    replicas = s["replicas"]
    run.start_coordinator()
    mon = Monitor(run, "service")
    svc_args = ["service", "run", "--json", "-n", s["file"][:-5], "-r", str(replicas), "--port",
                "--health", "tcp", "--health-interval", "1", "--", replica_command(run.markers)]
    killed_worker_pids, orphans_at_kill = set(), set()
    restarts = 0

    if not s.get("lock"):
        for n, w in enumerate(s["workers"]):
            run.start_worker(w)
            run.wait_joined(n + 1)
        join_order = [name for _, name in run.workers_joined()]
        if join_order != s["workers"]:
            raise RuntimeError(f"workers joined out of order: {join_order}")
        facts["join_order"] = join_order
        run.t0 = time.monotonic()
        at = lambda tick: run.t0 + tick * TICK
        mon.start()
        sleep_until(at(5))
        rc, doc = run.cmesh(*svc_args)
        jid = doc["job_id"]
        for tick, kind, target in s["faults"]:
            sleep_until(at(tick))
            late_ms = int((time.monotonic() - at(tick)) * 1000)
            rec = dict(tick=tick, fault=kind, target=target, late_ms=late_ms)
            view = replica_pids(run, jid, mon.snapshot())
            rec["replicas"] = {sl: dict(pid=p, worker=t["worker"], replica=t["replica"], endpoint=t["endpoint"])
                               for sl, (p, t) in view.items()}
            if kind == "exit":
                pid, t = view.get(target, (None, {}))
                if pid is None or t.get("replica") != "ready":
                    inconclusive.append(f"replica slot {target} was not ready with a live process at tick {tick}")
                else:
                    run.log(f"kill -9 replica slot {target} pid {pid}")
                    os.kill(pid, signal.SIGKILL)
            elif kind == "kill-worker":
                on = {t["worker"] for _, (p, t) in view.items()}
                if target not in on:
                    inconclusive.append(f"no replica ran on {target} at tick {tick} (on: {sorted(on)})")
                p = run.workers.pop(target)
                killed_worker_pids.add(p.pid)
                run.signal_proc(p, signal.SIGKILL, f"kill {target}")
                time.sleep(0.5)
                mon.sample()
                table = proc_table()
                orphans_at_kill |= {q for q, r in mon.snapshot().items()
                                    if r["ppid"] == p.pid and alive_in(table, q)}
            elif kind == "kill-coordinator":
                pre = run.copy_state("before-kill")
                rows = stored_rows(pre, jid)
                facts["stored_before_kill"] = rows
                if s.get("expect_committed") and not (
                        isinstance(rows, list) and all(r["status"] == "running" for r in rows)):
                    inconclusive.append("the replica's running row was not committed before the kill")
                run.signal_proc(run.coord, signal.SIGKILL, "kill coordinator")
                facts["stored_after_kill"] = stored_rows(run.copy_state("after-kill"), jid)
            elif kind == "restart-coordinator":
                run.start_coordinator()
                restarts += 1
            if late_ms > 1000:
                inconclusive.append(f"{kind} at tick {tick} was {late_ms} ms late")
            faults.append(rec)
            run.log(f"fault {json.dumps(rec)}")
        horizon = at(s["horizon"])
    else:
        # CM13-04 with the technique of scripts/repro-cm13-04.sh: the service is submitted with no worker, so it
        # stays pending; SQLite's write lock is taken; the worker joins and the replica's dispatch write waits on
        # the lock; the coordinator is killed before that write commits.
        run.t0 = time.monotonic()
        mon.start()
        rc, doc = run.cmesh(*svc_args)
        jid = doc["job_id"]
        db = os.path.join(run.work, "c", "state.db")
        locker = subprocess.Popen([sys.executable, "-I", "-c", LOCKER, db, run.markers],
                                  start_new_session=True)
        run.log(f"sqlite locker pid {locker.pid}")
        open(os.path.join(run.markers, "lock.go"), "w").close()
        if not wait_for(lambda: os.path.exists(os.path.join(run.markers, "locked")), 5, 0.02):
            raise RuntimeError("the SQLite write lock was not taken")
        run.log("write lock held")
        faults.append(dict(fault="write-lock", s_after_t0=round(time.monotonic() - run.t0, 3)))
        run.start_worker(s["workers"][0])
        under_lock = wait_for(lambda: starts_count(run) >= 1, 15, 0.05)
        facts["replica_started_under_lock"] = bool(under_lock)
        if not under_lock:
            inconclusive.append("no replica started while the write lock was held")
        pre = run.copy_state("before-kill")
        rows = stored_rows(pre, jid)
        facts["stored_before_kill"] = rows
        if isinstance(rows, list) and any(r["status"] == "running" for r in rows):
            inconclusive.append("the running row was already committed before the kill")
        run.signal_proc(run.coord, signal.SIGKILL, "kill coordinator")
        faults.append(dict(fault="kill-coordinator", s_after_t0=round(time.monotonic() - run.t0, 3)))
        open(os.path.join(run.markers, "release"), "w").close()
        try:
            locker.wait(timeout=10)
        except subprocess.TimeoutExpired:
            locker.kill()
        facts["stored_after_kill"] = stored_rows(run.copy_state("after-kill"), jid)
        run.start_coordinator()
        restarts += 1
        faults.append(dict(fault="restart-coordinator", s_after_t0=round(time.monotonic() - run.t0, 3)))
        horizon = time.monotonic() + 60

    # Quiescence, as the model judges s3: the coordinator up and every replica running and ready, with no new
    # start for 3 s; or the horizon.
    stable_since, last_starts = None, -1
    while True:
        sv = service_view(run, jid) or {}
        n = starts_count(run)
        if sv.get("ready", 0) >= replicas and n == last_starts:
            stable_since = stable_since or time.monotonic()
            if time.monotonic() - stable_since >= 3:
                break
        else:
            stable_since = None
        last_starts = n
        if time.monotonic() >= horizon:
            inconclusive.append("the horizon passed before every replica was ready again")
            break
        time.sleep(0.25)

    mon.sample()
    sv = service_view(run, jid) or {}
    view = run.job(jid)
    procs = mon.snapshot()
    table = proc_table()
    starts = starts_count(run)
    svc_restarts = sv.get("restarts")
    current = {p for p, _ in replica_pids(run, jid, procs).values() if p}
    live = [p for p in procs if alive_in(table, p)]
    orphaned = [p for p in live if p not in current]
    orphan_info = []
    for p in orphaned:
        m = re.search(r"http\.server (\d+)", table[p][2])
        port = int(m.group(1)) if m else None
        orphan_info.append(dict(pid=p, ppid=procs[p]["ppid"], port=port,
                                serving=tcp_open("127.0.0.1", port) if port else None,
                                worker_alive=procs[p]["ppid"] in {w.pid for w in run.workers.values()}))
    endpoints = sv.get("endpoints") or []
    started_slots = replicas  # every replica slot started at least once when the run is quiescent
    props = {}
    if svc_restarts is None:
        props["s3-restart-accounting"] = "not_observable"
    else:
        props["s3-restart-accounting"] = "pass" if svc_restarts == starts - started_slots else "fail"
    props["h4-no-orphans"] = ("not_exercised" if not killed_worker_pids
                              else "pass" if not orphans_at_kill and not orphaned else "fail")
    if restarts:
        rise = all(b > a for a, b in zip(run.epochs, run.epochs[1:]))
        props["h3-acknowledged-survives-restart"] = "pass" if sv.get("id") == jid and rise else "fail"
    else:
        props["h3-acknowledged-survives-restart"] = "not_exercised"
    meas = {"replica_starts": starts, "restarts": restarts, "orphaned_runs": len(orphaned)}
    if svc_restarts is not None:
        meas["service_restarts"] = svc_restarts
    tasks = (view or {}).get("tasks") or []
    stop_rc, _ = run.cmesh("service", "stop", "--json", str(jid))
    time.sleep(1)
    leftovers = kill_ours(list(procs), run.markers, run.log)
    run.stop_all()
    facts.update(
        job=jid, epochs=run.epochs, faults=faults, service=sv, endpoints=endpoints,
        replica_view=[dict(slot=t["slot"], status=t["status"], attempts=t["attempts"], replica=t["replica"],
                           endpoint=t["endpoint"], worker=t["worker"]) for t in tasks],
        replica_processes=[dict(pid=p, start=r["start"], ppid=r["ppid"], seen_s=[r["first"], r["last"]])
                           for p, r in sorted(procs.items(), key=lambda x: x[1]["start"])],
        orphaned=orphan_info,
        reading=dict(starts=starts, restarts=svc_restarts, replicas=replicas,
                     expected_restarts_by_docs=starts - started_slots),
        service_stop_exit=stop_rc, stored_final=stored_rows(run.copy_state("final"), jid),
        leftover_replica_processes_killed=leftovers)
    injected = [f"a service of {replicas} replica(s) (python3 -m http.server on a --port, --health tcp) on "
                f"{len(s['workers'])} cmesh worker process(es) of {s['slots']} slots"]
    injected += [s["fault_text"]]
    return dict(outcome=outcome_of(jid, tasks) if tasks else None, properties=props, measurements=meas,
                volatile=facts, injected=injected, inconclusive=inconclusive)

LOCKER = r"""
import sqlite3, sys, os, time
db, m = sys.argv[1:]
while not os.path.exists(m + "/lock.go"): time.sleep(0.01)
c = sqlite3.connect(db, timeout=30, isolation_level=None)
c.execute("BEGIN EXCLUSIVE"); open(m + "/locked", "w").close()
while not os.path.exists(m + "/release"): time.sleep(0.02)
c.execute("ROLLBACK")
"""

# ---------------------------------------------------------------------------
# Observation files
# ---------------------------------------------------------------------------

def scenario_hash(name, chronos_dir):
    path = os.path.join(chronos_dir, SCENARIOS[name]["file"])
    if os.path.isfile(path):
        return sha256_file(path), path
    return "pending", path

WAIT_EXIT_BY_STATE = {"succeeded": 0, "failed": 2, "cancelled": 2}  # json-output.md, `cmesh wait --json`

def exit_code_verdict(state, rc):
    """Chronos `exit-code`: did `cmesh wait --json` exit with the code json-output.md gives the job's final state?
    Returns (property value, wait_exit_code or None)."""
    if rc is None or state not in WAIT_EXIT_BY_STATE:
        return "not_observable", rc
    return ("pass" if rc == WAIT_EXIT_BY_STATE[state] else "fail"), rc

def ms_fields(x, key=""):
    """Chronos reads integers only, inside `volatile` too: every field in seconds (a key with an `s` unit, such as
    `seen_s` or `ended_s_after_tick0`) becomes integer milliseconds under the same key with `ms`, and any other
    non-integer number is refused."""
    if isinstance(x, dict):
        return {(re.sub(r"(^|_)s(_|$)", r"\1ms\2", k) if re.search(r"(^|_)s(_|$)", k) else k):
                ms_fields(v, k) for k, v in x.items()}
    if isinstance(x, list):
        return [ms_fields(v, key) for v in x]
    if isinstance(x, float):
        if not re.search(r"(^|_)s(_|$)", key):
            raise ValueError(f"non-integer {x} under {key}")
        return int(round(x * 1000))
    return x

def write_observation(path, name, run_no, facts, sysrev, harnessrev, scen_sha, status, host, binfo):
    s = SCENARIOS[name]
    obs = {
        "schema": "chronos-observation/1",
        "evidence_class": OBSERVED_CLASS,
        "name": f"{name}-run{run_no}-observed",
        "system": {"name": "computemesh", "revision": sysrev},
        "harness": {"name": HARNESS_NAME, "revision": harnessrev},
        "scenario": {"file": s["file"], "sha256": scen_sha},
        "time_mapping": s.get("time_mapping") or (
            "1 tick = 250 ms of wall-clock time, measured from the moment every worker is connected; "
            "ComputeMesh runs with its default timings (3 s heartbeat, 15 s eviction)"),
        "injected": facts["injected"],
        "runs": [{"run": 1, "outcome": facts["outcome"], "properties": facts["properties"],
                  "measurements": facts["measurements"]}],
        "volatile": ms_fields(dict(facts["volatile"], run_status=status, inconclusive_because=facts["inconclusive"],
                         harness_run=run_no, host=host, binary=binfo, written=now_iso())),
    }
    with open(path, "w") as f:
        json.dump(obs, f, indent=1, sort_keys=True)
        f.write("\n")

def read_buildinfo(path):
    info = {}
    for line in open(path):
        if ":" in line and not line.startswith(" "):
            k, v = line.split(":", 1)
            info[k.strip()] = v.strip()
    return info

def cmd_run(a):
    binfo = read_buildinfo(a.buildinfo)
    bsha = sha256_file(a.bin)
    if bsha != binfo.get("binary_sha256"):
        sys.exit(f"binary sha256 {bsha} differs from the buildinfo's {binfo.get('binary_sha256')}")
    sysrev = binfo["commit"]
    if not re.fullmatch(r"[0-9a-f]{40}", sysrev):
        sys.exit("the buildinfo's commit is not a 40-hex revision")
    harnessrev = harness_revision()
    host = " ".join(platform.uname()[i] for i in (0, 2, 4))
    s = dict(SCENARIOS[a.scenario])
    sdir = os.path.join(a.out, a.scenario)
    os.makedirs(sdir, exist_ok=True)
    existing = [int(m.group(1)) for d in os.listdir(sdir) for m in [re.fullmatch(r"run-(\d+)", d)] if m]
    start = max(existing, default=0) + 1
    scen_sha, scen_path = scenario_hash(a.scenario, a.chronos_scenarios)
    for run_no in range(start, start + a.runs):
        bundle = os.path.join(sdir, f"run-{run_no}")
        os.makedirs(bundle)
        cfg = dict(bin=a.bin, slots=s.get("slots", 2), durable_fsync=s.get("durable_fsync", False),
                   heartbeat_timeout=s.get("heartbeat_timeout"))
        run = Run(cfg, bundle)
        status, facts = "success", None
        print(f"[{now_iso()}] {a.scenario} run {run_no} ...", flush=True)
        try:
            facts = (run_batch if s["kind"] == "batch" else run_service)(run, s)
            if facts["inconclusive"]:
                status = "inconclusive"
        except Exception as e:
            status = "failed"
            run.log("harness failure:\n" + traceback.format_exc())
            facts = dict(outcome=None, properties={}, measurements={}, injected=["harness failed: see events.log"],
                         volatile=dict(error=repr(e)), inconclusive=[])
        finally:
            try:
                run.stop_all()
            except Exception:
                pass
            # Last resort: anything still alive whose command names this run's directory.
            for pid, (_, st, cmdline) in proc_table().items():
                if bundle in cmdline and not st.startswith("Z") and pid != os.getpid():
                    try:
                        os.kill(pid, signal.SIGKILL)
                        run.log(f"swept pid {pid}")
                    except OSError:
                        pass
            run.finish_bundle()
        with open(os.path.join(bundle, "status"), "w") as f:
            f.write(status + "\n")
            for why in facts["inconclusive"]:
                f.write(f"inconclusive: {why}\n")
        if not facts["properties"] and status == "failed":
            facts["properties"] = {}
        write_observation(os.path.join(bundle, "observation.json"), a.scenario, run_no, facts, sysrev, harnessrev,
                          scen_sha, status, host,
                          dict(target=binfo.get("target"), binary_sha256=bsha, version=binfo.get("version")))
        print(f"    {status}: outcome={facts['outcome']} props={facts['properties']} "
              f"meas={facts['measurements']} {facts['inconclusive']}", flush=True)
        time.sleep(1)
    if scen_sha == "pending":
        print(f"note: {scen_path} does not exist yet; scenario.sha256 is 'pending' until `harness.py stamp`",
              flush=True)

def cmd_stamp(a):
    """Fill in scenario.sha256 once the Chronos rc4 files exist."""
    for name in SCENARIOS:
        sha, path = scenario_hash(name, a.chronos_scenarios)
        sdir = os.path.join(a.out, name)
        if not os.path.isdir(sdir):
            continue
        for root, _, files in os.walk(sdir):
            if "observation.json" in files:
                p = os.path.join(root, "observation.json")
                obs = json.load(open(p))
                if sha != "pending" and obs["scenario"]["sha256"] != sha:
                    obs["scenario"]["sha256"] = sha
                    json.dump(obs, open(p, "w"), indent=1, sort_keys=True)
                    print(f"stamped {p}")
        if sha == "pending":
            print(f"{name}: {path} still missing")

def migrate_exit_code(obs):
    """Batch observations only: put the `wait` result already kept under volatile into runs[] as the Chronos F4
    property `exit-code` and measurement `wait_exit_code`."""
    v = obs["volatile"]
    if not isinstance(v.get("wait"), dict):
        return obs
    verdict, code = exit_code_verdict(v.get("state"), v["wait"].get("exit"))
    runs = []
    for r in obs["runs"]:
        r = dict(r, properties=dict(r["properties"], **{"exit-code": verdict}))
        if code is not None:
            r["measurements"] = dict(r["measurements"], wait_exit_code=code)
        runs.append(r)
    return dict(obs, runs=runs)

MIGRATIONS = [
    ("seconds as floats rewritten as integer milliseconds (keys *_s -> *_ms)",
     lambda o: dict(o, volatile=ms_fields(o["volatile"]))),
    ("`exit-code` and `wait_exit_code` added to runs[] from volatile.wait (Chronos F4)", migrate_exit_code),
]

def cmd_migrate(a):
    """Bring kept observation.json files up to the current format from their own contents, without re-running
    ComputeMesh. Before a file is rewritten it is kept as the first free observation.vN.json."""
    for root, _, files in os.walk(a.out):
        if "observation.json" not in files:
            continue
        p = os.path.join(root, "observation.json")
        obs = json.load(open(p))
        new, done = obs, []
        for what, step in MIGRATIONS:
            nxt = step(new)
            if nxt != new:
                done.append(what)
            new = nxt
        if not done:
            continue
        n = 0
        while os.path.exists(os.path.join(root, f"observation.v{n}.json")):
            n += 1
        keep = f"observation.v{n}.json"
        shutil.copy2(p, os.path.join(root, keep))
        prior = new["volatile"].get("converted")
        notes = prior if isinstance(prior, list) else [prior] if prior else []
        new["volatile"]["converted"] = notes + [f"{w} by harness.py migrate; the file before this is {keep}"
                                                for w in done]
        with open(p, "w") as f:
            json.dump(new, f, indent=1, sort_keys=True)
            f.write("\n")
        print(f"migrated {p} (kept {keep})")

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--bin", required=True)
    r.add_argument("--buildinfo", required=True)
    r.add_argument("--out", required=True)
    r.add_argument("--scenario", required=True, choices=sorted(SCENARIOS))
    r.add_argument("--runs", type=int, default=1)
    r.add_argument("--chronos-scenarios", default=DEFAULT_CHRONOS)
    st = sub.add_parser("stamp")
    st.add_argument("--out", required=True)
    st.add_argument("--chronos-scenarios", default=DEFAULT_CHRONOS)
    mg = sub.add_parser("migrate")
    mg.add_argument("--out", required=True)
    sub.add_parser("list")
    a = ap.parse_args()
    if a.cmd == "run":
        cmd_run(a)
    elif a.cmd == "migrate":
        cmd_migrate(a)
    elif a.cmd == "stamp":
        cmd_stamp(a)
    else:
        for n, s in SCENARIOS.items():
            print(f"{n:42} {s['kind']:8} {s['file']}")

if __name__ == "__main__":
    main()
