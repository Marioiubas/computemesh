#!/usr/bin/env python3
"""Differential harness for ComputeMesh 1.3.0-rc.9 (Chronos ADR-0062).

rc.9 runs rc.7's code; its documentation says when `restarts` may run one ahead
of the real restarts, per replica. The scenarios are rc.7's, unchanged, plus
three that stop a service in and out of that gap. The restarts property is
`s3c-restart-bound`, judged replica by replica from rc.9's documented bound.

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
  harness.py run   --bin CMESH --buildinfo FILE --tarball TGZ --sums SHA256SUMS --out DIR --scenario NAME [--runs N]
  harness.py run   --bin CMESH --local-src CHECKOUT --out DIR/_smoke --scenario NAME [--runs N]
                   (smoke only: a local cargo build, not a candidate; OUT must lie under a `_smoke` folder)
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

HELD_TIME_MAPPING = ("none: event-driven. The model's 5 s commit window stands in for SQLite's write lock, which the "
                     "harness holds on state.db (ComputeMesh's busy timeout is 5 s, so it is released well within "
                     "that); faults follow observed events, not ticks")
DEBUG_LOG = "info,computemesh=debug"  # the coordinator logs each Assign it sends, the worker each one it starts
TICK = 0.25  # seconds: one Chronos tick, as in the 1.2.1 harness
OBSERVED_CLASS = "implementation test (ComputeMesh, local host)"
HARNESS_NAME = "computemesh tests/differential-rc9"
MAX_ATTEMPTS = 3  # the job's --attempts (default)
MAX_LOSSES = 5    # failure-semantics.md: a task fails after 5 lost workers
HERE = os.path.dirname(os.path.abspath(__file__))
SCENARIO_HASHES = os.path.join(HERE, "SCENARIOS.sha256")

# ---------------------------------------------------------------------------
# Scenarios. Names match the Chronos files under rust/differential/rc9/ (the
# rc.9 pin), whose hashes SCENARIOS.sha256 lists. rc.7's scenarios, every one
# kept, plus the three service-*stop*/backoff ones (ADR-0062).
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
        held="coordinator-before-commit", durable_fsync=True, heartbeat_timeout=4,
        time_mapping=HELD_TIME_MAPPING,
        fault_text="CM13-04: the service is submitted with no worker connected; SQLite's write lock is held on "
                   "state.db; worker n2 joins and the replica is dispatched while its running row waits on the "
                   "lock (rc.5 and later hold its Assign until that row commits); 2 s later, SIGKILL of the coordinator "
                   "(--durable-fsync) before the row commits; the lock is released; the coordinator starts again "
                   "on its state directory and port"),
    "service-coordinator-kill-before-start": dict(
        kind="service", file="service-coordinator-kill-before-start.json", workers=["n2"], slots=2, replicas=1,
        held="coordinator-before-start", relayed=["n2"], durable_fsync=True,
        time_mapping=HELD_TIME_MAPPING,
        fault_text="the window rc.5 and later leave open: worker n2 connects through a TCP relay; the service is submitted "
                   "with no worker connected; SQLite's write lock is held; n2 joins and the replica is dispatched; "
                   "the relay stops forwarding (holding what it has read); the lock is released and the replica's "
                   "running row commits; once the coordinator has logged the Assign, SIGKILL of the coordinator "
                   "(--durable-fsync); the relay then drops the bytes it held (that Assign included) and closes "
                   "n2's connection, so that dispatch is never started; the relay forwards again, and the "
                   "coordinator starts again on its state directory and port"),
    "service-worker-kill-before-start": dict(
        kind="service", file="service-worker-kill-before-start.json", workers=["n2", "n3"], slots=1, replicas=1,
        held="worker-before-start", relayed=["n2"], durable_fsync=True,
        time_mapping=HELD_TIME_MAPPING,
        fault_text="the upper side of the owner's bound: workers n2 (through a TCP relay) and n3, one slot each; "
                   "SQLite's write lock is held; n2 joins and the replica is dispatched to it; n3 joins; the relay "
                   "stops forwarding; the lock is released and the running row commits; once the coordinator has "
                   "logged the Assign to n2, SIGKILL of n2 (it never read that Assign); the relay drops what it "
                   "held; n2 is not restarted"),
    "service-commit-fails": dict(
        kind="service", file="service-commit-fails.json", workers=["n2", "n3"], slots=2, replicas=2,
        held="commit-fails", durable_fsync=True, time_mapping=HELD_TIME_MAPPING,
        fault_text="the failed commit (rc.5, kept since): workers n2 and n3, two slots each, two replicas; SQLite's write lock is "
                   "held on state.db while both workers join and the replicas are dispatched, and kept for 12 s, past "
                   "the persister's two 5 s busy waits (the group commit, then the batch alone), so the start records' "
                   "commit fails (and its 1 s retries while "
                   "the lock is held); the lock is released and the records commit; once both replicas are ready, "
                   "kill -9 of slot 0's replica process, then (once ready again) of slot 1's"),
    "service-worker-kill-while-committing": dict(
        kind="service", file="service-worker-kill-while-committing.json", workers=["n2", "n3"], slots=1,
        replicas=1, held="worker-while-committing", durable_fsync=True,
        time_mapping=HELD_TIME_MAPPING,
        fault_text="the edge of the owner's bound: workers n2 and n3, one slot each; SQLite's write lock is held; "
                   "n2 joins and the replica is dispatched to it; n3 joins; SIGKILL of n2 while the replica's "
                   "running row still waits on the lock (rc.5 and later hold the Assign, so n2 cannot have started it); "
                   "the lock is released; n2 is not restarted"),
    "service-start-fails": dict(
        kind="service", file="service-start-fails.json", workers=["n2"], slots=1, replicas=1,
        start_fails=True, fix_at=85, horizon=400, max_backoff=4,
        fault_text="CM13-06: one worker n2 with one slot; once it has joined, its workspaces/ directory is made "
                   "read-only (chmod 0500); the service is submitted at tick 5 with an --input file and "
                   "--max-backoff 4, so every attempt fails before its process starts (its workspace and input "
                   "cannot be prepared), with no crash and no lost worker; at tick 85 workspaces/ is made "
                   "writable again (chmod 0700) and the next attempt starts"),
    "service-coordinator-kill-after-commit": dict(
        kind="service", file="service-coordinator-kill-after-commit.json", workers=["n2"], slots=2, replicas=1,
        durable_fsync=True, expect_committed=True,
        faults=[(80, "kill-coordinator", None), (90, "restart-coordinator", None)], horizon=400,
        fault_text="the CM13-04 control: SIGKILL of the coordinator (--durable-fsync) at tick 80, after the "
                   "replica's running row has committed (checked in a copy of state.db), and a restart on its "
                   "state directory and port at tick 90"),
    "service-stop-during-backoff": dict(
        kind="service", file="service-stop-during-backoff.json", workers=["n2"], slots=2, replicas=1,
        faults=[(60, "exit", 0), (120, "exit", 0), (180, "exit", 0), (184, "stop", None)], horizon=400,
        stopped="due",
        fault_text="kill -9 of the replica process at ticks 60, 120 and 180; cmesh service stop at tick 184, 1 s into "
                   "the 4 s backoff after the third exit"),
    "service-two-replicas-backoff": dict(
        kind="service", file="service-two-replicas-backoff.json", workers=["n2"], slots=2, replicas=2,
        faults=[(t, "exit", sl) for t in (60, 120, 180) for sl in (0, 1)] + [(184, "stop", None)], horizon=400,
        stopped="due",
        fault_text="kill -9 of both replica processes at ticks 60, 120 and 180; cmesh service stop at tick 184, while "
                   "both wait out their 4 s backoff"),
    "service-stop-while-running": dict(
        kind="service", file="service-stop-while-running.json", workers=["n2"], slots=2, replicas=1,
        faults=[(60, "exit", 0), (120, "exit", 0), (184, "stop", None)], horizon=400,
        stopped="running",
        fault_text="the control: kill -9 of the replica process at ticks 60 and 120; cmesh service stop at tick 184, "
                   "while its third start runs"),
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
        self.relay = None
        self.worker_names = {}  # worker id (as the coordinator logs it) -> name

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
        self.coord = subprocess.Popen(args, stdout=logf, stderr=subprocess.STDOUT, start_new_session=True,
                                      env=dict(os.environ, CMESH_LOG=DEBUG_LOG))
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
        p = subprocess.Popen(args, stdout=logf, stderr=subprocess.STDOUT, start_new_session=True,
                             env=dict(os.environ, CMESH_LOG=DEBUG_LOG))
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
            for w in doc["workers"]:
                self.worker_names[str(w["id"])] = w["name"]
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
        self.gen = 0          # connections are numbered; drop() discards every one up to the current number
        self.dropped = 0
        self.held_bytes = 0   # bytes read while not forwarding
        self.dropped_bytes = 0
        self.socks = []       # (connection number, socket)
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self):
        while not self.closed:
            try:
                c, _ = self.srv.accept()
            except OSError:
                return
            self.gen += 1
            self.socks.append((self.gen, c))
            threading.Thread(target=self.connect, args=(c, self.gen), daemon=True).start()

    def connect(self, c, gen):
        self.open.wait()
        if gen <= self.dropped:
            c.close()
            return
        try:
            u = socket.create_connection(("127.0.0.1", self.up))
        except OSError:
            c.close()
            return
        self.socks.append((gen, u))
        for a, b in ((c, u), (u, c)):
            threading.Thread(target=self.pump, args=(a, b, gen), daemon=True).start()

    def pump(self, a, b, gen):
        try:
            while True:
                data = a.recv(65536)
                if not data:
                    break
                if not self.open.is_set():
                    self.held_bytes += len(data)
                self.open.wait()
                if gen <= self.dropped:
                    self.dropped_bytes += len(data)
                    break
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

    def drop(self):
        """Discard what every current connection holds and close it; later connections forward normally."""
        self.dropped = self.gen
        self.open.set()
        for gen, sk in list(self.socks):
            if gen <= self.dropped:
                try:
                    sk.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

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
    # The replica records its pid, its worker's pid and its index, then serves on the port the worker gave it.
    # The markers path in its command line lets the harness recognise it in the process table.
    return (f"echo $$ $PPID $CMESH_TASK_INDEX >> {markers}/starts; "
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

def latest_starts(run):
    """{index: (starts, pid of the latest start)} from the replicas' own markers."""
    out = {}
    try:
        lines = open(os.path.join(run.markers, "starts")).read().splitlines()
    except OSError:
        return out
    for line in lines:
        pid, _, index = line.split()
        n, _ = out.get(index, (0, None))
        out[index] = (n + 1, int(pid))
    return out

def replica_states(run, jid):
    """{index: state} from the process table and the job view, never from `restarts`: `running` if the replica's latest
    start is alive and the coordinator holds the replica running, `due` if that start is gone and the replica waits to
    start again, None if the two disagree (the caller then judges nothing)."""
    view, starts, table = run.job(jid) or {}, latest_starts(run), proc_table()
    out = {}
    for t in view.get("tasks", []):
        index = str(t["index"])
        live = index in starts and alive_in(table, starts[index][1])
        out[index] = {(True, "running"): "running", (False, "pending"): "due"}.get((live, t["status"]))
    return out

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
                "--health", "tcp", "--health-interval", "1"]
    if s.get("start_fails"):
        inp = os.path.join(run.markers, "input.txt")
        with open(inp, "w") as f:
            f.write("CM13-06 input\n")
        svc_args += ["--input", inp, "--max-backoff", str(s["max_backoff"])]
    svc_args += ["--", replica_command(run.markers)]
    killed_worker_pids, orphans_at_kill = set(), set()
    restarts = 0
    states = None        # replica_states just before a scenario's own stop
    starts_at_stop = None

    if s.get("start_fails"):
        jid, horizon = run_start_fails(run, s, mon, svc_args, facts, faults, inconclusive)
    elif not s.get("held"):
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
            rec = dict(tick=tick, fault=kind, target=target, late_ms=late_ms, wall_ms=wall_ms())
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
            elif kind == "stop":
                states = replica_states(run, jid)
                before = starts_count(run)
                rec["replica_states"] = states
                rec["exit"], _ = run.cmesh("service", "stop", "--json", str(jid))
                starts_at_stop = starts_count(run)
                if len(states) != replicas or set(states.values()) != {s["stopped"]}:
                    inconclusive.append(f"at the stop the replicas were {states}, not all {s['stopped']}")
                if starts_at_stop != before:
                    inconclusive.append("a replica started while the service was being stopped")
            if late_ms > 1000:
                inconclusive.append(f"{kind} at tick {tick} was {late_ms} ms late")
            faults.append(rec)
            run.log(f"fault {json.dumps(rec)}")
        horizon = at(s["horizon"])
    else:
        jid, horizon = run_held(run, s, mon, svc_args, facts, faults, inconclusive, killed_worker_pids,
                                orphans_at_kill)
        restarts = run.coord_starts - 1

    # Quiescence: the coordinator up and every replica running and ready, with no new start for 3 s; or the horizon.
    # A service the scenario stopped: 8 s, twice the backoff a replica may have been waiting out, to see that none
    # starts again.
    stable_since, last_starts = None, -1
    if states is not None:
        time.sleep(8)
    while states is None:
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
    # `service list` leaves a stopped service out; `job` still shows its `restarts`.
    svc_restarts = sv.get("restarts") if states is None else ((view or {}).get("job") or {}).get("restarts")
    if states is None:
        states = replica_states(run, jid)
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
    props = {}
    if starts_at_stop is not None:
        props["i7-no-requeue-after-cancel"] = "pass" if starts == starts_at_stop else "fail"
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
    run.workers_joined()  # the worker ids of this coordinator incarnation, for the lease events
    if starts_at_stop is None:
        stop_rc, _ = run.cmesh("service", "stop", "--json", str(jid))
        time.sleep(1)
    else:
        stop_rc = faults[-1]["exit"]
    started = latest_starts(run)
    leftovers = kill_ours(list(procs), run.markers, run.log)
    run.stop_all()
    if run.relay:
        run.relay.close()
    dispatches = lease_events(run, jid)
    meas["unstarted_dispatches"] = sum(1 for d in dispatches if not d["started"])
    facts["dispatches"] = dispatches
    facts["commit_to_spawn"] = classify_faults(faults, dispatches)
    if s.get("start_fails"):
        wf = facts["while_failing"]
        fix_ms = wf["fixed_wall_ms"]
        meas["replica_starts_while_failing"] = wf["replica_starts"]
        meas["service_restarts_while_failing"] = wf["max_service_restarts"]
        meas["not_started_attempts"] = sum(1 for d in dispatches if d["assigned_wall_ms"] < fix_ms)
        if meas["not_started_attempts"] < 2:
            inconclusive.append(f"only {meas['not_started_attempts']} attempt(s) were dispatched while workspaces/ "
                                "was read-only")
        if wf["replica_starts"]:
            inconclusive.append("a replica process started while workspaces/ was read-only")
    bounds = replica_bounds(states, started, dispatches)
    props["s3c-restart-bound"] = s3c_status(svc_restarts, bounds, replicas)
    facts.update(
        job=jid, epochs=run.epochs, faults=faults, service=sv, endpoints=endpoints,
        replica_view=[dict(slot=t["slot"], status=t["status"], attempts=t["attempts"], replica=t["replica"],
                           endpoint=t["endpoint"], worker=t["worker"]) for t in tasks],
        replica_processes=[dict(pid=p, start=r["start"], ppid=r["ppid"], seen_s=[r["first"], r["last"]])
                           for p, r in sorted(procs.items(), key=lambda x: x[1]["start"])],
        orphaned=orphan_info,
        reading=dict(starts=starts, restarts=svc_restarts, replicas=replicas, by_replica=bounds,
                     coordinator_crashes_or_worker_losses_in_commit_to_spawn_window=sum(
                         1 for e in facts["commit_to_spawn"] if e["in_window"]),
                     committed_dispatches_never_started=meas["unstarted_dispatches"]),
        service_stop_exit=stop_rc, stored_final=stored_rows(run.copy_state("final"), jid),
        leftover_replica_processes_killed=leftovers)
    injected = [f"a service of {replicas} replica(s) (python3 -m http.server on a --port, --health tcp) on "
                f"{len(s['workers'])} cmesh worker process(es) of {s['slots']} slots"]
    injected += [s["fault_text"]]
    return dict(outcome=outcome_of(jid, tasks) if tasks else None, properties=props, measurements=meas,
                volatile=facts, injected=injected, inconclusive=inconclusive)

def run_start_fails(run, s, mon, svc_args, facts, faults, inconclusive):
    """CM13-06: every attempt of the replica fails before its process starts (the worker cannot prepare its
    workspace and input), with no crash and no lost worker; then the cause goes away and the replica starts.
    Samples the service's `restarts` and the replica processes' own start markers while it fails.
    Returns (job id, horizon)."""
    n2 = s["workers"][0]
    run.start_worker(n2)
    run.wait_joined(1)
    facts["join_order"] = [name for _, name in run.workers_joined()]
    ws = os.path.join(run.work, f"w-{n2}", "workspaces")
    if not wait_for(lambda: os.path.isdir(ws), 5, 0.05):
        raise RuntimeError(f"{ws} was not created by the worker")
    run.t0 = time.monotonic()
    at = lambda tick: run.t0 + tick * TICK
    mon.start()

    def fault(tick, kind, **extra):
        rec = dict(tick=tick, fault=kind, target=n2, late_ms=int((time.monotonic() - at(tick)) * 1000),
                   wall_ms=wall_ms(), **extra)
        faults.append(rec)
        run.log(f"fault {json.dumps(rec)}")
        if rec["late_ms"] > 1000:
            inconclusive.append(f"{kind} at tick {tick} was {rec['late_ms']} ms late")
        return rec

    os.chmod(ws, 0o500)
    fault(0, "workspaces-read-only", path=f"w-{n2}/workspaces", mode="0500")
    sleep_until(at(5))
    rc, doc = run.cmesh(*svc_args)
    jid = doc["job_id"]
    samples = []
    while time.monotonic() < at(s["fix_at"]):
        sv = service_view(run, jid) or {}
        samples.append(dict(s=round(time.monotonic() - run.t0, 3), replica_starts=starts_count(run),
                            restarts=sv.get("restarts"), ready=sv.get("ready")))
        time.sleep(0.5)
    view = run.job(jid) or {}
    sleep_until(at(s["fix_at"]))
    os.chmod(ws, 0o700)
    fix = fault(s["fix_at"], "workspaces-writable", path=f"w-{n2}/workspaces", mode="0700")
    seen = [x["restarts"] for x in samples if x["restarts"] is not None]
    wlog = ANSI.sub("", open(os.path.join(run.work, f"worker-{n2}.log"), errors="replace").read())
    facts["while_failing"] = dict(
        worker_logged_failed_to_start=len(re.findall(r"failed to start: [^\n\"]*", wlog)),
        worker_failed_to_start_reasons=sorted(set(re.findall(r"failed to start: ([^\n\"]*)", wlog))),
        replica_starts=max([x["replica_starts"] for x in samples] or [0]),
        max_service_restarts=max(seen) if seen else None, samples=samples, fixed_wall_ms=fix["wall_ms"],
        task_view_before_fix=[dict(slot=t["slot"], status=t["status"], attempts=t["attempts"],
                                   replica=t.get("replica"), worker=t.get("worker"),
                                   **({"error": t["error"]} if t.get("error") else {}))
                              for t in view.get("tasks", [])])
    return jid, at(s["horizon"])

def replica_bounds(states, started, dispatches):
    """rc.9's bound (docs/failure-semantics.md) for each replica: `restarts` is at least its starts less one, and at
    most that plus k, or one more while a restart is due but not started. Starts are the replica processes' own
    markers, k its logged Assigns no worker started, and the state the process table's (replica_states)."""
    out = []
    for index, state in sorted(states.items()):
        n = started.get(index, (0, None))[0]
        k = sum(1 for d in dispatches if str(d["index"]) == index and not d["started"])
        least = max(n - 1, 0)
        most = None if state is None else (n if state == "due" else least) + k
        out.append(dict(index=index, state=state, starts=n, k=k, least=least, most=most))
    return out

def s3c_status(restarts, bounds, replicas):
    """The observed status of `s3c-restart-bound`: is the service's `restarts` within the sum of its replicas' bounds?
    Not observable if a replica's state is unclear or a number is missing. Chronos gives the verdict."""
    if restarts is None or len(bounds) != replicas or any(b["most"] is None for b in bounds):
        return "not_observable"
    return "pass" if sum(b["least"] for b in bounds) <= restarts <= sum(b["most"] for b in bounds) else "fail"

def wall_ms():
    return int(time.time() * 1000)

def held_fault(run, faults, kind, target=None, **extra):
    rec = dict(fault=kind, target=target, s_after_t0=round(time.monotonic() - run.t0, 3), wall_ms=wall_ms(), **extra)
    faults.append(rec)
    run.log(f"fault {json.dumps(rec)}")
    return rec

def dispatched_to(run, jid, name):
    """The job view shows the replica running on worker `name` (in the coordinator's memory)."""
    view = run.job(jid)
    for t in (view or {}).get("tasks", []):
        if t.get("status") == "running" and t.get("worker") == name:
            return t
    return None

def rows_now(db, jid):
    """The task rows committed in state.db right now, read in place (read-only)."""
    try:
        c = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=1)
        rows = c.execute("select slot, status, attempts, losses from tasks where job_id=?", (jid,)).fetchall()
        c.close()
        return [dict(slot=a, status=b, attempts=x, losses=y) for a, b, x, y in rows]
    except sqlite3.Error as e:
        return f"unreadable: {e}"

def assign_logged(run, jid):
    """Leases of `jid` the coordinator has logged as assigned (sent) so far."""
    return [e for e in log_lines(os.path.join(run.work, "coordinator.log"), "assigned") if e.get("job") == str(jid)]

def run_held(run, s, mon, svc_args, facts, faults, inconclusive, killed_worker_pids, orphans_at_kill):
    """The held-commit scenarios: SQLite's write lock (the technique of scripts/repro-cm13-04.sh) holds the
    replica's running row uncommitted; rc.5 and later hold the replica's Assign until that row commits. Each variant then
    places one fault relative to the commit and the Assign. Returns (job id, horizon)."""
    variant = s["held"]
    if s.get("relayed"):
        run.relay = Relay(run.port)
    run.t0 = time.monotonic()
    facts["t0_wall_ms"] = wall_ms()
    mon.start()
    rc, doc = run.cmesh(*svc_args)
    jid = doc["job_id"]
    db = os.path.join(run.work, "c", "state.db")
    locker = subprocess.Popen([sys.executable, "-I", "-c", LOCKER, db, run.markers], start_new_session=True)
    run.log(f"sqlite locker pid {locker.pid}")
    open(os.path.join(run.markers, "lock.go"), "w").close()
    if not wait_for(lambda: os.path.exists(os.path.join(run.markers, "locked")), 5, 0.02):
        raise RuntimeError("the SQLite write lock was not taken")
    held_fault(run, faults, "write-lock")
    released = False

    def release():
        nonlocal released
        if not released:
            open(os.path.join(run.markers, "release"), "w").close()
            try:
                locker.wait(timeout=10)
            except subprocess.TimeoutExpired:
                locker.kill()
            released = True
            held_fault(run, faults, "write-lock-released")

    try:
        n2 = s["workers"][0]
        run.start_worker(n2, addr=f"127.0.0.1:{run.relay.port}" if n2 in s.get("relayed", []) else None)
        disp = wait_for(lambda: dispatched_to(run, jid, n2), 10, 0.05)
        facts["dispatched_under_lock"] = bool(disp)
        if not disp:
            inconclusive.append(f"the replica was not dispatched to {n2} while the write lock was held")
        lock_dispatch = time.monotonic()
        held_fault(run, faults, "dispatched", n2, view=disp)
        for w in s["workers"][1:]:
            run.start_worker(w)
        if variant == "commit-fails":
            wait_for(lambda: len([t for t in (run.job(jid) or {}).get("tasks", [])
                                  if t.get("status") == "running"]) >= 2, 5, 0.05)
        if len(s["workers"]) > 1:
            run.wait_joined(len(s["workers"]))
        facts["join_order"] = [name for _, name in run.workers_joined()]

        if variant == "coordinator-before-commit":
            # rc.4 started the replica under the lock at once; 2 s show whether the candidate still does.
            sleep_until(lock_dispatch + 2)
            facts["replica_started_under_lock"] = starts_count(run) > 0
            facts["assign_logged_under_lock"] = assign_logged(run, jid)
            rows = stored_rows(run.copy_state("before-kill"), jid)
            facts["stored_before_kill"] = rows
            if isinstance(rows, list) and any(r["status"] == "running" for r in rows):
                inconclusive.append("the running row was already committed before the kill")
            run.signal_proc(run.coord, signal.SIGKILL, "kill coordinator")
            held_fault(run, faults, "kill-coordinator", stored_before=rows, starts_before=starts_count(run))
            release()
            facts["stored_after_kill"] = stored_rows(run.copy_state("after-kill"), jid)
            run.start_coordinator()
            held_fault(run, faults, "restart-coordinator")

        elif variant == "worker-while-committing":
            p = run.workers.pop(n2)
            alive_before = starts_count(run)
            rows = rows_now(db, jid)
            if isinstance(rows, list) and any(r["status"] == "running" for r in rows):
                inconclusive.append("the running row was already committed before the worker kill")
            killed_worker_pids.add(p.pid)
            run.signal_proc(p, signal.SIGKILL, f"kill {n2}")
            held_fault(run, faults, "kill-worker", n2, stored_before=rows, starts_before=alive_before,
                       assign_logged_before=assign_logged(run, jid))
            facts["replica_started_under_lock"] = alive_before > 0
            time.sleep(0.5)
            mon.sample()
            table = proc_table()
            orphans_at_kill |= {q for q, r in mon.snapshot().items() if r["ppid"] == p.pid and alive_in(table, q)}
            release()

        elif variant == "commit-fails":
            # The persister waits 5 s (busy timeout) on the group commit, then retries each batch on its own for
            # another 5 s; only then does the start records' commit fail. rc.5 and later then starts nothing, counts nothing
            # and dispatches the slot again 1 s later. 12 s under the lock covers both waits.
            sleep_until(lock_dispatch + 12)
            facts["replica_started_under_lock"] = starts_count(run) > 0
            facts["assign_logged_under_lock"] = assign_logged(run, jid)
            log = open(os.path.join(run.work, "coordinator.log"), errors="replace").read()
            failed = ANSI.sub("", log).count("cannot commit replica start records")
            facts["failed_start_record_commits_logged"] = failed
            facts["failed_group_commits_logged"] = ANSI.sub("", log).count("group commit failed")
            if not failed:
                inconclusive.append("no start-record commit failed while the lock was held")
            release()
            held_fault(run, faults, "commit-failures", failed_logged=failed)
            for slot in (0, 1):
                ready = wait_for(lambda: (service_view(run, jid) or {}).get("ready", 0) >= 2, 30)
                view = replica_pids(run, jid, mon.snapshot())
                pid, t = view.get(slot, (None, {}))
                if not ready or pid is None:
                    inconclusive.append(f"replica slot {slot} was not ready with a live process for its exit")
                    continue
                time.sleep(2)
                run.log(f"kill -9 replica slot {slot} pid {pid}")
                os.kill(pid, signal.SIGKILL)
                held_fault(run, faults, "exit", slot, pid=pid)
                time.sleep(1)

        else:  # coordinator-before-start, worker-before-start: the window between the commit and the spawn
            run.relay.set(False)
            held_fault(run, faults, "relay-hold", n2)
            release()
            committed = wait_for(lambda: (lambda r: isinstance(r, list) and r and
                                          all(x["status"] == "running" for x in r) and r)(rows_now(db, jid)), 4, 0.05)
            if not committed:
                inconclusive.append("the replica's running row did not commit after the lock was released")
            sent = wait_for(lambda: assign_logged(run, jid), 4, 0.05)
            facts["assign_logged_before_fault"] = sent or []
            if not sent:
                inconclusive.append("the coordinator did not log the replica's Assign before the fault")
            time.sleep(0.2)  # let the Assign reach the relay
            started_before = starts_count(run)
            if started_before:
                inconclusive.append("the replica started before the fault")
            held = run.relay.held_bytes
            if variant == "coordinator-before-start":
                rows = stored_rows(run.copy_state("before-kill"), jid)
                facts["stored_before_kill"] = rows
                run.signal_proc(run.coord, signal.SIGKILL, "kill coordinator")
                held_fault(run, faults, "kill-coordinator", stored_before=rows, starts_before=started_before,
                           relay_held_bytes=held)
                run.relay.drop()
                held_fault(run, faults, "relay-drop", n2, dropped_bytes=run.relay.dropped_bytes)
                facts["stored_after_kill"] = stored_rows(run.copy_state("after-kill"), jid)
                run.relay.set(True)
                run.start_coordinator()
                held_fault(run, faults, "restart-coordinator")
            else:
                p = run.workers.pop(n2)
                killed_worker_pids.add(p.pid)
                run.signal_proc(p, signal.SIGKILL, f"kill {n2}")
                held_fault(run, faults, "kill-worker", n2, stored_before=committed or rows_now(db, jid),
                           starts_before=started_before, relay_held_bytes=held)
                run.relay.drop()
                held_fault(run, faults, "relay-drop", n2, dropped_bytes=run.relay.dropped_bytes)
                time.sleep(0.5)
                mon.sample()
                table = proc_table()
                orphans_at_kill |= {q for q, r in mon.snapshot().items()
                                    if r["ppid"] == p.pid and alive_in(table, q)}
            if held == 0:
                inconclusive.append("the relay held no bytes from the coordinator when the fault came")
    finally:
        release()
    return jid, time.monotonic() + 60

ANSI = re.compile(r"\x1b\[[0-9;]*m")

def log_lines(path, message):
    """Debug lines `<time> LEVEL <message> k=v ...` of one message from a cmesh log, as dicts (time as wall_ms)."""
    out = []
    try:
        text = open(path, errors="replace").read()
    except OSError:
        return out
    for line in text.splitlines():
        line = ANSI.sub("", line)
        m = re.match(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?Z)\s+\w+\s+(.*)$", line)
        if not m or not re.search(rf"(^|\s){re.escape(message)}(\s|$)", m.group(2)):
            continue
        whole, _, frac = m.group(1).rstrip("Z").partition(".")
        ts = datetime.datetime.strptime(whole, "%Y-%m-%dT%H:%M:%S").replace(tzinfo=datetime.timezone.utc)
        e = dict(re.findall(r"(\w+)=(\S+)", m.group(2)))
        e["wall_ms"] = int(ts.timestamp()) * 1000 + int((frac + "000")[:3])
        out.append(e)
    return out

def lease_events(run, jid):
    """Each Assign the coordinator logged for the service (it sends a replica's Assign only after its start record
    commits) and whether a worker logged starting that lease afterwards. A lease is matched to the next start of the
    same job, index and lease that comes before the next Assign of it, since lease numbers may repeat after a
    coordinator restart."""
    sent = [e for e in log_lines(os.path.join(run.work, "coordinator.log"), "assigned") if e.get("job") == str(jid)]
    runs = []
    for f in os.listdir(run.work):
        m = re.fullmatch(r"worker-(.+)\.log", f)
        if m:
            runs += [dict(e, worker_name=m.group(1))
                     for e in log_lines(os.path.join(run.work, f), "running task") if e.get("job") == str(jid)]
    out = []
    for i, e in enumerate(sorted(sent, key=lambda e: e["wall_ms"])):
        key = (e.get("index"), e.get("lease"))
        nxt = min([x["wall_ms"] for x in sent if (x.get("index"), x.get("lease")) == key
                   and x["wall_ms"] > e["wall_ms"]] or [None], key=lambda v: v or 1 << 62)
        hit = [r for r in runs if (r.get("index"), r.get("lease")) == key and r["wall_ms"] >= e["wall_ms"]
               and (nxt is None or r["wall_ms"] < nxt)]
        out.append(dict(index=e.get("index"), lease=e.get("lease"), worker_id=e.get("worker"),
                        worker=run.worker_names.get(str(e.get("worker"))),
                        assigned_wall_ms=e["wall_ms"], started=bool(hit),
                        started_on=hit[0]["worker_name"] if hit else None,
                        started_wall_ms=hit[0]["wall_ms"] if hit else None))
    return out

def classify_faults(faults, dispatches):
    """For each coordinator crash and worker loss: did it fall between a dispatch's commit (rc.5 and later send the Assign
    only after it) and that dispatch's spawn? These are the events the owner's k counts; Chronos applies the bound."""
    out = []
    for f in faults:
        if f.get("fault") not in ("kill-coordinator", "kill-worker") or "wall_ms" not in f:
            continue
        open_ = [d for d in dispatches if d["assigned_wall_ms"] <= f["wall_ms"]
                 and (not d["started"] or d["started_wall_ms"] > f["wall_ms"])
                 and (f["fault"] == "kill-coordinator" or d["worker"] == f.get("target"))]
        out.append(dict(fault=f["fault"], target=f.get("target"), wall_ms=f["wall_ms"],
                        stored_before=f.get("stored_before"),
                        dispatches_sent_not_started=[d["lease"] for d in open_], in_window=bool(open_)))
    return out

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

def scenario_hash(name):
    """The SHA-256 of the Chronos scenario file, as SCENARIOS.sha256 lists it."""
    listed = dict(reversed(l.split()) for l in open(SCENARIO_HASHES) if l.strip() and not l.startswith("#"))
    return listed[SCENARIOS[name]["file"]]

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
        # Keys become strings, as JSON writes them anyway (a replica slot is an int key).
        return {(re.sub(r"(^|_)s(_|$)", r"\1ms\2", str(k)) if re.search(r"(^|_)s(_|$)", str(k)) else str(k)):
                ms_fields(v, str(k)) for k, v in x.items()}
    if isinstance(x, list):
        return [ms_fields(v, key) for v in x]
    if isinstance(x, float):
        if not re.search(r"(^|_)s(_|$)", key):
            raise ValueError(f"non-integer {x} under {key}")
        return int(round(x * 1000))
    return x

def write_observation(path, name, run_no, facts, sysrev, harnessrev, scen_sha, status, host, binfo):
    s = SCENARIOS[name]
    smoke = binfo.get("candidate") is False
    obs = {
        "schema": "chronos-observation/1",
        "evidence_class": OBSERVED_CLASS,
        "name": f"{name}-run{run_no}-" + ("smoke-local-build-not-candidate" if smoke else "observed"),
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
                         harness_run=run_no, host=host, binary=binfo, written=now_iso(),
                         **({"smoke": SMOKE_NOTE} if smoke else {}))),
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

def verify_candidate(a, binfo):
    """Before every run: the archive against SHA256SUMS, and the unpacked binary against the buildinfo. Returns the
    hashes, which go into the bundle; exits if anything differs."""
    tname = os.path.basename(a.tarball)
    want = [l.split()[0] for l in open(a.sums) if len(l.split()) == 2 and l.split()[1].lstrip("*") == tname]
    tsha = sha256_file(a.tarball)
    if want != [tsha]:
        sys.exit(f"{tname}: sha256 {tsha}, SHA256SUMS lists {want}")
    bsha = sha256_file(a.bin)
    if bsha != binfo.get("binary_sha256"):
        sys.exit(f"binary sha256 {bsha} differs from the buildinfo's {binfo.get('binary_sha256')}")
    return dict(target=binfo.get("target"), version=binfo.get("version"), archive=tname, archive_sha256=tsha,
                sha256sums_sha256=sha256_file(a.sums), buildinfo=os.path.basename(a.buildinfo),
                buildinfo_sha256=sha256_file(a.buildinfo), binary_sha256=bsha, verified=now_iso())

SMOKE_NOTE = ("SMOKE RUN: a local, non-candidate cargo build. It was not checked against any SHA256SUMS or "
              "buildinfo, and it is not evidence about the release candidate.")

def local_build(a):
    """Smoke runs only: describe a local cargo build of a clean checkout. Nothing here is a candidate check."""
    src = os.path.abspath(a.local_src)
    g = lambda *args: subprocess.run(["git", "-C", src, *args], capture_output=True, text=True).stdout.strip()
    commit = g("rev-parse", "HEAD")
    if g("status", "--porcelain", "--untracked-files=no"):
        sys.exit(f"{src} has uncommitted changes; a smoke build must come from a clean checkout")
    return commit, dict(candidate=False, local_build=True, note=SMOKE_NOTE, source=src, commit=commit,
                        binary=os.path.abspath(a.bin), binary_sha256=sha256_file(a.bin), verified=now_iso())

def cmd_run(a):
    smoke = bool(a.local_src)
    if smoke:
        if a.buildinfo or a.tarball or a.sums:
            sys.exit("--local-src is for smoke runs and takes no --buildinfo, --tarball or --sums")
        if "_smoke" not in os.path.abspath(a.out).split(os.sep):
            sys.exit("a smoke run (--local-src) writes only under a folder named `_smoke`")
        sysrev, binfo = local_build(a)
        os.makedirs(a.out, exist_ok=True)
        with open(os.path.join(a.out, "NOT-A-CANDIDATE.md"), "w") as f:
            f.write(f"# Not candidate observations\n\n{SMOKE_NOTE}\n\nsource: {binfo['source']} at {sysrev}\n"
                    f"binary: {binfo['binary']} (sha256 {binfo['binary_sha256']})\n")
    else:
        if not (a.buildinfo and a.tarball and a.sums):
            sys.exit("a candidate run needs --buildinfo, --tarball and --sums")
        binfo = read_buildinfo(a.buildinfo)
        verify_candidate(a, binfo)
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
    scen_sha = scenario_hash(a.scenario)
    for run_no in range(start, start + a.runs):
        bundle = os.path.join(sdir, f"run-{run_no}")
        hashes = local_build(a)[1] if smoke else verify_candidate(a, binfo)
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
                          hashes)
        print(f"    {status}: outcome={facts['outcome']} props={facts['properties']} "
              f"meas={facts['measurements']} {facts['inconclusive']}", flush=True)
        time.sleep(1)

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--bin", required=True)
    r.add_argument("--buildinfo", help="the candidate's .buildinfo")
    r.add_argument("--tarball", help="the candidate archive the binary was unpacked from")
    r.add_argument("--sums", help="the candidate's SHA256SUMS")
    r.add_argument("--local-src", help="smoke only: the clean checkout a local --bin was built from (no candidate)")
    r.add_argument("--out", required=True)
    r.add_argument("--scenario", required=True, choices=sorted(SCENARIOS))
    r.add_argument("--runs", type=int, default=1)
    sub.add_parser("list")
    a = ap.parse_args()
    if a.cmd == "run":
        cmd_run(a)
    else:
        for n, s in SCENARIOS.items():
            print(f"{n:42} {s['kind']:8} {s['file']}")

if __name__ == "__main__":
    main()
