#!/usr/bin/env python3
"""Differential harness for the services of ComputeMesh 1.7.0 (Chronos ADR-0078).

It drives the released `cmesh` binary from outside through Chronos's 31 service scenarios and writes what it saw as
`chronos-observation/1` files. It reads only:

- `computemesh.cli/v1` JSON from `cmesh status|job|service list --json`, polled every 250 ms;
- the coordinator's SQLite database (in place, read-only, or a copy of it), and the coordinator's and workers' logs;
- the process table (`ps` on macOS, `/proc` on Linux);
- marker files that the replica commands write about themselves.

Nothing in ComputeMesh is changed or instrumented. Python standard library only. The harness records; judges.py applies
the documented rules to the record; Chronos predicts on its own and compares.

Usage:
  harness.py run --bin CMESH --buildinfo FILE --tarball TGZ --sums SHA256SUMS --out DIR --scenario NAME [--runs N]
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

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))  # python3 -I leaves it out
sys.dont_write_bytecode = True  # a __pycache__ here would make the recorded harness revision "+dirty"
import judges  # noqa: E402

# Research pins of this harness, not acceptance pins. 1.3.0 is the control: it has finding C1-1, and the harness must see it.
REVISIONS = {"1.7.0": "88b176efd77a075d137f4952217bd346a0bf7f95", "1.3.0": "95f7339c7f9099fa372057793c5578b85b93ba39"}
DEBUG_LOG = "info,computemesh=debug"  # the coordinator logs each Assign it sends, the worker each one it starts
TICK = 0.25  # seconds: one Chronos tick
OBSERVED_CLASS = "implementation test (ComputeMesh, local host)"
HARNESS_NAME = "computemesh tests/differential-1.7.0"
HERE = os.path.dirname(os.path.abspath(__file__))
SCENARIO_HASHES = os.path.join(HERE, "SCENARIOS.sha256")
TIMED = ("1 tick = 250 ms of wall-clock time, measured from the moment every worker is connected; ComputeMesh runs with "
         "its default timings (3 s heartbeat, 15 s eviction)")
FOLLOWS = ("1 tick = 250 ms of wall-clock time, from the moment every worker is connected, up to the first fault; each "
           "later fault follows an observed event, because a health kill and a restart come up to a few seconds apart in "
           "a real run")
FROM_HOLD = ("1 tick = 250 ms of wall-clock time: from the moment every worker is connected up to the hold of the disk, and "
             "from the moment the disk is held after that, except where a fault follows an observed event")
HELD = ("none: event-driven. The model's 5 s commit window stands in for SQLite's write lock, which the harness holds on "
        "state.db; faults follow observed events, not ticks")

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

def wall_ms():
    return int(time.time() * 1000)

def wait_for(pred, limit, step=0.25):
    deadline = time.monotonic() + limit
    while time.monotonic() < deadline:
        v = pred()
        if v:
            return v
        time.sleep(step)
    return None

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
        self.lock = threading.Lock()  # the observer polls while the scenario acts

    # -- logging --------------------------------------------------------------
    def redact(self, text):
        for s in self.secrets:
            text = text.replace(s, "<redacted>")
        return text

    def log(self, msg):
        line = f"{time.monotonic() - self.t0:9.3f} {msg}"
        with self.lock:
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
    def cmesh(self, *args, timeout=60, log=True):
        """One `cmesh` call: (exit code, its JSON document or None). Polls (log=False) are kept in record.json."""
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
        if log:
            with self.lock:
                self.cmdlog.write(self.redact(json.dumps(rec)) + "\n")
                self.cmdlog.flush()
        doc = None
        if out.strip():
            try:
                doc = json.loads(out)
            except ValueError:
                doc = None
        return rc, doc

    def workers_joined(self, log=True):
        rc, doc = self.cmesh("status", "--json", log=log)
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
# What is watched: the replica processes every 100 ms, the client's view every 250 ms
# ---------------------------------------------------------------------------

class Monitor(threading.Thread):
    """Samples the replicas' marker files and the process table every 100 ms."""

    def __init__(self, run):
        super().__init__(daemon=True)
        self.run_ = run
        self.wall0 = time.time() - (time.monotonic() - run.t0)  # the wall clock at t0, for the marker files' times
        self.procs = {}  # marker file -> run of a replica
        self.stop_ev = threading.Event()
        self.lock = threading.Lock()

    def now(self):
        return int((time.monotonic() - self.run_.t0) * 1000)

    def sample(self):
        with self.lock:
            for f in os.listdir(self.run_.markers):
                m = re.fullmatch(r"pid-(\d+)-(\d+)-(\d+)", f)
                if not m or f in self.procs:
                    continue
                path = os.path.join(self.run_.markers, f)
                try:
                    ppid = int(open(path).read())
                    start = int((os.stat(path).st_mtime - self.wall0) * 1000)
                except (OSError, ValueError):
                    continue  # still being written
                self.procs[f] = dict(index=int(m.group(1)), attempt=int(m.group(2)), pid=int(m.group(3)), ppid=ppid,
                                     start=start, last=None, gone=None, killed=False)
            table, t = proc_table(), self.now()
            for r in self.procs.values():
                if r["gone"] is not None:
                    continue
                # The command names our markers, so a later process with the same pid is not taken for the replica.
                if alive_in(table, r["pid"]) and self.run_.markers in table[r["pid"]][2]:
                    r["last"] = t
                else:
                    r["gone"] = t
            return [dict(r) for r in self.procs.values()]

    def run(self):
        while not self.stop_ev.is_set():
            self.sample()
            self.stop_ev.wait(0.1)

    def latest(self, index):
        """The latest run of a replica, from a fresh sample, or None."""
        runs = [r for r in self.sample() if r["index"] == index]
        return max(runs, key=lambda r: (r["start"], r["attempt"]), default=None)

    def mark_killed(self, pid):
        with self.lock:
            for r in self.procs.values():
                if r["pid"] == pid:
                    r["killed"] = True

    def finish(self):
        self.stop_ev.set()
        self.join()
        return self.sample()


class Observer(threading.Thread):
    """Polls the client's view of the service every 250 ms, and `service list` and `status` every second."""

    def __init__(self, run, mon, jid):
        super().__init__(daemon=True)
        self.run_, self.mon, self.jid = run, mon, jid
        self.samples, self.lists, self.workers = [], [], []
        self.stop_ev = threading.Event()
        self.lock = threading.Lock()

    def poll(self):
        """One view of the service; also used by the scenario itself, so its decisions are in the record."""
        asked = self.mon.now()
        _, doc = self.run_.cmesh("job", "--json", str(self.jid), log=False, timeout=20)
        s = dict(asked=asked, t=self.mon.now())
        if doc and doc.get("kind") == "job":
            s.update(finished=doc["job"]["finished"], state=doc["job"]["state"], restarts=doc["job"]["restarts"],
                     endpoints=doc["job"]["endpoints"],
                     replicas=[{k: t[k] for k in ("slot", "index", "status", "replica", "endpoint", "worker")}
                               for t in doc["tasks"]])
        else:
            s["error"] = True
        with self.lock:
            self.samples.append(s)
        return None if s.get("error") else s

    def poll_lists(self):
        _, doc = self.run_.cmesh("service", "list", "--json", log=False, timeout=20)
        if doc and doc.get("kind") == "services":
            mine = [v for v in doc["services"] if v["id"] == self.jid]
            self.lists.append(dict(t=self.mon.now(), listed=bool(mine), ready=mine[0]["ready"] if mine else 0,
                                   endpoints=mine[0]["endpoints"] if mine else []))
        joined = self.run_.workers_joined(log=False)
        if joined is not None:
            self.workers.append(dict(t=self.mon.now(), connected=len(joined)))

    def run(self):
        n, due = 0, time.monotonic()
        while not self.stop_ev.is_set():
            self.poll()
            if n % 4 == 0:
                self.poll_lists()
            n += 1
            due = max(due + TICK, time.monotonic())
            self.stop_ev.wait(due - time.monotonic())

    def finish(self):
        self.stop_ev.set()
        self.join()
        self.poll()
        self.poll_lists()
        return sorted(self.samples, key=lambda s: (s["t"], s["asked"]))

# ---------------------------------------------------------------------------
# The TCP relay: stops forwarding without closing sockets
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
# The database and the logs
# ---------------------------------------------------------------------------

LOCKER = r"""
import sqlite3, sys, os, time
db, m = sys.argv[1:]
c = sqlite3.connect(db, timeout=30, isolation_level=None)
c.execute("BEGIN EXCLUSIVE"); open(m + "/locked", "w").close()
while not os.path.exists(m + "/release"): time.sleep(0.02)
c.execute("ROLLBACK")
"""

def stored(db, jid):
    """What is committed now: {"tasks": rows, "cancelled": the job's flag}, or {"error": why}. Reads in place."""
    try:
        c = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=1)
        try:
            rows = c.execute("select slot, status, attempts, losses from tasks where job_id=? order by slot",
                             (jid,)).fetchall()
            job = c.execute("select cancelled from jobs where id=?", (jid,)).fetchone()
        finally:
            c.close()
        return dict(tasks=[dict(slot=a, status=b, attempts=x, losses=y) for a, b, x, y in rows],
                    cancelled=None if job is None else bool(job[0]))
    except sqlite3.Error as e:
        return dict(error=str(e), tasks=[], cancelled=None)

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
    """For each coordinator crash and worker loss: did it fall between a dispatch's commit (1.3.0 sends the Assign only
    after it) and that dispatch's spawn? These are the events that judges.replica_bounds counts as k."""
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

def logged(run, text):
    """The wall times (ms) of the coordinator's log lines that hold `text`."""
    out = []
    for line in open(os.path.join(run.work, "coordinator.log"), errors="replace").read().splitlines():
        line = ANSI.sub("", line)
        m = re.match(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d+))?Z\s", line)
        if m and text in line:
            ts = datetime.datetime.strptime(m.group(1), "%Y-%m-%dT%H:%M:%S").replace(tzinfo=datetime.timezone.utc)
            out.append(int(ts.timestamp()) * 1000 + int(((m.group(2) or "") + "000")[:3]))
    return out

FAILED_START = "cannot commit replica start records"
# 1.7.0 says this once per round that a locked database refuses; 1.3.0 said the other for each batch it dropped.
REFUSED = ("storage refuses writes", "failed to persist state change")
SAVED_LATER = "storage works again; earlier state changes are saved"

# ---------------------------------------------------------------------------
# One service run: what a scenario can do and what is recorded about it
# ---------------------------------------------------------------------------

class Service:
    def __init__(self, run, s):
        self.run, self.s = run, s
        self.mon = self.obs = self.jid = self.locker = None
        self.db = os.path.join(run.work, "c", "state.db")
        self.faults, self.inconclusive, self.facts = [], [], {}
        self.outages, self.losses, self.fails = [], [], []
        self.stops, self.stopping, self.states = [], None, None
        self.held_at = None
        self.killed_workers, self.orphans = set(), set()

    # -- time -----------------------------------------------------------------
    def start_clock(self):
        self.run.t0 = time.monotonic()
        self.facts["t0_wall_ms"] = wall_ms()
        self.mon = Monitor(self.run)
        self.mon.start()

    def until(self, tick):
        """Sleeps until a tick. A scenario more than 1 s late has not followed its schedule."""
        at = self.run.t0 + tick * TICK
        time.sleep(max(0, at - time.monotonic()))
        late = int((time.monotonic() - at) * 1000)
        if late > 1000:
            self.missed(f"tick {tick} was reached {late} ms late")

    def missed(self, why):
        """The run did not exercise what its scenario is about: it is inconclusive, never a pass."""
        self.inconclusive.append(why)
        self.run.log(f"inconclusive: {why}")

    def fault(self, kind, target=None, **extra):
        rec = dict(fault=kind, target=target, t_ms=self.mon.now(), wall_ms=wall_ms(), **extra)
        self.faults.append(rec)
        self.run.log(f"fault {json.dumps(rec)}")
        return rec

    def held(self, ticks):
        """Sleeps until so many ticks after the disk was first held."""
        self.until((self.held_at - self.run.t0) / TICK + ticks)

    # -- setting up -----------------------------------------------------------
    def address(self, name):
        if name not in self.s.get("relayed", []):
            return self.run.addr
        self.run.relay = self.run.relay or Relay(self.run.port)
        return f"127.0.0.1:{self.run.relay.port}"

    def join(self, *names):
        """Starts workers one at a time, each once the one before has joined."""
        for n in names:
            before = len(self.run.workers_joined() or [])
            self.run.start_worker(n, addr=self.address(n))
            self.run.wait_joined(before + 1)
        self.facts["join_order"] = [n for _, n in self.run.workers_joined()]

    def submit(self, *options):
        s, m = self.s, self.run.markers
        args = ["service", "run", "--json", "-n", s["name"], "-r", str(s["replicas"]), "--port",
                "--max-backoff", str(s["max_backoff"])]
        if s["probe"] == "tcp":
            args += ["--health", "tcp", "--health-interval", "1"]
        elif s["probe"] == "exec":
            args += ["--health", f"exec:test ! -e {m}/fail-$CMESH_TASK_INDEX"]
            args += [x for k, v in HEALTH.items() for x in (f"--{'health-' if k != 'start_period' else ''}"
                                                            f"{k.replace('_', '-')}", str(v))]
        rc, doc = self.run.cmesh(*args, *options, "--", replica_command(s, m))
        if rc != 0 or not doc or doc.get("kind") != "submitted":
            raise RuntimeError(f"the service was not accepted: exit {rc}, {doc}")
        self.jid = doc["job_id"]
        self.obs = Observer(self.run, self.mon, self.jid)
        self.obs.start()

    def ready(self, limit=30):
        """Waits until every replica runs and is ready."""
        def look():
            v = self.obs.poll()
            return v and all(r["status"] == "running" and r["replica"] == "ready" for r in v["replicas"]) and v
        v = wait_for(look, limit, 0.1)
        if not v:
            self.missed(f"the replicas were not all ready within {limit} s")
        return v

    # -- replicas and health checks --------------------------------------------
    def index(self, slot):
        v = self.obs.poll()
        return next(r["index"] for r in v["replicas"] if r["slot"] == slot)

    def kill_replica(self, slot):
        """SIGKILL of the replica's process, which must be up and shown ready."""
        v = self.obs.poll()
        r = next((r for r in (v or {}).get("replicas", []) if r["slot"] == slot), None)
        p = self.mon.latest(r["index"]) if r else None
        if not r or r["status"] != "running" or r["replica"] != "ready" or not p or p["gone"] is not None:
            self.missed(f"replica slot {slot} was not ready with a live process for its kill")
            return
        self.mon.mark_killed(p["pid"])
        (os.killpg if os.getpgid(p["pid"]) == p["pid"] else os.kill)(p["pid"], signal.SIGKILL)
        self.fault("kill-replica", slot, pid=p["pid"])

    def health_fail(self, slot):
        i = self.index(slot)
        open(os.path.join(self.run.markers, f"fail-{i}"), "w").close()
        self.fails.append([i, self.fault("health-fail", slot)["t_ms"], None])

    def health_pass(self, slot):
        i = self.index(slot)
        os.remove(os.path.join(self.run.markers, f"fail-{i}"))
        t = self.fault("health-pass", slot)["t_ms"]
        next(f for f in self.fails if f[0] == i and f[2] is None)[2] = t

    def wait_killed(self, slot, limit=8):
        """Waits until the replica was ended for its health and waits to start again."""
        i = self.index(slot)
        def look():
            v, p = self.obs.poll(), self.mon.latest(i)
            return v and p and p["gone"] is not None and any(
                r["index"] == i and r["status"] == "pending" for r in v["replicas"])
        ok = wait_for(look, limit, 0.05)
        if not ok:
            self.missed(f"replica slot {slot} was not seen waiting for its restart within {limit} s of its failing check")
        return ok

    # -- the disk ---------------------------------------------------------------
    def hold(self):
        """Holds SQLite's write lock on state.db from another process: no batch commits until release()."""
        self.locker = subprocess.Popen([sys.executable, "-I", "-c", LOCKER, self.db, self.run.markers],
                                       start_new_session=True)
        if not wait_for(lambda: os.path.exists(os.path.join(self.run.markers, "locked")), 5, 0.01):
            raise RuntimeError("SQLite's write lock was not taken")
        self.held_at = self.held_at or time.monotonic()
        self.fault("commit-hold")

    def release(self):
        if self.locker is None:
            return
        open(os.path.join(self.run.markers, "release"), "w").close()
        try:
            self.locker.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.locker.kill()
            self.locker.wait()
        self.locker = None
        self.fault("commit-release")

    def rows(self):
        return stored(self.db, self.jid)

    def running_rows(self):
        return [r for r in self.rows()["tasks"] if r["status"] == "running"]

    def dispatched(self, name, replicas=1):
        """Waits until the coordinator holds the replicas dispatched (in memory) to that worker, or to any."""
        def look():
            v = self.obs.poll()
            on = [r for r in (v or {}).get("replicas", []) if r["status"] == "running" and name in (None, r["worker"])]
            return len(on) >= replicas
        ok = wait_for(look, 10, 0.05)
        if not ok:
            self.missed("the replicas were not dispatched while the disk was held")
        self.fault("dispatched", name)
        return ok

    def assigns(self):
        return [e for e in log_lines(os.path.join(self.run.work, "coordinator.log"), "assigned")
                if e.get("job") == str(self.jid)]

    # -- the coordinator and the workers -----------------------------------------
    def lose(self):
        self.losses.append([self.mon.now(), None])

    def regain(self, after):
        for w in self.losses:
            if w[1] is None:
                w[1] = self.mon.now() + after

    def kill_coordinator(self):
        before = self.rows()
        self.facts["stored_before_kill"] = before
        self.run.signal_proc(self.run.coord, signal.SIGKILL, "kill coordinator")
        self.outages.append([self.mon.now(), None])
        self.lose()
        self.fault("kill-coordinator", stored_before=before)

    def restart_coordinator(self):
        label = "after-kill" if len(self.outages) == 1 else f"after-kill-{len(self.outages)}"
        self.facts["stored_after_kill"] = stored(os.path.join(self.run.copy_state(label), "state.db"), self.jid)
        self.run.start_coordinator()
        self.outages[-1][1] = self.mon.now()
        if self.stops and judges.void_from(dict(outages=self.outages), self.stops[-1]) is not None:
            self.states = None  # the service runs again: what it was at that stop says nothing any more
        self.regain(30_000)  # workers reconnect and the replicas are placed again
        self.fault("restart-coordinator")

    def kill_worker(self, name):
        p = self.run.workers.pop(name)
        v = self.obs.poll()
        if not any(r["worker"] == name and r["status"] == "running" for r in (v or {}).get("replicas", [])):
            self.missed(f"worker {name} held no replica when it was killed")
        self.killed_workers.add(p.pid)
        self.lose()
        before = self.rows()
        self.run.signal_proc(p, signal.SIGKILL, f"kill {name}")
        self.fault("kill-worker", name, stored_before=before)

    def note_orphans(self):
        """The replica processes that outlive their killed worker by 500 ms."""
        time.sleep(0.5)
        self.orphans |= {r["pid"] for r in self.mon.sample() if r["ppid"] in self.killed_workers and r["gone"] is None}

    # -- stopping the service ------------------------------------------------------
    def stop(self, expect=None):
        """Asks for the stop and returns at once; stopped() waits for its answer. `expect` is the state the replicas
        must be in; a stop that is repeated while the first one counts has none."""
        if self.states is None:
            self.states = self.replica_states()
        if expect and set(self.states.values()) != {expect}:
            self.missed(f"at the stop the replicas were {self.states}, not all {expect}")
        self.fault("stop", states=self.states)
        rec = dict(asked=self.mon.now(), answered=None, ok=False, saved=None)
        self.stops.append(rec)

        def ask():
            rc, doc = self.run.cmesh("service", "stop", "--json", str(self.jid))
            rec.update(answered=self.mon.now(), ok=rc == 0, exit=rc, error=(doc or {}).get("error"))
        self.stopping = threading.Thread(target=ask, daemon=True)
        self.stopping.start()

    def stopped(self, limit=30):
        self.stopping.join(limit)
        rec = self.stops[-1]
        if rec["answered"] is None:
            raise RuntimeError(f"cmesh service stop did not answer within {limit} s")
        rec["saved"] = self.rows()["cancelled"]
        self.fault("stop-answered", **{k: rec[k] for k in ("exit", "error", "saved")})
        return rec["ok"]

    def stop_fails(self, expect):
        """A stop while the disk is held: its client must be told that it failed, and the disk must not have it."""
        self.stop(expect)
        ok = self.stopped()
        if ok or self.stops[-1]["saved"] is not False or not any(logged(self.run, line) for line in REFUSED):
            self.missed("the stop was saved, or the coordinator did not log that the disk refused it")

    def still_unsaved(self):
        """Just before a crash: is the disk still without the stop?"""
        self.stops[-1]["saved"] = self.rows()["cancelled"]
        if self.stops[-1]["saved"] is not False:
            self.missed("the stop was saved before the coordinator was killed")

    def stop_saved(self):
        if not self.stopped() or self.stops[-1]["saved"] is not True:
            self.missed("the repeated stop was not saved")

    def replica_states(self):
        """{index: state} from the process table and the job view, never from `restarts` (judges.replica_bounds)."""
        v, out = self.obs.poll() or {}, {}
        runs = self.mon.sample()
        sent = {e.get("index") for e in self.assigns()}
        for r in v.get("replicas", []):
            i = r["index"]
            mine = [p for p in runs if p["index"] == i]
            last = max(mine, key=lambda p: (p["start"], p["attempt"]), default=None)
            live = last is not None and last["gone"] is None
            state = {(True, "running"): "running", (False, "pending"): "due"}.get((live, r["status"]))
            if state is None and not mine and r["status"] == "running" and str(i) not in sent:
                state = "held"
            out[str(i)] = state
        return out

    # -- the end ----------------------------------------------------------------------
    def settle(self, limit=60, quiet=3):
        """Until every replica is ready and none has started for a few seconds."""
        end, since, last = time.monotonic() + limit, None, None
        while time.monotonic() < end:
            v, n = self.obs.poll(), len(self.mon.sample())
            ok = v and all(r["status"] == "running" and r["replica"] == "ready" for r in v["replicas"])
            since = (since or time.monotonic()) if ok and n == last else None
            last = n
            if since and time.monotonic() - since >= quiet:
                return
            time.sleep(TICK)
        self.missed(f"the replicas were not all ready again within {limit} s")

HEALTH = dict(interval=1, threshold=3, start_period=2)

def replica_command(s, m):
    """The replica records its worker's pid under its own index, attempt and pid. The path in its command line lets the
    harness recognise it in the process table."""
    record = f"echo $PPID > {m}/pid-$CMESH_TASK_INDEX-$CMESH_ATTEMPT-$$"
    if s["probe"] == "tcp":
        os.makedirs(os.path.join(m, "www"), exist_ok=True)
        return f"{record}; exec python3 -m http.server {{port}} --bind 127.0.0.1 --directory {m}/www"
    if s.get("exits"):
        return f"{record}; sleep 0.5; exit 1"
    return f"{record}; sleep 100000; :"

# ---------------------------------------------------------------------------
# Scenarios: one function each, named as the Chronos files under rust/differential/1.7.0/
# ---------------------------------------------------------------------------

SCENARIOS = {}

def scenario(does, workers=("n2", "n3"), slots=2, replicas=1, probe=None, max_backoff=300, mapping=TIMED, **extra):
    def add(f):
        name = f.__name__.replace("_", "-")
        SCENARIOS[name] = dict(name=name, file=name + ".json", play=f, does=does, workers=list(workers), slots=slots,
                               replicas=replicas, probe=probe, max_backoff=max_backoff, mapping=mapping, **extra)
        return f
    return add

def begin(x, *options):
    """The timed scenarios: every worker joins, and the service is submitted at tick 5."""
    x.join(*x.s["workers"])
    x.start_clock()
    x.until(5)
    x.submit(*options)

# -- rc.3's seven (ComputeMesh draft PR #17): no health check, or an exec one whose outcome a file decides. Each lasts
# until its horizon.

@scenario("SIGKILL of the replica process of slot 0 at tick 100", replicas=2, max_backoff=60)
def replica_crash(x):
    begin(x)
    x.until(100)
    x.kill_replica(0)
    x.until(600)

@scenario("the replica exits with code 1 half a second after each start; --max-backoff 30", max_backoff=30, exits=True)
def replica_crash_loop(x):
    begin(x)
    x.until(600)

@scenario("the replica's exec health check fails from tick 100 to 200", probe="exec", max_backoff=60)
def replica_unhealthy(x):
    begin(x)
    x.until(100)
    x.health_fail(0)
    x.until(200)
    x.health_pass(0)
    x.until(400)

@scenario("SIGKILL of worker n2 at tick 100; it is started again at tick 200", replicas=2, max_backoff=60)
def replica_worker_kill(x):
    begin(x)
    x.until(100)
    x.kill_worker("n2")
    x.note_orphans()
    x.until(200)
    x.run.start_worker("n2")
    x.regain(5000)
    x.fault("restart-worker", "n2")
    x.until(600)

@scenario("SIGKILL of the coordinator at tick 100; it starts again on its state directory and port at tick 140",
          replicas=2, max_backoff=60)
def replica_coordinator_restart(x):
    begin(x)
    x.until(100)
    x.kill_coordinator()
    x.until(140)
    x.restart_coordinator()
    x.until(600)

@scenario("a TCP relay in front of n2 stops forwarding from tick 100 to 170, past its 15 s eviction; both replicas' exec "
          "checks fail from ticks 130 and 135 to 300", replicas=2, probe="exec", max_backoff=60, relayed=["n2"])
def replica_stale_report(x):
    begin(x)
    x.until(100)
    x.run.relay.set(False)
    x.lose()
    x.fault("partition", "n2")
    x.until(130)
    x.health_fail(0)
    x.until(135)
    x.health_fail(1)
    x.until(170)
    x.run.relay.set(True)
    x.regain(20_000)  # the worker's session may only now find out it was evicted, and end its replicas
    x.fault("heal", "n2")
    x.until(300)
    x.health_pass(0)
    x.health_pass(1)
    x.until(700)

@scenario("cmesh service stop at tick 100", replicas=2, probe="exec", max_backoff=60)
def service_stop(x):
    begin(x)
    x.until(100)
    x.stop("running")
    x.stopped()
    x.until(400)

# -- rc.9's twelve (ComputeMesh draft PR #32): python3 -m http.server with --health tcp. Each lasts until its replicas
# have been ready and unchanged for 3 s, or until 8 s after its stop.

@scenario("SIGKILL of the replica process of slot 0 at ticks 60 and 120", replicas=2, probe="tcp")
def service_replica_exit(x):
    begin(x)
    for t in (60, 120):
        x.until(t)
        x.kill_replica(0)
    x.settle()

@scenario("SIGKILL of worker n2, which runs the replica, at tick 60; it is not started again", slots=1, probe="tcp")
def service_worker_kill(x):
    begin(x)
    x.until(60)
    x.kill_worker("n2")
    x.note_orphans()
    x.settle()

@scenario("the CM13-04 control: SIGKILL of the coordinator (--durable-fsync) at tick 80, after the replica's running row "
          "has committed, and a restart at tick 90", workers=["n2"], probe="tcp", durable=True)
def service_coordinator_kill_after_commit(x):
    begin(x)
    x.until(80)
    if len(x.running_rows()) != 1:
        x.missed("the replica's running row was not committed before the kill")
    x.kill_coordinator()
    x.until(90)
    x.restart_coordinator()
    x.settle()

def stop_after_exits(x, exits, state):
    begin(x)
    for t in exits:
        x.until(t)
        for slot in range(x.s["replicas"]):
            x.kill_replica(slot)
    x.until(184)
    x.stop(state)
    x.stopped()
    time.sleep(8)  # twice the backoff the stop interrupted

@scenario("SIGKILL of the replica process at ticks 60, 120 and 180; cmesh service stop at tick 184, 1 s into its 4 s "
          "backoff", workers=["n2"], probe="tcp")
def service_stop_during_backoff(x):
    stop_after_exits(x, (60, 120, 180), "due")

@scenario("SIGKILL of both replica processes at ticks 60, 120 and 180; cmesh service stop at tick 184, while both wait "
          "out their backoff", workers=["n2"], replicas=2, probe="tcp")
def service_two_replicas_backoff(x):
    stop_after_exits(x, (60, 120, 180), "due")

@scenario("the control: SIGKILL of the replica process at ticks 60 and 120; cmesh service stop at tick 184, while its "
          "third start runs", workers=["n2"], probe="tcp")
def service_stop_while_running(x):
    stop_after_exits(x, (60, 120), "running")

@scenario("CM13-06: n2's workspaces/ directory is read-only (chmod 0500) until tick 85, so every attempt fails before its "
          "process starts; --max-backoff 4", workers=["n2"], slots=1, probe="tcp", max_backoff=4)
def service_start_fails(x):
    x.join("n2")
    ws = os.path.join(x.run.work, "w-n2", "workspaces")
    if not wait_for(lambda: os.path.isdir(ws), 5, 0.05):
        raise RuntimeError(f"{ws} was not created by the worker")
    os.chmod(ws, 0o500)
    if os.access(ws, os.W_OK):
        raise RuntimeError("run this scenario as an ordinary user: root ignores the read-only directory it depends on")
    x.start_clock()
    x.fault("workspaces-read-only", "n2")
    inp = os.path.join(x.run.markers, "input.txt")
    with open(inp, "w") as f:
        f.write("CM13-06 input\n")
    x.until(5)
    x.submit("--input", inp)
    x.until(85)
    if x.mon.sample():
        x.missed("a replica process started while workspaces/ was read-only")
    x.facts["unspawned"] = x.assigns()
    if len(x.facts["unspawned"]) < 2:
        x.missed("fewer than two attempts were dispatched while workspaces/ was read-only")
    os.chmod(ws, 0o700)
    x.fault("workspaces-writable", "n2")
    x.settle()

def begin_held(x):
    """The held-commit scenarios: the service is submitted with no worker connected, the disk is held, and n2 joins. The
    replica is dispatched to n2 in memory, but its start record, and so its Assign, waits for the disk."""
    x.start_clock()
    x.submit()
    x.hold()
    x.join("n2")
    x.dispatched("n2")
    if x.running_rows():
        x.missed("the replica's start record was committed although the disk was held")

@scenario("CM13-04: the disk is held while the replica is dispatched; 2 s later, SIGKILL of the coordinator "
          "(--durable-fsync) before the start record commits; the disk is released and the coordinator starts again",
          workers=["n2"], probe="tcp", durable=True, heartbeat_timeout=4, mapping=HELD)
def service_coordinator_kill_before_commit(x):
    begin_held(x)
    time.sleep(2)
    if x.running_rows() or x.assigns() or x.mon.sample():
        x.missed("the start was committed, sent or begun before the kill")
    x.kill_coordinator()
    x.release()
    x.restart_coordinator()
    x.settle()

def before_start(x):
    """Lets the start record commit while the relay keeps the Assign from n2."""
    x.run.relay.set(False)
    x.fault("relay-hold", "n2")
    x.release()
    if not wait_for(x.running_rows, 4, 0.05):
        x.missed("the start record did not commit after the disk was released")
    if not wait_for(x.assigns, 4, 0.05):
        x.missed("the coordinator did not log the Assign before the fault")
    time.sleep(0.2)  # let the Assign reach the relay
    if x.mon.sample():
        x.missed("the replica started before the fault")
    if not x.run.relay.held_bytes:
        x.missed("the relay held no bytes from the coordinator when the fault came")

def relay_drop(x):
    x.run.relay.drop()
    x.fault("relay-drop", "n2", dropped_bytes=x.run.relay.dropped_bytes)

@scenario("the window CM13-04's fix leaves open: once the start record has committed and its Assign is logged, but is held "
          "by a TCP relay in front of n2, SIGKILL of the coordinator (--durable-fsync); the relay drops what it held and "
          "the coordinator starts again", workers=["n2"], probe="tcp", durable=True, relayed=["n2"], mapping=HELD)
def service_coordinator_kill_before_start(x):
    begin_held(x)
    before_start(x)
    x.kill_coordinator()
    relay_drop(x)
    x.restart_coordinator()
    x.settle()

@scenario("the same window for a lost worker: n3 joins after the dispatch to n2; once the start record has committed and "
          "its Assign is held by the relay, SIGKILL of n2, which is not started again", slots=1, probe="tcp",
          durable=True, relayed=["n2"], mapping=HELD)
def service_worker_kill_before_start(x):
    begin_held(x)
    x.join("n3")
    before_start(x)
    x.kill_worker("n2")
    relay_drop(x)
    x.note_orphans()
    x.settle()

@scenario("n3 joins after the dispatch to n2; SIGKILL of n2 while the start record still waits for the disk, which is then "
          "released; n2 is not started again", slots=1, probe="tcp", durable=True, mapping=HELD)
def service_worker_kill_while_committing(x):
    begin_held(x)
    x.join("n3")
    if x.running_rows() or x.assigns():
        x.missed("the start was committed or sent before the kill")
    x.kill_worker("n2")
    x.note_orphans()
    x.release()
    x.settle()

@scenario("both start records fail to commit: the disk is held for 12 s after the dispatch, past the persister's 5 s "
          "wait, then released; once both replicas are ready, SIGKILL of slot 0's process, then of slot 1's",
          replicas=2, probe="tcp", durable=True, mapping=HELD)
def service_commit_fails(x):
    x.start_clock()
    x.submit()
    x.hold()
    x.join("n2", "n3")
    x.dispatched(None, replicas=2)
    time.sleep(12)
    if not logged(x.run, FAILED_START):
        x.missed("no start record failed to commit while the disk was held")
    if x.assigns() or x.mon.sample():
        x.missed("a replica was started although its start record had not committed")
    x.release()
    for slot in (0, 1):
        x.ready()
        time.sleep(2)
        x.kill_replica(slot)
        time.sleep(1)
    x.settle()

# -- Four of Chronos ADR-0065, all with the exec check.

@scenario("the disk is held and n2 joins; 1.75 s after the dispatch, while the start record waits for the disk, cmesh "
          "service stop; 1 s later the disk is released", workers=["n2"], probe="exec", mapping=HELD)
def service_stop_while_held(x):
    begin_held(x)
    time.sleep(1.75)
    x.stop("held")
    time.sleep(1)
    if x.stops[-1]["answered"] is not None:
        x.missed("the stop was answered while the disk was held")
    if logged(x.run, FAILED_START):
        x.missed("the start record failed to commit before the disk was released")
    x.release()
    x.stopped()
    x.until(400)

@scenario("the exec check fails from tick 100; once the replica was ended for it and waits to start again, SIGKILL of the "
          "coordinator; 2 s later it starts again, and 1.25 s after that the check passes", probe="exec",
          mapping=FOLLOWS)
def replica_unhealthy_coordinator_restart(x):
    begin(x)
    x.until(100)
    x.health_fail(0)
    x.wait_killed(0)
    time.sleep(0.1)  # its end is saved before the crash, as in the model
    if x.running_rows():
        x.missed("the replica's end was not saved before the crash")
    x.kill_coordinator()
    time.sleep(2)
    x.restart_coordinator()
    time.sleep(1.25)
    x.health_pass(0)
    x.until(400)

@scenario("the exec check fails from tick 100; once the replica was ended for it and waits to start again, the disk is "
          "held; 9 s later the check passes; a start record fails to commit (1.7.0 waits 5 s for the disk, 1.3.0 twice), and "
          "1.75 s after both the disk is released", probe="exec", mapping=FOLLOWS)
def replica_unhealthy_commit_held(x):
    begin(x)
    x.until(100)
    x.health_fail(0)
    x.wait_killed(0)
    x.hold()
    if x.running_rows():
        x.missed("the replica's end was not saved before the disk was held")
    n, held = len(x.mon.sample()), time.monotonic()
    time.sleep(9)
    x.health_pass(0)
    if not wait_for(lambda: logged(x.run, FAILED_START), max(0.1, held + 20 - time.monotonic()), 0.1):
        x.missed("the start record did not fail to commit while the disk was held")
    time.sleep(1.75)
    if len(x.mon.sample()) != n:
        x.missed("a replica was started although its start record had not committed")
    x.release()
    x.until(400)

# -- Finding C1-1 and its repair (Chronos ADR-0078): a stop that the disk refuses. Times count from the hold, so that the
# disk is released while the repaired persister is at the same point of its retries as in the model.

def lost_stop(x, release, crash, kept):
    """The disk is held, the service is stopped 2.5 s later, the disk is released, and the coordinator is killed and
    started again. `kept`: must the end of the replicas have been saved by a later retry (1.7.0 only)?"""
    begin(x)
    x.until(50)
    x.ready(1)
    x.hold()
    x.held(10)
    x.stop_fails("running")
    x.held(release)
    x.release()
    if crash:
        x.held(crash)
        retried_save(x, kept)
        x.still_unsaved()
        restart(x)

def retried_save(x, kept):
    """Did the release meet the persister where it should? Only 1.7.0 retries, so only it can say."""
    if x.run.cfg["version"] == "1.7.0" and bool(logged(x.run, SAVED_LATER)) != kept:
        x.missed("the changes were " + ("not " if kept else "") + "saved by a later retry")

def restart(x):
    x.kill_coordinator()
    time.sleep(2.5)
    x.restart_coordinator()

@scenario("with the replica ready, the disk is held; 2.5 s later cmesh service stop, which fails; 11.5 s after the stop, "
          "while the coordinator tries again to save the replica's end, the disk is released; 8.5 s later SIGKILL of the "
          "coordinator, which starts again after 2.5 s", workers=["n2"], probe="exec", mapping=FROM_HOLD)
def service_stop_not_saved(x):
    lost_stop(x, 56, 90, True)
    time.sleep(60)

@scenario("as service-stop-not-saved with two replicas", workers=["n2"], replicas=2, probe="exec", mapping=FROM_HOLD)
def service_stop_not_saved_two_replicas(x):
    lost_stop(x, 56, 90, True)
    time.sleep(60)

@scenario("as service-stop-not-saved, but the disk is released 6.5 s after the stop, while the replica's end still waits "
          "for its first attempt", workers=["n2"], probe="exec", mapping=FROM_HOLD)
def service_stop_not_saved_short_hold(x):
    lost_stop(x, 36, 90, False)
    time.sleep(60)

@scenario("as service-stop-not-saved, but the disk is held until the coordinator is dead: SIGKILL 15 s after the hold, "
          "release 1 s later, start 1.5 s after that", workers=["n2"], probe="exec", mapping=FROM_HOLD)
def service_stop_not_saved_killed_while_held(x):
    begin(x)
    x.until(50)
    x.ready(1)
    x.hold()
    x.held(10)
    x.stop_fails("running")
    x.held(60)
    x.still_unsaved()
    if [r["status"] for r in x.rows()["tasks"]] != ["running"]:
        x.missed("the replica's end was saved before the coordinator was killed")
    x.kill_coordinator()
    time.sleep(1)
    x.release()
    time.sleep(1.5)
    x.restart_coordinator()
    time.sleep(60)

@scenario("as service-stop-not-saved, but the stop is repeated 3.5 s after the disk is released, and saved; 5 s later "
          "SIGKILL of the coordinator, which starts again after 2.5 s", workers=["n2"], probe="exec", mapping=FROM_HOLD)
def service_stop_not_saved_again_in_time(x):
    lost_stop(x, 56, None, True)
    x.held(70)
    retried_save(x, True)
    x.stop()
    x.stop_saved()
    x.held(90)
    restart(x)
    time.sleep(45)

@scenario("service-stop-not-saved; 17.5 s after the restart, with the replica ready again, the stop is repeated and saved; "
          "10 s later SIGKILL of the coordinator, which starts again after 2.5 s", workers=["n2"], probe="exec",
          mapping=FROM_HOLD)
def service_stop_not_saved_again_after_restart(x):
    lost_stop(x, 56, 90, True)
    time.sleep(12)
    x.ready(5)
    x.held(170)
    x.stop("running")
    x.stop_saved()
    x.held(210)
    restart(x)
    time.sleep(30)

@scenario("service-stop-not-saved; 22.5 s after the restart, with the replica ready again, SIGKILL of the coordinator "
          "once more, which starts again after 2.5 s", workers=["n2"], probe="exec", mapping=FROM_HOLD)
def service_stop_not_saved_second_restart(x):
    lost_stop(x, 56, 90, True)
    time.sleep(12)
    x.ready(10)
    x.held(190)
    restart(x)
    time.sleep(45)

@scenario("SIGKILL of the replica process at ticks 60, 120 and 180; once the third end is saved the disk is held, and "
          "0.25 s later, inside the 4 s backoff, cmesh service stop, which fails; the disk is released 8 s after the hold, "
          "and 6.25 s later SIGKILL of the coordinator, which starts again after 2.5 s", workers=["n2"], probe="exec",
          mapping=FROM_HOLD)
def service_stop_not_saved_during_backoff(x):
    begin(x)
    for t in (60, 120, 180):
        x.until(t)
        x.kill_replica(0)
    x.wait_killed(0, 2)
    time.sleep(0.1)
    if x.running_rows():
        x.missed("the replica's end was not saved before the disk was held")
    x.hold()
    x.held(1)
    x.stop_fails("due")
    x.held(32)
    x.release()
    x.held(57)
    x.still_unsaved()
    restart(x)
    time.sleep(45)

@scenario("the service is submitted with no worker connected, the disk is held, and n2 joins; 2.75 s after the dispatch, "
          "while the start record waits for the disk, cmesh service stop, which fails; 0.75 s after its answer the disk is "
          "released; 10 s later SIGKILL of the coordinator, which starts again after 2.5 s", workers=["n2"], probe="exec",
          mapping=HELD)
def service_stop_not_saved_before_its_start(x):
    begin_held(x)
    time.sleep(2.75)
    x.stop_fails("held")
    time.sleep(0.75)
    if x.mon.sample() or x.assigns():
        x.missed("a replica was started although its start record had not committed")
    x.release()
    time.sleep(10)
    x.still_unsaved()
    restart(x)
    time.sleep(45)

# ---------------------------------------------------------------------------
# A run from start to observation
# ---------------------------------------------------------------------------

def outcome_of(jid, view):
    letter = dict(pending="P", running="R", succeeded="S", failed="F", cancelled="C")
    return f"{jid}:" + "".join(letter.get(r["status"], "?") for r in sorted(view["replicas"], key=lambda r: r["slot"]))

def play(run, s):
    """Runs one scenario and returns what an observation holds."""
    x = Service(run, s)
    run.start_coordinator()
    try:
        s["play"](x)
    finally:
        x.release()
    if x.states is None:
        x.states = x.replica_states()
    # What ends the watching: from here on the harness itself stops things.
    samples = x.obs.finish()
    procs = x.mon.finish()
    ended = x.mon.now()
    final = next((v for v in reversed(samples) if not v.get("error")), None)
    if final is None or samples[-1].get("error"):
        raise RuntimeError("the coordinator did not answer at the end")
    for r in procs:
        r["end"] = None if r["gone"] is None else min((r["last"] or r["start"]) + 50, r["gone"])
    x.regain(0)
    for w in x.losses:
        w[1] = ended if w[1] is None else min(w[1], ended)
    if not any(judges.void_from(dict(outages=x.outages), y) is None for y in x.stops):
        run.cmesh("service", "stop", "--json", str(x.jid))
        time.sleep(1)
    run.stop_all()
    if run.relay:
        run.relay.close()
    leftovers = kill_ours([r["pid"] for r in procs], run.markers, run.log)
    final_rows = stored(os.path.join(run.copy_state("final"), "state.db"), x.jid)

    dispatches = lease_events(run, x.jid)
    t0 = x.facts["t0_wall_ms"]
    record = dict(
        scenario=s["name"], replicas=s["replicas"], max_backoff=s["max_backoff"],
        health=HEALTH if s["probe"] == "exec" else None, samples=samples, lists=x.obs.lists, workers=x.obs.workers,
        runs=procs, failed_commits=[t - t0 for t in logged(run, FAILED_START)],
        unspawned=[dict(index=int(e["index"]), start=e["wall_ms"] - t0) for e in x.facts.pop("unspawned", [])],
        stops=x.stops, outages=x.outages, losses=x.losses, worker_killed=bool(x.killed_workers),
        fails=[[i, a, ended if b is None else b] for i, a, b in x.fails], end=ended)
    with open(os.path.join(run.bundle, "record.json"), "w") as f:
        json.dump(record, f, sort_keys=True)
        f.write("\n")

    props, why, health_kills = judges.judge(record)
    started = {}
    for r in procs:
        started[str(r["index"])] = started.get(str(r["index"]), 0) + 1
    bounds = judges.replica_bounds(x.states, started, dispatches)
    props["s3c-restart-bound"] = judges.s3c(final["restarts"], bounds, s["replicas"])
    on = {str(r["index"]): r for r in final["replicas"]}
    latest = {r["index"]: r["pid"] for r in sorted(procs, key=lambda r: (r["start"], r["attempt"]))}
    # A live process that is not the running replica's latest start is one the coordinator no longer knows.
    unknown = {r["pid"] for r in procs if r["gone"] is None
               and not (on[str(r["index"])]["status"] == "running" and latest[r["index"]] == r["pid"])}
    orphans = x.orphans | (unknown if x.killed_workers else set())
    props["h4-no-orphans"] = "not_exercised" if not x.killed_workers else "fail" if orphans else "pass"
    if x.outages:
        rise = all(b > a for a, b in zip(run.epochs, run.epochs[1:]))
        kept = len(final["replicas"]) == s["replicas"]
        props["h3-acknowledged-survives-restart"] = "pass" if rise and kept else "fail"
    else:
        props["h3-acknowledged-survives-restart"] = "not_exercised"

    indices = {r["index"] for r in procs}
    spans = {i: [(r["start"], ended if r["end"] is None else r["end"]) for r in procs if r["index"] == i] for i in indices}
    overlapping = sum(1 for l in spans.values() if any(a[0] < b[1] and b[0] < a[1]
                                                       for n, a in enumerate(l) for b in l[n + 1:]))
    meas = dict(services=1, runs_started=len(procs), replica_starts=len(procs), replica_runs=len(procs),
                tasks_run=len(indices), reruns=len(procs) - len(indices), overlapping_tasks=overlapping,
                orphaned_runs=len(orphans), restarts=len(x.outages), service_restarts=final["restarts"],
                reported_restarts=final["restarts"],
                unstarted_dispatches=sum(1 for d in dispatches if not d["started"]))
    if health_kills is not None:
        meas["health_kills"] = health_kills
    if record["unspawned"]:
        meas["not_started_attempts"] = len(record["unspawned"])
    x.facts.update(
        job=x.jid, epochs=run.epochs, faults=x.faults, stops=x.stops, reasons=why, final=final, bounds=bounds,
        ended_ms=ended, polls=len(samples), failed_polls=sum(1 for v in samples if v.get("error")),
        replica_processes=procs, dispatches=dispatches, commit_to_spawn=classify_faults(x.faults, dispatches),
        failed_start_records_ms=record["failed_commits"], outages=x.outages, losses=x.losses, fails=record["fails"],
        stored_final=final_rows, leftover_replica_processes_killed=leftovers, orphans=sorted(orphans))
    what = {"tcp": "python3 -m http.server on a --port, --health tcp", None: "a shell that sleeps, no health check",
            "exec": "a shell that sleeps, --health exec: every 1 s, threshold 3, start period 2 s"}[s["probe"]]
    if s.get("exits"):
        what = "a shell that exits, no health check"
    return dict(outcome=outcome_of(x.jid, final), properties=props, measurements=meas, volatile=x.facts,
                injected=[f"a service of {s['replicas']} replica(s) ({what}) on {len(s['workers'])} cmesh worker "
                          f"process(es) of {s['slots']} slots", s["does"]], inconclusive=x.inconclusive)

# ---------------------------------------------------------------------------
# Observation files and the command line
# ---------------------------------------------------------------------------

def scenario_hash(name):
    """The SHA-256 of the Chronos scenario file, as SCENARIOS.sha256 lists it."""
    with open(SCENARIO_HASHES) as f:
        listed = dict(reversed(l.split()) for l in f if l.strip() and not l.startswith("#"))
    return listed[SCENARIOS[name]["file"]]

def integers_only(x):
    """Chronos reads integers only, inside `volatile` too."""
    if isinstance(x, dict):
        return {str(k): integers_only(v) for k, v in x.items()}
    if isinstance(x, list):
        return [integers_only(v) for v in x]
    if isinstance(x, float):
        raise ValueError(f"non-integer {x}")
    return x

def settle_status(facts):
    """A run that missed its moment hands Chronos no result: what it saw is kept beside the observation, so that no
    comparison can count it as an agreement."""
    if not facts["inconclusive"]:
        return "success"
    facts["volatile"]["seen"] = {k: facts[k] for k in ("outcome", "properties", "measurements")}
    facts.update(outcome=None, properties={}, measurements={})
    return "inconclusive"

def write_observation(path, name, run_no, facts, harnessrev, status, host, binary, revision):
    s = SCENARIOS[name]
    with open(path, "w") as f:
        json.dump({
            "schema": "chronos-observation/1", "evidence_class": OBSERVED_CLASS, "name": f"{name}-run{run_no}-observed",
            "system": {"name": "computemesh", "revision": revision},
            "harness": {"name": HARNESS_NAME, "revision": harnessrev},
            "scenario": {"file": s["file"], "sha256": scenario_hash(name)},
            "time_mapping": s["mapping"], "injected": facts["injected"],
            "runs": [{"run": 1, "outcome": facts["outcome"], "properties": facts["properties"],
                      "measurements": facts["measurements"]}],
            "volatile": integers_only(dict(facts["volatile"], run_status=status, harness_run=run_no, host=host,
                                           inconclusive_because=facts["inconclusive"], binary=binary,
                                           written=now_iso())),
        }, f, indent=1, sort_keys=True)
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

def cmd_run(a):
    binfo = read_buildinfo(a.buildinfo)
    verify_candidate(a, binfo)
    version = binfo.get("version")
    if REVISIONS.get(version) is None or binfo.get("commit") != REVISIONS[version]:
        sys.exit(f"the buildinfo names {version} at {binfo.get('commit')}, not one of {REVISIONS}")
    harnessrev, host = harness_revision(), " ".join(platform.uname()[i] for i in (0, 2, 4))
    s = SCENARIOS[a.scenario]
    sdir = os.path.join(a.out, a.scenario)
    os.makedirs(sdir, exist_ok=True)
    done = [int(m.group(1)) for d in os.listdir(sdir) for m in [re.fullmatch(r"run-(\d+)", d)] if m]
    first = max(done, default=0) + 1
    for run_no in range(first, first + a.runs):
        binary = verify_candidate(a, binfo)
        bundle = os.path.join(sdir, f"run-{run_no}")
        os.makedirs(bundle)
        run = Run(dict(bin=a.bin, version=version, slots=s["slots"], durable_fsync=s.get("durable", False),
                       heartbeat_timeout=s.get("heartbeat_timeout")), bundle)
        print(f"[{now_iso()}] {a.scenario} run {run_no} ...", flush=True)
        try:
            facts = play(run, s)
            status = settle_status(facts)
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
            f.write(status + "\n" + "".join(f"inconclusive: {why}\n" for why in facts["inconclusive"]))
        write_observation(os.path.join(bundle, "observation.json"), a.scenario, run_no, facts, harnessrev, status, host,
                          binary, REVISIONS[version])
        print(f"    {status}: outcome={facts['outcome']} props={facts['properties']} meas={facts['measurements']} "
              f"{facts['volatile'].get('reasons') or ''} {facts['inconclusive'] or ''}", flush=True)
        time.sleep(1)

def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--bin", required=True)
    r.add_argument("--buildinfo", required=True, help="the release's .buildinfo for this host")
    r.add_argument("--tarball", required=True, help="the release archive the binary was unpacked from")
    r.add_argument("--sums", required=True, help="the release's SHA256SUMS")
    r.add_argument("--out", required=True)
    r.add_argument("--scenario", required=True, choices=sorted(SCENARIOS))
    r.add_argument("--runs", type=int, default=1)
    sub.add_parser("list")
    a = ap.parse_args()
    if a.cmd == "run":
        a.out = os.path.abspath(a.out)
        cmd_run(a)
    else:
        for n, s in SCENARIOS.items():
            print(f"{n:40} {s['does']}")

if __name__ == "__main__":
    main()
