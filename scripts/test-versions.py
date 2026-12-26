#!/usr/bin/env python3
"""Tests a cmesh binary together with released ones.

    scripts/test-versions.py [--new target/debug/cmesh] [--old 1.5.1=PATH ...]

For every old version, with real processes on this machine:

  * each mix of old and new coordinator, worker and client: what all of them
    have works, and what one of them lacks is refused, waits or is not shown,
    but never runs as something else;
  * one state directory that goes from the old version to the new one and
    back, with finished, waiting and running jobs, while a worker of the old
    version stays connected.

Without --old it tests against RELEASES, downloaded with install.sh (which
checks their checksums) into --cache. Exit code 0: everything passed. Needs
Python 3.9 and Linux or macOS.
"""

import argparse
import concurrent.futures
import contextlib
import json
import os
import random
import re
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import traceback
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# The last release of every 1.x that has binaries (1.0 has none). Add each
# new release here; `check_releases` fails if one is missing.
RELEASES = ["1.1.0", "1.2.3", "1.3.0", "1.4.1", "1.5.1", "1.6.0"]
# Its GitHub release is a draft, so nobody can download it.
BUILT_FROM_TAG = {"1.1.0"}

# Who needs which version for what (docs/protocol.md, features).
ARTIFACTS, TOKENS, DEPENDENCIES, GPUS = (1, 1), (1, 2), (1, 2), (1, 2)
SERVICES, ISOLATION, JSON, SCHEMA_4 = (1, 3), (1, 3), (1, 3), (1, 3)
SHOWS_ISOLATION, WAIT_REASONS, USAGE = (1, 4), (1, 6), (1, 6)

TERMINAL = ("succeeded", "failed", "cancelled")
used_ports, ports_lock = set(), threading.Lock()


class Binary:
    def __init__(self, path, label=None):
        self.path = str(Path(path).resolve())
        out = subprocess.run([self.path, "--version"], capture_output=True, text=True, check=True)
        self.version = out.stdout.split()[1]
        self.v = tuple(int(x) for x in self.version.split("-")[0].split(".")[:2])
        self.label = label or self.version

    def has(self, feature):
        return self.v >= feature


class Failed(Exception):
    pass


def free_port():
    # Below the range the system hands out, so nothing takes it while the
    # coordinator is down.
    with ports_lock:
        while True:
            port = random.randrange(20000, 30000)
            with socket.socket() as s:
                s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
                try:
                    s.bind(("127.0.0.1", port))
                except OSError:
                    continue
            if port not in used_ports:
                used_ports.add(port)
                return port


def alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False


class Mesh:
    """A coordinator, its workers and their clients in one directory."""

    def __init__(self, new, root):
        self.new = new
        self.dir = Path(root)
        self.port = free_port()
        self.addr = f"127.0.0.1:{self.port}"
        self.procs = []
        self.checks = 0
        self.failures = []
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("CMESH_")}
        # Nothing may touch the real ~/.computemesh.
        self.env.update(HOME=str(self.dir), CMESH_COORDINATOR=self.addr, CMESH_LOG="info")

    # -- processes ---------------------------------------------------------

    def spawn(self, binary, args, log, env=None):
        with open(self.dir / f"{log}.log", "ab") as out:
            p = subprocess.Popen(
                [binary.path, *args],
                stdout=out, stderr=out, stdin=subprocess.DEVNULL,
                cwd=self.dir, env={**self.env, **(env or {})},
            )
        self.procs.append(p)
        return p

    def coordinator(self, binary):
        log = self.dir / "coordinator.log"
        start = log.stat().st_size if log.exists() else 0
        # 1.0.0 does not say yet what is saved, nor why a job waits.
        self.is_1_0_0 = binary.version == "1.0.0"
        # Workers send a heartbeat every 3 s.
        self.coord = self.spawn(
            binary,
            ["coordinator", "--listen", self.addr, "--state-dir", "coord",
             "--heartbeat-timeout", "7"],
            "coordinator",
        )

        def up():
            if self.coord.poll() is not None:
                raise Failed(f"coordinator {binary.label} ended:\n{log.read_text()[start:]}")
            # The start-up banner comes last.
            return re.findall(r"sha256:[0-9a-f]{64}", log.read_text()[start:])

        found = self.until(f"coordinator {binary.label} is up", up)[0]
        creds = json.loads((self.dir / "coord/credentials.json").read_text())
        env = {
            "CMESH_FINGERPRINT": found,
            "CMESH_ADMIN_TOKEN": creds["admin_token"],
            "CMESH_WORKER_TOKEN": creds["worker_token"],
        }
        for key, value in env.items():
            if self.env.setdefault(key, value) != value:
                raise Failed(f"{key} changed under {binary.label}")

    def worker(self, binary, name, slots=2, tags=(), token=None):
        args = ["worker", "--slots", str(slots), "--name", name]
        for t in tags:
            args += ["--tag", t]
        if binary.has(ARTIFACTS):
            args += ["--state-dir", name]
        if binary.has(GPUS):
            args += ["--gpus", "1"]
        w = self.spawn(binary, args, name, {"CMESH_WORKER_TOKEN": token} if token else None)
        self.joined(name)
        return w

    def joined(self, name):
        self.until(f"worker {name} joined",
                   lambda: any(w["name"] == name for w in self.status()["workers"]))

    def left(self, name):
        self.until(f"worker {name} is gone",
                   lambda: all(w["name"] != name for w in self.status()["workers"]))

    def kill(self, p, sig=signal.SIGKILL):
        p.send_signal(sig)
        p.wait(20)
        self.procs.remove(p)

    def close(self):
        for p in reversed(self.procs):
            p.terminate()
        for p in self.procs:
            try:
                p.wait(10)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()

    # -- commands ----------------------------------------------------------

    def run(self, binary, *args, timeout=60):
        """Runs one client command: (exit code, stdout, stderr)."""
        try:
            p = subprocess.run(
                [binary.path, *map(str, args)], capture_output=True, text=True,
                stdin=subprocess.DEVNULL, cwd=self.dir, env=self.env, timeout=timeout,
            )
        except subprocess.TimeoutExpired:
            raise Failed(f"{binary.label}: cmesh {' '.join(map(str, args))}: no end after {timeout} s")
        return p.returncode, p.stdout, p.stderr

    def ok(self, binary, *args, **kw):
        code, out, err = self.run(binary, *args, **kw)
        if code != 0:
            raise Failed(f"{binary.label}: cmesh {' '.join(map(str, args))}: exit {code}\n{out}{err}")
        return out + err

    def doc(self, *args, binary=None):
        """The JSON document of a command, by default of the new client."""
        code, out, err = self.run(binary or self.new, *args, "--json")
        try:
            d = json.loads(out)
        except ValueError:
            raise Failed(f"cmesh {args} --json: exit {code}, no JSON: {out!r} {err!r}")
        if d["schema"] != "computemesh.cli/v1" or d["kind"] == "error":
            raise Failed(f"cmesh {args} --json: {d}")
        return d

    def status(self):
        return self.doc("status")

    def job(self, id):
        return self.doc("job", id, "--output")

    def last_job(self):
        """The number of the newest job; numbers are never reused."""
        return max((j["id"] for j in self.status()["jobs"]), default=0)

    def submit(self, binary, *args):
        """Submits a job and returns its number."""
        before = self.last_job()
        self.ok(binary, "submit", *args)
        after = self.last_job()
        if after != before + 1:
            raise Failed(f"submit {args}: job {after} after job {before}")
        return after

    # -- checks ------------------------------------------------------------

    def until(self, what, f, secs=40):
        end = time.monotonic() + secs
        while True:
            r = f()
            if r:
                return r
            if time.monotonic() > end:
                raise Failed(f"never happened: {what}")
            time.sleep(0.1)

    def check(self, what, ok, seen=""):
        self.checks += 1
        if not ok:
            self.failures.append(f"{what}: {str(seen)[:1500]}")

    def step(self, f, *args):
        """Runs one group of checks. The next one runs even if it fails."""
        try:
            f(*args)
        except Failed as e:
            self.failures.append(f"{f.__name__}: {e}")

    def finished(self, id, state="succeeded"):
        def done():
            d = self.job(id)["job"]
            return d["state"] in TERMINAL and (d["durable"] or self.is_1_0_0)
        self.until(f"job {id} finishes", done)
        d = self.job(id)
        self.check(f"job {id} {d['job']['name']} {state}", d["job"]["state"] == state, d)
        return d

    def refused(self, what, binary, *args):
        """The client says no, and no job came of it."""
        before = self.last_job()
        code, out, err = self.run(binary, *args)
        self.check(f"{what} is refused", code != 0 and "error" in err, (code, out, err))
        self.check(f"{what}: nothing was submitted", self.last_job() == before)

    def waits(self, what, id, reason):
        """The job is held back, with a reason, and never starts."""
        for _ in range(3):
            j = self.job(id)["job"]
            state = "pending" if self.is_1_0_0 else "blocked"
            self.check(f"{what} waits", j["state"] == state and j["running"] == 0, j)
            self.check(f"{what}: the reason", self.is_1_0_0
                       or re.search(reason, " ".join(j["blocked_reasons"])), j)
            time.sleep(0.3)
        self.ok(self.new, "cancel", id)
        self.finished(id, "cancelled")

    def files(self, d):
        d = self.dir / d
        return {str(p.relative_to(d)): p.read_bytes() for p in sorted(d.rglob("*")) if p.is_file()}

    def logs(self):
        """Nobody may crash or fail to understand another version."""
        for f in sorted(self.dir.glob("*.log")):
            bad = [l for l in f.read_text(errors="replace").splitlines()
                   if re.search(r"panicked|malformed|unknown variant|missing field|invalid type|"
                                r"unknown message|decod|corrupt", l)]
            self.check(f"nothing odd in {f.name}", not bad, "\n".join(bad[:5]))


# -- every mix of coordinator, worker and client ----------------------------

def mix(m, c, w, k):
    m.coordinator(c)
    m.worker(w, "w1")
    for f in (batch, failures, cancel, artifacts, dependencies, gpus, tokens, services,
              isolation, reasons, json_shapes, restarts):
        m.step(f, m, c, w, k)
    m.logs()


def batch(m, c, w, k):
    out = m.ok(k, "submit", "--wait", "-r", "0:4", "-n", "batch", "-e", "WORD=hi",
               "--", "echo $WORD-{i}; echo err-{i} >&2")
    d = m.finished(m.last_job())
    m.check("5 tasks ran", d["job"]["succeeded"] == 5, d)
    m.check("each has its output", [t["stdout_tail"] for t in d["tasks"]]
            == [f"hi-{i}\n" for i in range(5)], d)
    m.check("and its stderr", [t["stderr_tail"] for t in d["tasks"]]
            == [f"err-{i}\n" for i in range(5)], d)
    m.check("the client says so", "5" in out and "succeeded" in out, out)
    shown = m.ok(k, "job", d["job"]["id"], "--output")
    m.check("the client shows the output", all(f"hi-{i}" in shown for i in range(5)), shown)
    m.check("the client lists the job and the worker",
            all(x in m.ok(k, "status") for x in ("batch", "w1")))


def failures(m, c, w, k):
    code, out, err = m.run(k, "submit", "--wait", "--attempts", "2", "-n", "bad", "--", "exit 3")
    m.check("a failed job is no success", code != 0, (code, out, err))
    d = m.finished(m.last_job(), "failed")
    m.check("exit code and attempts",
            (d["tasks"][0]["exit_code"], d["tasks"][0]["attempts"]) == (3, 2), d)

    m.ok(k, "submit", "--wait", "-n", "second-try", "--",
         f"test -e {m.dir}/tried || {{ touch {m.dir}/tried; exit 1; }}")
    d = m.finished(m.last_job())
    m.check("the second attempt counts", d["tasks"][0]["attempts"] == 1, d)

    code, *_ = m.run(k, "submit", "--wait", "--attempts", "1", "--timeout", "1", "-n", "slow",
                     "--", "sleep 30")
    d = m.finished(m.last_job(), "failed")
    m.check("the timeout ended it",
            code != 0 and "timed out" in str(d["tasks"][0]["error"])
            and d["tasks"][0]["duration_ms"] < 10000, d)


def cancel(m, c, w, k):
    id = m.submit(k, "-n", "endless", "--", f"echo $$ > {m.dir}/pid; exec sleep 300")
    pid = int(m.until("the task runs", lambda: (m.dir / "pid").exists()
                      and (m.dir / "pid").read_text().strip()))
    m.ok(k, "cancel", id)
    m.finished(id, "cancelled")
    m.until("the cancelled process ends", lambda: not alive(pid), 15)
    code, *_ = m.run(k, "wait", id)
    # Up to 1.2.1 the client reported this as a success.
    m.check("a cancelled job is no success", code == 2 or not k.has((1, 3)), code)


def artifacts(m, c, w, k):
    if not k.has(ARTIFACTS):
        return
    data = {"a.txt": b"text\n", "sub/b.bin": random.randbytes(300_000), "sub/empty": b""}
    for name, content in data.items():
        (m.dir / "in" / name).parent.mkdir(parents=True, exist_ok=True)
        (m.dir / "in" / name).write_bytes(content)
    args = ["submit", "-n", "files", "-r", "0:1", "--input", "in", "--collect", "out/**",
            "--", "mkdir out && cp -R in out/t{i}"]
    if not c.has(ARTIFACTS):
        m.refused("a job with files", k, *args)
        return
    id = m.submit(k, *args[1:])
    if not w.has(ARTIFACTS):
        m.waits("a job with files", id, "needs artifact support")
        return
    m.finished(id)
    for who in {k.label: k, m.new.label: m.new}.values():
        m.ok(who, "fetch", id, "--out", f"got-{who.label}")
        want = {f"{i}/out/t{i}/{n}": b for i in range(2) for n, b in data.items()}
        got = m.files(f"got-{who.label}")
        m.check(f"client {who.label} fetches the same bytes", got == want, sorted(got))
    m.check("artifacts status", m.ok(k, "artifacts", "status"))


def dependencies(m, c, w, k):
    if not k.has(DEPENDENCIES):
        return
    if not c.has(DEPENDENCIES):
        m.refused("a job with a dependency", k, "submit", "--after", "1", "--", "echo x")
        return
    first = m.submit(k, "-n", "first", *(["--collect", "f"] if w.has(ARTIFACTS) else []),
                     "--", f"sleep 1; echo 1 > {m.dir}/order; echo data > f; rm -f {m.dir}/f")
    after = m.submit(k, "-n", "after", "--after", first, "--", f"cat {m.dir}/order")
    m.check("it is a dependency", m.job(after)["job"]["depends_on"] == [first])
    d = m.finished(after)
    m.check("it ran after the first", d["tasks"][0]["stdout_tail"] == "1\n", d)
    if w.has(ARTIFACTS):
        id = m.submit(k, "-n", "uses-files", "--inputs-from", first, "--", f"cat deps/{first}/0/f")
        d = m.finished(id)
        m.check("it got the files", d["tasks"][0]["stdout_tail"] == "data\n", d)
    bad = m.submit(k, "--attempts", "1", "--", "sleep 1; exit 1")
    never = m.submit(k, "--after", bad, "--", f"touch {m.dir}/never")
    m.finished(bad, "failed")
    d = m.finished(never, "cancelled")
    m.check("the reason is given", str(bad) in str(d["job"]["cancel_reason"]), d)
    m.check("it never ran", not (m.dir / "never").exists())


def gpus(m, c, w, k):
    if not k.has(GPUS):
        return
    args = ["-n", "gpu", "--gpus", "1", "--", "echo gpu=$CMESH_GPUS"]
    if not c.has(GPUS):
        m.refused("a GPU job", k, "submit", *args)
        return
    id = m.submit(k, *args)
    if not w.has(GPUS):
        m.waits("a GPU job", id, "needs 1 gpu")
        return
    d = m.finished(id)
    m.check("it got its device", d["tasks"][0]["stdout_tail"] == "gpu=0\n", d)


def tokens(m, c, w, k):
    if not k.has(TOKENS):
        return
    if not c.has(TOKENS):
        m.refused("a worker token", k, "token", "create", "--name", "one")
        return
    found = re.search(r"cmw_\S+", m.ok(k, "token", "create", "--name", "one"))
    if not found:
        raise Failed("no token was printed")
    p = m.worker(w, "w2", tags=["second"], token=found.group())
    m.check("its token is listed", "one" in m.ok(k, "token", "list"))
    seen = [x["token"] for x in m.status()["workers"] if x["name"] == "w2"]
    m.check("the worker is shown with it", seen and seen[0] and seen[0]["name"] == "one", seen)
    id = m.submit(k, "--require", "second", "--", "echo two")
    m.check("it takes jobs", m.finished(id)["tasks"][0]["worker"] == "w2")
    m.ok(k, "token", "revoke", "one")
    m.left("w2")
    time.sleep(1.5)
    m.check("it cannot come back", all(x["name"] != "w2" for x in m.status()["workers"]))
    if p.poll() is None:
        m.kill(p)
    else:
        m.procs.remove(p)


def services(m, c, w, k):
    if not k.has(SERVICES):
        return
    serve = f"echo start >> {m.dir}/starts; exec {sys.executable} -m http.server {{port}} --bind 127.0.0.1"
    args = ["service", "run", "-n", "svc", "--port", "--health", "tcp", "--health-interval", "1",
            "--", serve]
    if not c.has(SERVICES):
        m.refused("a service", k, *args)
        m.check("no replica ran", not (m.dir / "starts").exists())
        return
    m.ok(k, *args)
    id = m.last_job()
    if not w.has(SERVICES):
        m.waits("a service", id, "needs service support")
        m.check("no replica ran", not (m.dir / "starts").exists())
        return

    def ready():
        s = [s for s in m.doc("service", "list", binary=k)["services"] if s["id"] == id]
        return s and s[0]["endpoints"]

    port = int(m.until("the service is ready", ready)[0].rsplit(":", 1)[1])
    with socket.socket() as s:
        m.check("it answers", s.connect_ex(("127.0.0.1", port)) == 0)
    m.ok(k, "service", "stop", id)
    m.finished(id, "cancelled")
    with socket.socket() as s:
        m.check("it is stopped", s.connect_ex(("127.0.0.1", port)) != 0)


def isolation(m, c, w, k):
    if not k.has(ISOLATION):
        return
    args = ["-n", "isolated", "--isolation", "broker", "--broker-policy", "sha256:" + "0" * 64,
            "--", f"touch {m.dir}/not-isolated"]
    if not c.has(ISOLATION):
        m.refused("an isolated job", k, "submit", *args)
    else:
        m.waits("an isolated job", m.submit(k, *args), "needs broker isolation")
    m.check("it never ran without isolation", not (m.dir / "not-isolated").exists())
    d = m.doc("job", "1")
    m.check("isolation is shown only if it is known",
            d["job"]["isolation"] == ("native" if c.has(SHOWS_ISOLATION) else None), d)


def reasons(m, c, w, k):
    """1.6: why a job waits, and what a task used."""
    ids = [m.submit(k, "-r", "0:1", "--", "sleep 1.5; :"), m.submit(k, "--", "echo waited")]
    j = m.job(ids[1])["job"]
    shown = bool(j["wait_reasons"])
    m.check("why it waits is shown only by 1.6", shown == c.has(WAIT_REASONS)
            or j["state"] != "pending", j)
    m.check("no older coordinator reports it as blocked", not j["blocked_reasons"], j)
    m.finished(ids[1])
    used = m.finished(ids[0])["tasks"][0]["cpu_ms"]
    m.check("what it used is shown only if both are 1.6",
            (used is not None) == (c.has(USAGE) and w.has(USAGE)), used)
    id = m.submit(k, "--require", "nowhere", "--", "echo x")
    m.waits("a job without a machine", id, "nowhere")


def json_shapes(m, c, w, k):
    """The new client's JSON has everything the old one's has, unchanged."""
    if not k.has(JSON) or k is m.new:
        return
    m.ok(k, "wait", "1", "--json")
    ids = [j["id"] for j in m.status()["jobs"]]
    for args in [("status",), ("service", "list"), *(("job", i, "--output") for i in ids)]:
        diff = differences(m.doc(*args, binary=k), m.doc(*args))
        m.check(f"{args}: the same in the new client", not diff, diff)


VOLATILE = {"elapsed_ms", "connected_secs"}


def differences(old, new, where=""):
    """What of `old` is missing or different in `new`."""
    if isinstance(old, dict) and isinstance(new, dict):
        found = [f"{where}.{key} is gone" for key in old.keys() - new.keys()]
        for key in (old.keys() & new.keys()) - VOLATILE:
            found += differences(old[key], new[key], f"{where}.{key}")
        return found
    if isinstance(old, list) and isinstance(new, list) and len(old) == len(new):
        return [d for i, (a, b) in enumerate(zip(old, new)) for d in differences(a, b, f"{where}[{i}]")]
    return [] if old == new and type(old) is type(new) else [f"{where}: {old!r}, now {new!r}"]


def restarts(m, c, w, k):
    """Kills of the coordinator and of the worker in the middle of a task."""
    # Longer than the heartbeat timeout: both sides must keep in touch.
    id = m.submit(k, "-n", "through-a-crash", "--", "sleep 8; echo done")
    m.until("it runs", lambda: m.job(id)["job"]["running"] == 1)
    m.kill(m.coord)
    m.coordinator(c)
    m.joined("w1")
    d = m.finished(id)
    m.check("it ends well", d["tasks"][0]["stdout_tail"] == "done\n"
            and d["tasks"][0]["attempts"] == 0, d)

    id = m.submit(k, "-n", "worker-dies", "--",
                  f"test -e {m.dir}/died || {{ touch {m.dir}/died; sleep 300; }}; echo again")
    m.until("it runs", lambda: (m.dir / "died").exists())
    m.kill(next(p for p in m.procs if "w1" in p.args))
    m.left("w1")
    m.worker(w, "w1")
    d = m.finished(id)
    m.check("it ran again and used no attempt",
            d["tasks"][0]["stdout_tail"] == "again\n" and d["tasks"][0]["attempts"] == 0, d)


# -- one state directory, from the old version to the new one and back -------

def upgrade(m, old):
    new = m.new
    m.coordinator(old)
    m.worker(old, "w1", slots=3)
    files = old.has(ARTIFACTS)
    ids = {}
    if files:
        (m.dir / "in").mkdir()
        (m.dir / "in/data").write_bytes(random.randbytes(200_000))
    with_files = ["-r", "0:2", "--input", "in", "--collect", "out-*"] if files else ["-r", "0:2"]
    make = "cp in/data out-{i}; echo made-{i}" if files else "echo made-{i}"
    ids["made"] = m.submit(old, "-n", "made", *with_files, "--", make)
    m.finished(ids["made"])
    ids["bad"] = m.submit(old, "-n", "bad", "--attempts", "2", "--", "echo oh; exit 4")
    m.finished(ids["bad"], "failed")
    ids["gone"] = m.submit(old, "-n", "gone", "--require", "nowhere", "--", "echo x")
    m.ok(old, "cancel", ids["gone"])
    m.finished(ids["gone"], "cancelled")
    if old.has(TOKENS):
        token = re.search(r"cmw_\S+", m.ok(old, "token", "create", "--name", "one")).group()
        m.worker(old, "w2", slots=1, tags=["second"], token=token)
    if old.has(SERVICES):
        m.ok(old, "service", "run", "-n", "svc", "--port", "--health", "tcp",
             "--health-interval", "1", "--",
             f"exec {sys.executable} -m http.server {{port}} --bind 127.0.0.1")
        ids["svc"] = m.last_job()
        m.until("the service is ready", lambda: m.doc("service", "list")["services"][0]["ready"])
    waiting = {}
    waiting["late"] = m.submit(old, "-n", "late", "-r", "0:1", "--require", "late", "--", "echo late-{i}")
    if old.has(DEPENDENCIES):
        waiting["after-late"] = m.submit(old, "-n", "after-late", "--after", waiting["late"],
                                         *(["--inputs-from", ids["made"]] if files else []),
                                         "--", f"cat deps/{ids['made']}/*/out-* | wc -c")

    before = {i: settled(m.job(i)) for i in (ids["made"], ids["bad"], ids["gone"])}

    def everything_is_there(who):
        # What an older coordinator cannot show must be back under a newer one.
        hidden = set() if who.has(SHOWS_ISOLATION) else {"isolation", "broker_policy"}
        hidden |= set() if who.has(USAGE) else {"cpu_ms", "peak_mem_mb"}
        for i, d in before.items():
            now = settled(m.job(i))
            for was, is_ in [(d["job"], now["job"]), *zip(d["tasks"], now["tasks"])]:
                # A newer one may know more about a job, never something else.
                wrong = {key: (was[key], is_[key]) for key in was
                         if was[key] is not None and is_[key] != was[key]
                         and not (key in hidden and is_[key] is None)
                         and not (key == "durable" and is_[key])}
                m.check(f"job {i} is the same in {who.label}", not wrong, wrong)
            m.check(f"job {i} has all tasks in {who.label}", len(d["tasks"]) == len(now["tasks"]))
        for name, i in waiting.items():
            j = m.job(i)["job"]
            m.check(f"{name} still waits in {who.label}",
                    j["state"] in ("blocked", "pending") and j["name"] == name, j)
        if files:
            out = f"got-{time.monotonic_ns()}"
            m.ok(who, "fetch", ids["made"], "--out", out)
            data = (m.dir / "in/data").read_bytes()
            m.check(f"the files are the same in {who.label}",
                    m.files(out) == {f"{i}/out-{i}": data for i in range(3)})
        if "svc" in ids:
            def ready():
                s = m.doc("service", "list")["services"]
                return s and s[0]["id"] == ids["svc"] and s[0]["ready"] == 1
            m.until(f"the service is ready again under {who.label}", ready)

    def replace(who, runs):
        """The coordinator dies in the middle of a job and `who` takes over;
        the workers stay."""
        id = m.submit(runs, "-n", f"until-{who.label}", "--", "sleep 4; echo survived")
        m.until("it runs", lambda: m.job(id)["job"]["running"] == 1)
        m.kill(m.coord)
        m.coordinator(who)
        m.joined("w1")
        if old.has(TOKENS):
            m.joined("w2")
        everything_is_there(who)
        d = m.finished(id)
        m.check("the running job ends well", d["tasks"][0]["stdout_tail"] == "survived\n"
                and d["tasks"][0]["attempts"] == 0, d)
        before[id] = settled(d)

    replace(old, old)  # the same version first, to know what is normal
    m.kill(m.coord, signal.SIGTERM)
    shutil.copytree(m.dir / "coord", m.dir / "backup")
    m.coordinator(old)
    replace(new, old)

    # New jobs, with what only the new version has, and a new worker that
    # uses the old one's directory.
    m.kill(next(p for p in m.procs if "w1" in p.args))
    m.left("w1")
    m.worker(new, "w1", slots=3)
    if files:
        i = m.submit(new, "-n", "made-new", *with_files, "--", make)
        before[i] = settled(m.finished(i))
    i = m.submit(new, "-n", "new-one", "--after", ids["made"], "--", "echo new")
    before[i] = settled(m.finished(i))

    if old.has(SCHEMA_4):
        replace(old, new)
        m.kill(next(p for p in m.procs if "w1" in p.args))
        m.left("w1")
        m.worker(old, "w1", slots=3)
        i = m.submit(old, "-n", "old-again", *with_files, "--", make)
        before[i] = settled(m.finished(i))
        replace(new, old)
    else:
        m.kill(m.coord, signal.SIGTERM)
        rows = contents(m.dir / "coord/state.db")
        code, out, err = m.run(old, "coordinator", "--listen", m.addr, "--state-dir", "coord",
                               timeout=20)
        m.check("the old version refuses the new database",
                code != 0 and "newer than this build" in err, (code, out, err))
        m.check("and leaves it alone", contents(m.dir / "coord/state.db") == rows)
        m.coordinator(new)
        m.joined("w1")
        everything_is_there(new)

    # What was queued under the old version runs at last.
    m.worker(old, "w3", slots=1, tags=["late"])
    d = m.finished(waiting["late"])
    m.check("the waiting job ran", [t["stdout_tail"] for t in d["tasks"]] == ["late-0\n", "late-1\n"], d)
    if "after-late" in waiting:
        d = m.finished(waiting["after-late"])
        if files:
            m.check("and so did the one after it, with its files",
                    d["tasks"][0]["stdout_tail"].strip() == "600000", d)
    if "svc" in ids:
        m.ok(new, "service", "stop", ids["svc"])
        m.finished(ids["svc"], "cancelled")

    if not old.has(SCHEMA_4):
        # The way back is a backup.
        m.kill(m.coord, signal.SIGTERM)
        shutil.rmtree(m.dir / "coord")
        (m.dir / "backup").rename(m.dir / "coord")
        m.coordinator(old)
        m.joined("w1")
        d = m.job(ids["made"])
        m.check("the backup has the old job", settled(d)["tasks"] == before[ids["made"]]["tasks"], d)
        m.finished(m.submit(old, "--", "echo x"))
    m.logs()


def contents(db):
    # Not the bytes: SQLite may tidy up its files when it opens them.
    with contextlib.closing(sqlite3.connect(db)) as c:
        return [c.execute("PRAGMA user_version").fetchone(), *c.iterdump()]


def settled(d):
    """A finished job without what may change: only a running coordinator
    knows how long ago something was."""
    job = {k: v for k, v in d["job"].items() if k not in VOLATILE}
    return {"job": job, "tasks": d["tasks"]}


# -- running it --------------------------------------------------------------

def check_releases():
    """Every 1.x minor before the current one has its last release in
    RELEASES."""
    current = re.search(r'^version = "(\d+)\.(\d+)', (ROOT / "Cargo.toml").read_text(), re.M)
    current = tuple(map(int, current.groups()))
    last = {}
    for v in re.findall(r"^## \[(\d+\.\d+\.\d+)\] - ", (ROOT / "CHANGELOG.md").read_text(), re.M):
        v = tuple(map(int, v.split(".")))
        if (1, 1) <= v[:2] < current:
            last[v[:2]] = max(v, last.get(v[:2], v))
    missing = {".".join(map(str, v)) for v in last.values()} - set(RELEASES)
    if missing:
        sys.exit(f"add to RELEASES in {__file__}: {', '.join(sorted(missing))}")


def download(version, cache):
    d = cache / version
    if not (d / "cmesh").exists():
        env = {**os.environ, "CMESH_VERSION": f"v{version}", "CMESH_INSTALL_DIR": str(d)}
        subprocess.run(["sh", str(ROOT / "install.sh")], env=env, check=True)
    return d / "cmesh"


def build(version, cache):
    d, tag = cache / version, f"v{version}"
    if not (d / "cmesh").exists():
        git = ["git", "-C", str(ROOT)]
        if subprocess.run([*git, "rev-parse", "-q", "--verify", f"refs/tags/{tag}"],
                          stdout=subprocess.DEVNULL).returncode:
            subprocess.run([*git, "fetch", "-q", "--depth", "1", "origin", "tag", tag], check=True)
        with tempfile.TemporaryDirectory(prefix="cmesh-build.") as src:
            archive = subprocess.run([*git, "archive", tag], stdout=subprocess.PIPE, check=True)
            subprocess.run(["tar", "-x", "-C", src], input=archive.stdout, check=True)
            subprocess.run(["cargo", "build", "--locked", "--bin", "cmesh", "--target-dir", f"{src}/target"],
                           cwd=src, check=True)
            d.mkdir(parents=True, exist_ok=True)
            shutil.copy(f"{src}/target/debug/cmesh", d / "cmesh")
    return d / "cmesh"


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--new", default=ROOT / "target/debug/cmesh", type=Path)
    p.add_argument("--old", action="append", metavar="VERSION=PATH")
    p.add_argument("--cache", default=ROOT / "target/releases", type=Path)
    p.add_argument("--jobs", type=int, default=6, help="tests at the same time (default 6)")
    p.add_argument("--only", default="", help="only tests whose name contains this")
    p.add_argument("--keep", type=Path, help="keep state and logs in this new directory")
    a = p.parse_args()

    if a.old:
        old = [x.split("=", 1) for x in a.old]
    else:
        check_releases()
        old = [(v, (build if v in BUILT_FROM_TAG else download)(v, a.cache)) for v in RELEASES]
    new = Binary(a.new, "new")
    olds = []
    for version, path in old:
        b = Binary(path)
        if b.version != version:
            sys.exit(f"{path} is version {b.version}, not {version}")
        olds.append(b)

    # The new version alone first: what fails there is no matter of versions.
    tests = [("new alone", mix, (new, new, new)), ("new -> new -> new", upgrade, (new,))]
    for o in olds:
        for c, w, k in ((new, o, new), (new, new, o), (new, o, o), (o, new, new), (o, o, new), (o, new, o)):
            tests.append((f"coordinator {c.label}, worker {w.label}, client {k.label}", mix, (c, w, k)))
        tests.append((f"{o.label} -> new -> {o.label if o.has(SCHEMA_4) else 'refused'}", upgrade, (o,)))
    tests = [t for t in tests if a.only in t[0]]
    if not tests:
        sys.exit(f"no test is called {a.only!r}")

    if a.keep:
        a.keep.mkdir(parents=True)
    root = a.keep.resolve() if a.keep else Path(tempfile.mkdtemp(prefix="cmesh-versions."))
    print(f"new is {new.version} ({new.path}); old: {', '.join(o.version for o in olds)}", flush=True)

    def one(n, name, f, args):
        d = root / f"{n:02}"
        d.mkdir()
        start = time.monotonic()
        m = Mesh(new, d)
        try:
            f(m, *args)
        except Failed as e:
            m.failures.append(str(e))
        except Exception:
            m.failures.append(traceback.format_exc())
        finally:
            m.close()
        line = f"{'FAIL' if m.failures else 'ok  '} {n:02} {name}: {m.checks} checks, {time.monotonic() - start:.0f} s"
        print("\n".join([line, *(f"       {x}" for x in m.failures)]), flush=True)
        return m

    try:
        with concurrent.futures.ThreadPoolExecutor(a.jobs) as pool:
            done = list(pool.map(lambda t: one(t[0], *t[1]), enumerate(tests)))
    finally:
        if not a.keep:
            shutil.rmtree(root, ignore_errors=True)
    failed = sum(bool(m.failures) for m in done)
    print(f"{len(done)} tests, {sum(m.checks for m in done)} checks, {failed} tests failed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
