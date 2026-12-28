#!/usr/bin/env python3
"""Tests this ComputeMesh with several revisions of Sandbox.

    scripts/test-sandbox-versions.py SANDBOX_CLONE --build DIR

SANDBOX_CLONE is a full clone of github.com/Marioiubas/sandbox. It is only
read: the revisions are checked out and built in DIR. For every revision:

  * without `broker.exec/v1`: a worker given that broker refuses to start;
  * with it: the broker tests pass (scripts/broker-acceptance.sh), and a
    broker task whose brokerd is killed never counts as succeeded, ends, and
    leaves processes behind only where the table says so. The worker's next
    broker task runs.

docs/platforms.md has the resulting table. Exit code 0: everything is as
REVISIONS says. Needs Python 3.9, a Rust toolchain, `lsof` and `pgrep`, and
Linux (with bubblewrap) or macOS.
"""

import argparse
import concurrent.futures
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CONTRACT = "broker.exec/v1"
BINARIES = ("broker", "brokerd", "broker-sandbox-shim")

# (revision, speaks the contract, processes outlive brokerd on macOS, note)
REVISIONS = [
    ("3aa980296dbe76c7ce46046a0076dca2ed7a69f1", False, None, "the last without `broker exec`"),
    ("cfc27d5ea2f1831c8d2a11c37e0776ee6f23c143", True, True, "the first with `broker exec`"),
    ("1893840fd026b0ca6aa4eeb0f8e6831f9f090c85", True, True, "the revision CI tests every change with"),
    ("4ac5a20d2114d7d2ea2bbbab7cf44ac534ec97e9", True, True, "the last that does not clean up after brokerd"),
    ("6fefcac96abbc7180f89ee1fd3ad8846c442e433", True, False, "the first that does"),
    ("73c0caf839601e1a0a1d7592edadbfa784fb3897", True, False, "fencing, leases and tiers"),
    ("60b420832d1c0986904b9c6d64fc7ee3296591e1", True, False, "`main` on 2026-12-28"),
]


class Failed(Exception):
    pass


def check(ok, what):
    if not ok:
        raise Failed(what)


def until(f, seconds, what=None):
    """The first true result of `f`; None (or a failure, with `what`) after `seconds`."""
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        v = f()
        if v:
            return v
        time.sleep(0.1)
    check(what is None, f"timed out: {what}")


def build(clone, work, rev):
    """Builds one revision; returns the directory with its binaries."""
    src, out = work / "src", work / "bin" / rev[:7]
    if all((out / b).is_file() for b in BINARIES):
        return out
    if not src.exists():
        subprocess.run(["git", "clone", "-q", "--no-checkout", str(clone), str(src)], check=True)
    subprocess.run(["git", "-C", str(src), "checkout", "-q", "--detach", rev], check=True)
    env = dict(os.environ, CARGO_TARGET_DIR=str(work / "target"), CARGO_PROFILE_DEV_DEBUG="0", CARGO_INCREMENTAL="0")
    # In its directory, so that its rust-toolchain.toml applies.
    subprocess.run(["cargo", "build", "-q", "--locked", "--workspace", "--bins"], cwd=src / "code", env=env, check=True)
    out.mkdir(parents=True, exist_ok=True)
    for b in BINARIES:
        shutil.copy2(work / "target" / "debug" / b, out / b)
    return out


class Mesh:
    """A broker home, a coordinator and a worker of their own."""

    def __init__(self, cmesh, broker):
        self.cmesh, self.broker, self.procs = str(cmesh), str(broker), []
        # In /tmp to keep it short: the path of brokerd's socket is limited.
        self.dir = Path(tempfile.mkdtemp(prefix="cms.", dir="/tmp"))
        self.home = self.dir / "b"
        (self.home / "config").mkdir(parents=True)
        (self.home / "config" / "broker.toml").write_text("version = 1\n")
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("CMESH_")}
        self.env.update(BROKER_HOME=str(self.home), BROKER_DAEMON_IDLE_SECS="5")

    def run(self, *args):
        return subprocess.run([str(a) for a in args], env=self.env, capture_output=True, text=True, timeout=60)

    def spawn(self, name, *args):
        log = self.dir / f"{name}.log"
        with open(log, "w") as f:
            self.procs.append(subprocess.Popen([self.cmesh, *args], env=self.env, stdout=f, stderr=f))
        return log

    def start(self):
        log = self.spawn("c", "coordinator", "--listen", "127.0.0.1:0", "--state-dir", str(self.dir / "c"))
        text = until(lambda: (lambda s: "admin token:" in s and s)(log.read_text()), 20, "the coordinator starts")
        address = re.search(r"127\.0\.0\.1:[1-9]\d*", text)[0]
        fingerprint = re.search(r"sha256:[0-9a-f]{64}", text)[0]
        admin, worker = (re.search(rf"{t} token:\s+(\S+)", text)[1] for t in ("admin", "worker"))
        self.env.update(CMESH_COORDINATOR=address, CMESH_FINGERPRINT=fingerprint, CMESH_ADMIN_TOKEN=admin)
        self.spawn("w", "worker", "-c", address, "-f", fingerprint, "-t", worker, "--name", "w",
                   "--state-dir", str(self.dir / "w"), "--broker", self.broker)
        until(lambda: json.loads(self.run(self.cmesh, "status", "--json").stdout)["workers"], 20, "the worker joins")

    def daemon(self):
        """This home's brokerd: the process that has its lock or log open."""
        out = self.run("lsof", "-t", self.home / "state" / "brokerd.lock", self.home / "state" / "brokerd.log").stdout
        pids = {int(p) for p in out.split()}
        return [p for p in pids if "brokerd" in self.run("ps", "-o", "comm=", "-p", p).stdout]

    def submit(self, digest, timeout, command, *more):
        return self.run(self.cmesh, "submit", "--attempts", "1", "--isolation", "broker", "--broker-policy", digest,
                        "--timeout", timeout, *more, "--", command)

    def job(self, i):
        return json.loads(self.run(self.cmesh, "job", i, "--json").stdout)["job"]

    def close(self):
        for p in reversed(self.procs):
            p.terminate()
            try:
                p.wait(10)
            except subprocess.TimeoutExpired:
                p.kill()
        for p in self.daemon():
            os.kill(p, signal.SIGTERM)
        until(lambda: not self.daemon(), 5)
        shutil.rmtree(self.dir, ignore_errors=True)


def refused(cmesh, broker):
    m = Mesh(cmesh, broker)
    try:
        r = m.run(cmesh, "worker", "-c", "127.0.0.1:9", "-f", "sha256:" + "0" * 64, "-t", "t" * 32,
                  "--state-dir", m.dir / "w", "--broker", broker)
        check(r.returncode == 1 and "capabilities failed" in r.stderr, f"the worker was not refused: {r}")
    finally:
        m.close()


def daemon_lost(cmesh, broker, how, serial):
    """Kills brokerd under a running task. Returns (state, error, seconds, processes left)."""
    m = Mesh(cmesh, broker)
    marker = str(10_000_000 + os.getpid() % 100_000 * 100 + serial)

    def sleeps():
        # The sandboxed `sleep` itself, not the shells and clients naming it.
        return [int(p) for p in m.run("pgrep", "-xf", f"sleep {marker}").stdout.split()]

    try:
        digest = json.loads(m.run(broker, "capabilities", "--json").stdout)["policy_digest"]
        m.start()
        out = m.submit(digest, 10 if how == "timeout" else 60, f"echo begun; sleep {marker}")
        found = re.search(r"job (\d+)", out.stdout + out.stderr)
        check(found, f"not submitted: {out}")
        i = found[1]
        until(sleeps, 20, "the task starts")
        pids = m.daemon()
        check(len(pids) == 1, f"one brokerd expected: {pids}")
        os.kill(pids[0], signal.SIGKILL)
        start = time.monotonic()
        if how == "cancel" and not until(lambda: m.job(i)["finished"], 3):
            m.run(cmesh, "cancel", i)
        until(lambda: m.job(i)["finished"], 30, "the job ends")
        seconds = time.monotonic() - start
        time.sleep(3)
        left = len(sleeps())
        check(m.job(i)["state"] in ("failed", "cancelled"), f"the job counts as {m.job(i)['state']}")
        text = m.run(cmesh, "job", i).stdout
        error = re.search(r"error: (.*)", text)
        after = m.submit(digest, 30, "true", "--wait")
        check(after.returncode == 0, f"the next broker task failed: {after}")
        return m.job(i)["state"], error[1] if error else "", seconds, left
    finally:
        for p in sleeps():
            os.kill(p, signal.SIGKILL)
        m.close()


def test(cmesh, directory, n, revision):
    rev, speaks, leaves, note = revision
    broker, lines = directory / "broker", [f"{rev[:7]} ({note})"]
    if not speaks:
        refused(cmesh, broker)
        return [*lines, "  a worker with this broker refuses to start"]

    m = Mesh(cmesh, broker)
    try:
        caps = json.loads(m.run(broker, "capabilities", "--json").stdout)
    finally:
        m.close()
    check(CONTRACT in caps["contract_versions"] and "broker" in caps["isolation"], f"unusable: {caps}")
    lines.append(f"  {caps['backend']}, isolation {', '.join(caps['isolation'])}")
    lines.append(f"  limits: {', '.join(f'{k} {v}' for k, v in caps['limits'].items())}")
    lines.append(f"  features: {', '.join(caps.get('features', [])) or 'none'}")

    r = subprocess.run(["sh", str(ROOT / "scripts" / "broker-acceptance.sh"), str(broker)], capture_output=True, text=True)
    check(r.returncode == 0 and "\nPASS: " in r.stdout, f"broker tests failed:\n{r.stdout}\n{r.stderr}")
    lines.append("  broker tests: passed")

    for k, how in enumerate(("timeout", "cancel")):
        state, error, seconds, left = daemon_lost(cmesh, broker, how, 2 * n + k)
        lines.append(f"  brokerd killed ({how}): {state} after {seconds:.0f} s, {left} left running: {error}")
        want = leaves and sys.platform == "darwin"
        check(bool(left) == want, "\n".join([*lines, f"processes left: {left}, but the table says {want}"]))
    return lines


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("clone", type=Path, help="a full clone of the Sandbox repository")
    p.add_argument("--build", type=Path, required=True, help="directory to build in; kept, so a second run is fast")
    p.add_argument("--only", default="", help="only the revisions that start with this")
    p.add_argument("--jobs", type=int, default=3, help="revisions tested at a time (default 3)")
    a = p.parse_args()
    revisions = [r for r in REVISIONS if r[0].startswith(a.only)]
    if not revisions:
        sys.exit(f"no revision starts with {a.only!r}")

    a.build.mkdir(parents=True, exist_ok=True)
    work = a.build.resolve()
    subprocess.run(["cargo", "build", "-q", "--locked", "--bin", "cmesh"], cwd=ROOT, check=True)
    subprocess.run(["cargo", "test", "-q", "--locked", "--test", "broker", "--no-run"], cwd=ROOT, check=True)
    target = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target"))
    cmesh = (target / "debug" / "cmesh").resolve()
    built = [build(a.clone.resolve(), work, r[0]) for r in revisions]

    def one(n):
        try:
            return True, test(cmesh, built[n], n, revisions[n])
        except Exception as e:  # noqa: BLE001 (every failure is reported)
            return False, [f"{revisions[n][0][:7]} FAILED: {type(e).__name__}: {e}"]

    failed = 0
    with concurrent.futures.ThreadPoolExecutor(a.jobs) as pool:
        for ok, lines in pool.map(one, range(len(revisions))):
            failed += not ok
            print("\n".join(lines), flush=True)
    print(f"{len(revisions)} revisions, {failed} failed")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
