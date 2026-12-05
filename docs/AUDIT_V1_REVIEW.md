# Audit of the external v1.0 review

A second external review (ChatGPT) assessed ComputeMesh 1.0.0 and proposed a
v1.1 "Portable Workloads" milestone. Each claim was checked against the code,
the dependency tree and the documentation at commit `157a5fb`.

Verdicts: **Confirmed**, **Partly**, **Stale** (true when written, no longer),
**Not a defect**.

## Claims about the current state

| Claim | Verdict | Evidence |
|---|---|---|
| Repository is private, no releases | **Stale / Confirmed** | Public since the review was written; there is a `v1.0.0` tag but no GitHub Release or binaries. |
| Windows process-tree termination "Partial" | **Confirmed, generous** | On Windows only the `cmd` shell is killed; descendants survive timeouts, cancels and disconnects. "Not implemented" is more accurate. |
| 65,385× speed-up (0.234 ms vs 15.3 s) | **Confirmed, with a caveat the review missed** | The arithmetic is right, but the v0.1 figure came from an ad-hoc probe test and the v1.0 figure from `benches/scheduler.rs`. Both measure 1,000 completions with ~1M pending and 8 slots in release mode, so the comparison is fair in kind but not the same harness. Our own docs should say so. |
| Do not advertise 3.6M tasks/s as real throughput | **Confirmed** | Correct; the README does not, and real end-to-end is ~1.6–1.8k tiny tasks/s on one machine. |
| Accepted results may be lost before the background commit | **Confirmed, mis-framed** | Not "lost": the task reruns after a crash (at-least-once). But our docs claim the recorded outcome is "exactly-once", which is **false across a coordinator crash**: an accepted result that was not yet committed is replaced by a second run's result. A client can also observe `finished` before it is durable. |
| Ambiguous submit retries create duplicates | **Confirmed** | Documented limitation; no idempotency key. |
| Unplaceable jobs wait silently | **Partly stale** | Since 1.0.0 `cmesh status` flags them, but gives no reason, and says nothing when *zero* workers are connected (`unschedulable_jobs` returns early). |
| Workers share one enrollment credential | **Confirmed** | One worker token; revoking one machine means rotating every machine. |
| Rust 1.80 compatibility untested | **Confirmed, worse than stated** | Not just untested: **impossible**. `rcgen 0.14.11` and `proptest 1.12` declare `rust-version = 1.88`, `tokio 1.54` and `clap 4.6` declare 1.85. `Cargo.toml` promises 1.80. |
| Worker credential exposure to child processes (listed in the review's prompt) | **Confirmed, more serious than implied** | `run_task` passes the worker's whole environment to every task. The README tells users to `export CMESH_ADMIN_TOKEN`; a worker started from that shell gives **the admin token, i.e. command execution on every machine**, to every task it runs, including third-party scripts. |
| Workers can fabricate results | **Confirmed** | Stated in docs/security-model.md. |

## Logical problems in the review

1. **Features ranked as defects.** "No automatic file distribution" is listed as
   **P0** in the same table as defects. A missing feature is not a release
   blocker for software that documents it does not have that feature;
   ranking them together hides the two real security/correctness issues
   above, which the review rated P1–P2 or did not list.
2. **The caching model does not fit the flagship example.** The simulator
   (2 GB project, 5 workers, 10 runs, 5% changed → 100 GB vs 14.5 GB, 85.5%
   saved) is arithmetically right, but assumes the changed 5% lives in
   separate files. File-level content addressing re-sends a whole file when
   any byte changes. A Blender project is typically dominated by one large
   `.blend` file, so editing the scene re-sends most of the project and the
   real saving is far lower. Getting the advertised savings for that case
   needs content-defined chunking. The review defers chunking yet uses the
   chunked savings as the headline.
3. **Greedy finish-time minimisation is presented as the objective.**
   Minimising `T_queue + T_transfer + T_exec` per task is a reasonable
   heuristic, but it is not makespan-optimal (choosing the fastest machine
   for every task can leave other machines idle). Fine as a starting point;
   it should not be described as the objective.
4. **Durability wording.** The review correctly flags "exactly-once recorded
   outcome", but then describes the fix as "distinguish observed from durable
   completion" without noting that the docs make a false claim today. Fixing
   the claim is the urgent part.

## What we adopt

The v1.1 design is sound and is adopted: content-addressed SHA-256 artifact
store with immutable blobs, a separate streaming transfer path that keeps the
16 MiB JSON control frames, capability negotiation (an unknown message type
makes a 1.0 peer drop the connection, so new messages must only be sent to
peers that announced support), per-lease workspaces, safe path handling,
copy-not-hard-link staging, and **lease-fenced output publication**. Also
adopted: Windows Job Objects (created suspended, so descendants cannot
escape before assignment), idempotency keys, scheduling diagnostics, an MSRV
CI job and a release workflow that builds binaries without publishing.

## Release plan

* **1.0.1 (fixes):** strip `CMESH_*` credentials from task environments;
  correct the "exactly-once" claim and report durable completion; real MSRV
  plus a CI job; Windows Job Objects; idempotent submissions; diagnostics
  with reasons, including "no workers connected".
* **1.1 (feature):** artifact store, transfer protocol, workspaces, `--input`
  / `--collect` / `cmesh fetch`, with file-level deduplication. Chunk-level
  deduplication is designed for but not implemented, and the docs will say
  plainly what that means for single-large-file projects.
