# CM13-04: crash-consistent service restart accounting

Status: **in 1.3.0-rc.5**, authorized by the owner after the rc.4 review. It was proposed in PR #18. The CM13-05 correction (PR #20) is in 1.3.0-rc.6. CM13-06 (attempts that never started a process are not restarts, PR #24) is in 1.3.0-rc.7. rc.8 clarifies in the docs that a restart is counted when it becomes due.

## The defect (1.3.0-rc.4)

`dispatch` marks a replica `Running` in memory and sends `Assign` to the worker straight away. The `running` row is only *queued* for storage. If the coordinator dies before that write commits, the database still says the replica never started:

1. The replica starts.
2. The coordinator crashes.
3. The worker loses the coordinator and kills its tasks.
4. The restored coordinator sees `pending`, so it counts nothing.
5. The replica starts again.

That is two real starts and `restarts` 0. Reproduced 3 of 3 on the rc.4 binary, with SQLite's write lock held and `--durable-fsync` on. Script: `cm13-04-repro.sh`.

## Terms

- **Dispatch:** the scheduler assigns a replica slot to a worker under a new lease.
- **Durable start record:** the committed `running` row for that slot. Its `losses` and `attempts` are the counts from before this dispatch.
- **Start:** the worker spawns the replica's process. It does so only on receiving `Assign`.
- **Restart:** any start of a replica slot after its first.

## Semantics after the fix

1. **No start without a durable start record.**
   - The coordinator sends a service replica's `Assign` only after the batch holding its `running` row has committed.
   - It honours `--durable-fsync` like every other commit.
2. **`restarts` never undercounts.**
   - For every replica slot, `restarts ≥ starts − 1`, however many times the coordinator, the worker or both crash.
   - Every start is preceded by a committed record. The next dispatch of the slot then counts one restart, through one of three routes:
     - a result: `attempts + 1`;
     - a lost worker that had been sent the `Assign`: `losses + 1`;
     - a restore of a `running` record: `losses + 1`.
3. **When `restarts` can overcount.** It can count one restart that never started a process, in two cases:
   - The coordinator crashes after the record commits but before `Assign` reaches the worker.
   - The worker is lost after `Assign` was sent to it but before it started the process.

   A worker lost while the commit is still pending, or before `Assign` was sent, counts nothing (CM13-05). The scheduler marks each held replica's reservation `unsent` until `Assign` goes out. rc.5 counted that loss as well, which the Chronos rc.5 model found: a restart outside the bound.

   The coordinator cannot tell these cases apart from a started replica without a durable record on the worker. So `restarts` counts *committed dispatches after the first*. Each is a start or a start that was cut short. (Precisely: each restart is counted when it becomes due, at the exit or loss, so `restarts` runs one ahead while a replica waits for its next start. See failure-semantics.md; clarified in 1.3.0-rc.8.)
4. **The record must still be current when the commit lands.** If anything changed while the commit was pending, `Assign` is not sent:
   - **The job was cancelled.** The slot is released as if the worker had reported the abort, and the job can finish.
   - **The worker was lost.** It was already requeued; its old lease is fenced.
   - **The slot was re-dispatched under a newer lease.** The old lease is fenced.
5. **A failed commit starts nothing (fail closed).**
   - The slot goes back to `pending` without counting a restart, and is retried after 1 s.
   - A coordinator whose storage keeps failing therefore runs no new replicas. Every other state change also fails to persist in that case, and the log says so.
6. **Batch tasks are unchanged.**
   - Their starts are not persisted, and `Assign` is sent immediately.
   - A batch task running at a crash is restored as `pending` and runs again, counting nothing (see `docs/failure-semantics.md`).

## Design

- `dispatch` splits assignments by job kind:
  - **Batch:** sent at once, as before.
  - **Service:** the `running` rows go to storage with `send_acked`. The assignments wait in a held-dispatch queue.
- A single coordinator task takes held batches in order and awaits each commit. It does not hold the state lock while waiting.
- When a commit lands, the task locks the state and, for each held assignment:
  - **The lease is still current** (`running_lease(worker, lease)`) and the worker is connected: it sends `Assign`.
  - **The task is cancelled but the worker still holds the lease:** `Scheduler::unstarted` releases it with no counter change, persists it, and finishes the job if that was its last task.
  - **The commit failed:** `Scheduler::unstarted` returns the slot to `pending` behind a 1 s delay, with no counter change.
  - **Anything else:** nothing. The lease is stale (worker lost, or re-dispatched).

## Safety

- **Deadlock.** The commit is awaited without the state lock. The storage thread never takes the state lock.
- **Duplicate dispatch.** Each held assignment is sent at most once, and only if its lease is still the slot's current lease on that worker. A later dispatch of the slot always has a newer lease.
- **Stale leases.**
  - Results, replica status and artifact requests are fenced by lease as before.
  - A worker never holds a lease it was not sent.
  - `Abort` for an unsent lease is ignored by the worker. The coordinator releases that lease itself.
- **Ordering.** Commits are in order, and held batches are processed in order.

## Tests

- **Scheduler:** `unstarted` on a cancelled slot, on a failed commit, and on a stale lease.
- **Coordinator with storage held:** the write lock is held, so commits wait.
  - No `Assign` before the commit lands. Then exactly one `Assign`.
  - Cancellation while the commit is pending: no start, and the job finishes.
  - Worker lost while the commit is pending: no start on the lost worker, one start elsewhere, and `restarts` 0 (CM13-05; rc.5 gave 1).
- **Crash before and after the commit:** both stay consistent with `restarts ≥ starts − 1`. Then a repeated recovery (two restarts in a row).
- **Failed commit:** no start, and the slot is retried.
- **Batch:** a batch `Assign` is sent while storage is blocked, and no task row is written at dispatch.
