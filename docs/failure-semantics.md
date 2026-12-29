# Failure semantics

**Short version: execution is at-least-once. A task can run more than once,
and two runs of the same task can briefly overlap on different machines.
Write tasks so that running them twice is harmless.**

Good: `render -f {i} -o out/frame_{i}.png` (rerun overwrites the same file),
`python sim.py --seed {i} > results/{i}.json`, upserting by key.
Bad: `echo result >> shared.log`, incrementing a counter, sending an email,
`mv` of an input that a second run will no longer find.

The recorded outcome of a task is **not** exactly-once either. What does
hold:

* **While a coordinator keeps running**, it records one outcome per
  assignment: only the result of the run that holds the task's current
  lease is applied, and a stale or duplicate result never overwrites it
  (see [Leases](#leases-and-fencing)).
* **Across a coordinator crash**, results are committed to disk in the
  background, shortly after they are accepted. A result that was accepted
  (and possibly already shown by `cmesh status` or `cmesh job`) but not yet
  committed is lost in a crash: its task runs again after the restart and
  the new run's result is recorded instead, which can differ.
* **Once a job reports `durable`**, its finish and every one of its results
  are committed, its outputs can be fetched, and a coordinator crash no
  longer changes them. `cmesh wait` and `cmesh submit --wait` wait for this (since
  1.0.1), not just for
  `finished`. "Committed" means it survives a crash or kill of the
  coordinator *process*; surviving power loss also needs `cmesh coordinator
  --durable-fsync` (see below).

So treat an outcome you saw before `durable` as provisional.

## Timing parameters

| Parameter | Default | Set with |
|---|---|---|
| Worker heartbeat interval | 3 s | (library only) |
| Coordinator evicts a silent worker after | 15 s, checked every quarter of that | `cmesh coordinator --heartbeat-timeout` (at least 5) |
| Coordinator ping to each worker every | `heartbeat_timeout / 3`, clamped to 50 ms..5 s | derived |
| Worker drops a silent coordinator after | 20 s | (library only) |
| Worker reconnect backoff | 0.5 s doubling to 10 s | |
| Frame write deadline | 30 s | |
| Failed attempts before a task fails | 3 | `cmesh submit --attempts` |
| Worker losses before a task fails | 5 (`MAX_LOSSES`) | |

## Leases and fencing

Every time a task is assigned it gets a new **lease**, a number that is
never reused, not even across coordinator restarts (`epoch << 40 |
counter`, with a persisted restart epoch). The worker must send it back
with the result. A result is applied only if

1. it arrives on the connection of the worker that currently holds the task,
   and
2. its lease is the task's current lease.

Otherwise it is dropped as stale. So a result from an evicted worker, from
an earlier attempt, from before a coordinator restart, or a duplicate, can
never overwrite the outcome of the run that owns the task. Cancellation
aborts are fenced the same way: an `Abort` names a lease, so it can only
kill the run it was meant for.

## What happens when…

### A task exits non-zero

Counts as one failed attempt. The task goes to the **back** of its job's
queue and is retried until it has failed `--attempts` times (default 3);
then it is `Failed`. A retry goes to a machine the task has not failed on
yet. If those are all busy it waits for one, because a machine that lacks a
tool or has a full disk fails tasks at once and would otherwise use up every
attempt. It returns to a machine it failed on only if:

* no other connected machine could take it: none meets the job's
  requirements, or services hold the room it needs; or
* no such retry could be placed for 10 minutes. Then one goes back, and
  the wait starts again.

The coordinator forgets where a task failed when it restarts, and a worker
that reconnects counts as new. Services restart wherever there is room.

`$CMESH_ATTEMPT` tells the task which attempt it is (1-based, counting
failures and losses). The last 8 KiB of stdout and stderr of the latest attempt is kept: `cmesh job
<id> --failed --output`.

A command that cannot be started at all (for example a `--cwd` that doesn't
exist) is also a failed attempt, with `error: "failed to start: …"`.

### A task exceeds `--timeout`

The worker kills the task's whole process tree and reports a failed
attempt with `error: "timed out after Ns"`. It is retried like any other
failure. On Unix the tree is the task's process group, killed with
SIGKILL. On Windows it is the task's Job Object (see
[Process trees](#process-trees)).

What the task had printed is kept like that of any other failed attempt
(since 1.6.2; before, it was lost). That is what it had *written*: many
programs hold their output back when it does not go to a terminal, and what
they hold is lost with them. Run Python with `-u` or set
`PYTHONUNBUFFERED=1`, and use `stdbuf -oL` for C programs on Linux.

### A worker crashes or its connection drops

The coordinator sees the connection close, removes the worker, frees its
reservations and puts every task it was running back at the **front** of
its job's queue (they have already waited once). This does not use up an
attempt, but counts as a loss; after 5 losses the task is marked `Failed`
(this stops a command that crashes every machine it runs on from taking the
cluster down one by one). If the worker process survived (only the network
dropped), it kills its running tasks as soon as it notices and reconnects
as a new worker. If the worker process itself dies, Windows kills its tasks'
process trees (the kernel closes the job handles); on Unix nothing kills
them, the orphaned task processes run until they exit (or die writing to
their closed stdout).

On Linux before 1.6.3, a worker that was sending when the connection closed
could itself die from it, without a message, and so could a coordinator or a
client.

Any result the old worker sends later is stale and ignored.

### A worker freezes (no crash, no traffic)

For example the machine is suspended, the process is stopped, or it is
swapping to death. After `--heartbeat-timeout` (15 s) without any message
the coordinator evicts it exactly as if it had disconnected: tasks are
requeued, a later result is stale. If the worker wakes up it finds its
connection closed, kills its tasks and reconnects.

### Half-open connection (network partition)

Neither side gets an error, but nothing arrives. The coordinator evicts the
worker after 15 s and requeues its tasks. The worker notices after 20 s
without hearing the coordinator's pings, kills its running tasks and
reconnects. **In the window between the two, the same task can be running
on two machines.** This is the main reason delivery is at-least-once.

The window is up to 8 s with the defaults: the last heartbeat may have
arrived 3 s before the connection broke, so the coordinator can evict after
12 s, while the worker, which heard a ping just then, waits the full 20 s.
With `cmesh coordinator --heartbeat-timeout 30` the worker gives up first,
so a connection that breaks in both directions at once causes no overlap;
in exchange, work on a machine that froze is moved after 30 s instead of 15.
If only one direction breaks, or the worker's machine sleeps, a task can
still run twice.

A peer that is connected but stops *reading* is caught by the 30 s write
deadline and dropped.

### The coordinator crashes before acknowledging a submit

The client sees an error or a closed connection, not `submitted job N`. The
job may or may not have been committed: if the crash happened before the
commit, it is gone; if it happened between commit and reply, it exists and
will run after restart.

Since 1.0.1 a submit can carry an idempotency key (`cmesh submit
--request-id <ID>`, up to 128 bytes). The key is committed in the same
transaction as the job, so resubmitting with the same key is safe: if the
first attempt was committed you get that job back (`submitted job N`, same
N), otherwise a new job is created. Two concurrent submits with one key
create one job. The spec of a repeat is not compared with the original.

`cmesh submit` always sends a key: yours, or a random one per invocation.
If the connection fails after the request was sent, it reconnects and
retries **once** with the same key (it does not retry against a 1.0.0
coordinator, which ignores keys). If the coordinator is still down after
that, the command fails; rerun it with an explicit `--request-id` to be
safe, or check `cmesh status` first.

A key is remembered as long as the job it created is retained: when the job
is deleted by retention (`--finished-ttl-hours`, `--max-finished-jobs`), the
key is deleted with it and can create a new job again.

### The coordinator crashes after acknowledging a submit

The job is in SQLite and survives a process crash or kill. After power loss
or an OS crash it survives only with `cmesh coordinator --durable-fsync`
(the default, `synchronous=NORMAL`, can lose the last transactions on power
loss, never corrupts the database).

On restart the coordinator increments its epoch, reloads every job, and
turns tasks that were running into pending tasks (this is not counted as a
loss). Workers lose their connection, **kill their running tasks**, and
reconnect with backoff; the work is then redone. Results that completed
before the crash are kept, except possibly the last few completions before
the crash: completions are committed in the background, so a result that
was accepted but not yet written makes its task run again, and the rerun's
result replaces the one that was briefly visible. A job that was reported
`durable` before the crash is restored exactly as reported.

Cancellation is acknowledged only after it is committed, so a cancelled job
stays cancelled after a restart.

### `cmesh cancel <job>`

The job is marked cancelled (committed before the CLI gets `ok`). Pending
tasks become `Cancelled` immediately. Running tasks become `Cancelled` and
their workers receive an `Abort`; the worker kills the task's process
tree (see [Process trees](#process-trees)) and reports it, with what it had
printed (since 1.6.2), which frees the slots and memory it held. Nothing in
a cancelled job is ever retried or requeued, including when a worker running
one of its tasks is lost. A task that finishes successfully in the instant
between cancel and abort keeps status `Cancelled` (its output is still
stored).

Jobs that depend on the cancelled job (`--after`, `--inputs-from`) are
cancelled with it, in the same committed batch (see below).

`cmesh wait` and `submit --wait` exit with status 2 for a cancelled job
(from 1.2.2; 1.2.1 and earlier exited 0 when a user cancelled it). Exit 0
means every task succeeded.

### A dependency fails, is cancelled, or disappears

*(1.2, `cmesh submit --after J` / `--inputs-from J`.)* A dependent
job is accepted and committed at once, but none of its tasks is scheduled
until **every** dependency has finished with **every** task succeeded.
Retries count: a dependency whose failed task succeeds on its second
attempt is a success. While it waits, `cmesh status` / `cmesh job` show
`waiting for job 12 (3/10 tasks done)`; a waiting job is never reported as
unschedulable.

When a dependency finishes with any task failed or cancelled (including a
`cmesh cancel` of it, or of a job *it* depends on), the coordinator cancels
the dependent job: all its tasks become `Cancelled` (none ever ran) and
`cmesh job` / `cmesh status` show `cancelled: dependency job 12 failed (2 of
10 tasks failed)`. This cascades along the chain (`dependency job 13 was
cancelled because one of its own dependencies did not succeed`). The cancel
is written in the same storage batch as the result that caused it, after
it. `cmesh wait` and `submit --wait` exit with status 2 for such a job.

Submitting with `--after` on a job that already succeeded is satisfied
immediately; on a job that already failed, an unknown job, or a job that
was already deleted by retention, the submit is refused (nothing is
created). Job ids only grow and a job can only name existing jobs, so
dependency cycles cannot be formed. If a dependency is deleted in the
milliseconds between that check and the commit of the new job, the new job
is cancelled with `dependency job 12 no longer exists`.

**Retention.** A finished job that an *unfinished* job depends on is never
deleted by retention (`--finished-ttl-hours`, `--max-finished-jobs`), so
`cmesh status` may briefly show more finished jobs than the limit. Once
every dependent has finished, normal retention applies again. So a
dependent never fails because its dependency expired while it waited or
ran, and `--inputs-from` outputs stay pinned. For `--inputs-from`, the
dependent additionally pins the dependency's output files (and its combined
input manifest) as `job:<dependent>` when it is released; those pins live
exactly as long as the dependent job, independently of the dependency's
own retention.

**Restart.** Dependency edges are part of the job's stored spec. On restart
every unfinished job's dependencies are re-evaluated against the restored
jobs: it waits for unfinished ones, runs if all succeeded, and is cancelled
if one did not succeed or is missing. This covers a crash after the
dependency's failure was committed but before the dependent's cancel was:
the cancel is decided again and committed at start. The `--inputs-from`
manifest is rebuilt; it is a pure function of the dependency outputs, so a
job whose tasks already ran with it gets the same digest. The
`cancel_reason` of a job the coordinator cancelled is stored with the
cancel, in the same batch, so after a restart it is still shown (and
`cmesh wait` still exits 2) even once retention has deleted the
dependency, and for an `--inputs-from` staging failure, where every
dependency succeeded. Only a cancelled job without a stored reason gets
one re-derived from a retained dependency that did not succeed; that
cannot happen to a job cancelled by a 1.2 coordinator, except a job a
user cancelled while a dependency it waited for later failed, which may
show that failure as its reason after a restart.

**Data handoff limits** (`--inputs-from`): the combined input manifest must
fit the manifest limits (at most 1,000,000 files in total, 256 MiB of
manifest, paths at most 1024 bytes including the `deps/<job>/<index>/`
prefix) and must not reuse a path of the job's own `--input`s. Otherwise
the job is cancelled with the reason (`cancel_reason: cannot stage the
outputs of its dependencies: …`). The coordinator builds at most two such
manifests at a time (a build can hold hundreds of MiB, and after a restart
every released job asks for one at once); the others wait, shown as
`preparing the outputs of job 12 as inputs`. Each task of the dependent stages
**all** outputs of every task of the `--inputs-from` jobs, so a worker
downloads them all (once per worker, through its cache).

### Storage failure (disk full, I/O error, database locked)

The coordinator keeps running from memory. Each failed batch is logged.

* A `submit` is committed **before** the job can run: the coordinator
  reserves an id, writes the job, and only creates it in the scheduler once
  the commit succeeded. If the commit fails the client gets
  `error: job not saved, nothing was run: …` and no task of it ever runs.
  If the coordinator crashes after the commit but before the reply, the job
  exists and will run, but the client saw an error; resubmitting with the
  same `--request-id` returns that job instead of creating a second one
  (1.0.1+, see above).
* A `cancel` takes effect immediately and is then committed; if that commit
  fails the client gets `error: accepted but not persisted: …` and the
  cancel does not survive a restart: the job continues, and the tasks the
  cancel stopped run again. For a service replica that had started, this
  counts as a restart. Cancel again once storage works to make it last. (Up
  to 1.4.0 the tasks that were running when the job was cancelled stayed
  cancelled after the restart. A coordinator that starts on such a state
  directory runs them again, unless the job has finished since.)
* Everything else (task results, finish marks, deletions by retention) has
  already happened in memory. If it cannot be saved, the coordinator logs
  that, keeps it, and tries again every second until it can. No restart is
  needed once storage works. If the coordinator stops before that, the
  unsaved results are lost and those tasks run again.
* Changes of one job are saved in order: while a result cannot be saved,
  neither can the job's finish mark. The job shows `finished` but not
  `durable`, so `cmesh wait` keeps waiting (it prints that it is waiting
  for the commit) instead of reporting an outcome a restart could still
  change.
* One change that cannot be saved does not hold up other jobs.
* Collected outputs are stored on the coordinator's disk too. If they do not
  fit, the task **waits**: its worker keeps the finished outputs and tries
  again, at most 15 s apart, for as long as it takes. No attempt is used up,
  the command does not run again, and the time it waits does not count
  against `--timeout`. The task stays `running` and holds its slot, so a full
  disk also slows down the production of more outputs. `cmesh job` and
  `cmesh status` show `waiting for disk space on the coordinator …`. Free
  some space, or cancel the job if its outputs can never fit. If the worker
  or the coordinator stops meanwhile, the task runs again. This needs a
  coordinator and a worker from 1.5.1 on; otherwise the attempt fails
  (`collecting outputs: … No space left on device`) and is retried at once,
  which can use up all attempts within seconds.
* That is about the disk. Outputs over the store's own limit
  (`--artifacts-max-bytes`) still fail the attempt, and so does a full disk
  on the worker.
* Reading needs no space: with a full disk, tasks still get their inputs and
  `cmesh fetch` works.
* A coordinator that cannot write to its state directory does not start. It
  leaves the directory as it is, so it starts normally once there is space.
* If another program holds the database's write lock when the coordinator
  starts, it waits up to 5 s for it. (Up to 1.6.0 it failed at once.)

Up to 1.4.1 a failed write was not tried again. A job could then be reported
`durable` although one of its results was missing, and after a restart that
task ran again. A newer coordinator does not trust such a finish mark: the
job is unfinished until the missing tasks have run and are saved.

### Two coordinators on one state directory

The second one is refused (`another coordinator is using the state
directory`) before it changes anything there. It waits up to 5 s first, so a
restart may overlap with the old process shutting down. The operating system
drops the lock (`coordinator.lock`) with the process, so nothing needs
cleaning up after a crash or kill. On a network file system without locks
the coordinator only warns.

### Coordinator disk lost

Jobs, credentials and the TLS identity are gone. A new coordinator has a new
fingerprint and new tokens; every worker must be restarted with them. If that
matters to you, make backups: [backup.md](backup.md) has the procedure, and
what an older backup brings back.

## Outputs

*(1.1, jobs with `--collect`.)* Outputs follow the same rule as results:
**only the run that holds the task's current lease, and whose result the
coordinator accepts, ever publishes outputs.** A worker uploads its outputs
as *candidates* of its lease (pinned `candidate:<lease>` in the
coordinator's artifact store, downloadable by nobody), then reports their
manifest in `task_done`. The coordinator publishes them (pins them
`job:<id>`, which makes them fetchable) only if:

1. the manifest and every blob it lists are in the store, and their total
   is within `--max-output-bytes`; and
2. the scheduler accepts the result (right worker, current lease, task
   still running); and
3. the result is a success.

Otherwise the lease's candidates are released and later deleted by blob GC.
Task by task:

| What happens | Outputs |
|---|---|
| Task succeeds, outputs check out | Published after the result is committed, before the job is reported `durable`. `cmesh fetch` gets them. |
| Publishing them fails | Logged and tried again until it works; the job is not `durable` before that. If the stored outputs are damaged or gone, the coordinator gives up, and `cmesh fetch` fails. |
| Task succeeds, but the reported manifest or a blob is missing, invalid (e.g. a `../` path), or over the limit | The attempt is turned into a **failure** (`outputs rejected: …`) and retried like any other; never a success without outputs. |
| Task succeeds, worker reports no outputs | Same: failed attempt, retried. |
| Task fails (non-zero exit, timeout) | Nothing is collected; nothing is published. |
| Collection fails on the worker (limit, symlink) | Failed attempt (`collecting outputs: …`), retried. |
| Upload fails on the worker (connection dropped, coordinator busy or restarting) | The worker retries the upload once on a fresh connection, resuming what already arrived; if that fails too, failed attempt (`collecting outputs: …`), retried. |
| Outputs do not fit on the coordinator's disk | The task waits until they do, see [above](#storage-failure-disk-full-io-error-database-locked). What was sent of the file that did not fit is deleted at once. |
| Several tasks (on one or several workers) upload the same new output at once | Each sender streams its own copy; the first complete, verified one is published and the others are verified and deduplicated. All of them succeed. |
| Worker crashes or disconnects, before or **during** upload | Task requeued; the lease's candidates are released at once, and its partial uploads are aborted (their quota reservation freed). The rerun publishes its own outputs only. |
| Worker evicted by heartbeat timeout **after** uploading | Same: its lease is dead, candidates released; any later request on its data connections is refused, and a late `task_done` is stale. |
| An upload that was already streaming finishes **after** the lease ended (result accepted, eviction, cancel) | The upload completes, but the hub notices the lease is over and unpins it again: nothing stays pinned `candidate:<lease>`, and blob GC can delete it. |
| Half-open partition: the old and new run both finish | Only the run whose lease is current is accepted; the other's result is stale and its candidates are released. |
| Duplicate or forged `task_done` for a lease the sender does not hold | Stale; it changes nothing, and does not release the candidates of the worker that does hold the lease. |
| `cmesh cancel` while running | Task becomes `Cancelled`; its result is stored but outputs are never published; candidates released. |
| Coordinator crashes after committing an accepted result but before publishing | At start the coordinator publishes the candidates of every lease with a committed successful result, and releases all other candidates. |
| Coordinator crashes before committing the result | The task reruns (at-least-once); the old run's candidates are released at start. |
| Coordinator restart between submit and completion | Inputs stay pinned by the job; workers fetch them after reconnecting. |
| Job deleted by retention | Its `job:<id>` pins go; blob GC deletes unreferenced blobs that have been idle for an hour. Fetch outputs before `--finished-ttl-hours`. |

Because execution is at-least-once, a task's **side effects** in its
workspace may happen twice on two machines; only one set of outputs is
ever published. A worker can still report fabricated outputs for a lease it
legitimately holds (see [security-model.md](security-model.md)).

Fetching: `cmesh fetch` writes each file under a temporary name
(`.<name>.cmesh-part-<random>`) in the same directory and renames it into
place only after its digest is verified. A fetch that is interrupted, even
killed, never leaves an unverified file under a final name; the next fetch
into the same directory removes the leftover temporary files and succeeds
without `--force`. (Do not run two fetches into the same directory at
once.)

Inputs: a submit is refused unless the input manifest and every blob are in
the coordinator's store (`… upload the inputs first`); once accepted, the
job pins them, so they cannot be collected while the job exists. A worker
that cannot fetch or verify an input fails the attempt (`failed to start:
fetching inputs: …`), which is retried.

## Process trees

A task's command usually starts other programs (`sh -c "blender …"`,
`cmd /C "render.bat"`). The worker tracks the whole tree, not just the
shell:

* **Unix:** each task runs in its own process group; the worker kills the
  group with `killpg(SIGKILL)`. A descendant that calls `setsid` or
  `setpgid` leaves the group and escapes.
* **Windows:** each task runs in its own Job Object with
  `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`. The shell is created suspended,
  assigned to the job and only then resumed, so it cannot start a process
  outside the job; every descendant joins the job automatically and cannot
  break away from it. Closing the job handle kills every process in it.
  If the job cannot be created or the shell cannot be assigned to it, the
  shell is killed before it runs and the attempt fails with
  `error: "failed to start: cannot … job object: …"`; a task never runs
  unconfined.

The tree is killed on timeout, on cancel and when the worker's connection
ends. After a task exits normally it is **not** killed, on either platform:
background processes the task deliberately started keep running (on
Windows the worker clears the job's kill-on-close limit before closing it).
This keeps the 1.0 behaviour; if you want a clean machine after each task,
have the task wait for or stop what it started.

### Service replica starts and restarts (1.3 services)

A service replica starts only after its start is committed (since the
CM13-04 fix, after 1.3.0-rc.4). The coordinator writes the replica's
`running` record and waits for the commit, honouring `--durable-fsync`,
before it sends the worker the assignment. A batch task's start is not
persisted: it starts at once and, after a crash, runs again.

- **A restart is counted when it becomes due, not when it starts.** A
  replica's restart is counted at the event that makes it due: its exit
  (`attempts`), the loss of its worker, or a coordinator restart that found
  it `running` or stopped by a cancel that was never saved (`losses`). The
  next start comes later: after the restart backoff, once a worker can take
  the replica, or never, if the service is stopped first. So while a
  replica waits to start again, `restarts` already includes that restart,
  and it keeps it if the service is stopped in the gap. Example: a replica
  that starts 3 times, exits a 3rd time and is stopped during the backoff
  shows `restarts` 3.
- **`restarts` never undercounts.** For every replica, `restarts` is at
  least its starts minus one, however often the coordinator or its workers
  crash. Each start follows a committed record, and every start but the
  first is preceded by the event that counted it.
- **`restarts` can overcount** by one per coordinator crash that falls
  between the commit and the worker starting the process, and by one per
  lost worker that had already been sent the assignment but had not started
  it: the dispatch is counted although nothing started. The coordinator
  cannot tell this apart from a started replica.
- **The bound.** For each replica, with *k* such crashes and losses:
  `starts − 1 ≤ restarts ≤ starts + k`. While the replica's latest start is
  still running, or the service was stopped while it ran, `restarts` is at
  most `starts − 1 + k`. The extra one above that appears only while a
  restart is due but not yet started, and stays if the service is stopped
  before it starts. `restarts` is therefore at least the real restarts and
  never more than one ahead of them, apart from the *k* allowance. With
  workers older than 1.3.0-rc.7, each attempt that never started also counts
  one, on top of *k* (see the next bullets). A service's `restarts` is the
  sum over its replicas, so these allowances add up: a service stopped while
  two replicas wait out their backoff is two ahead.
- **Cancelled, lost or replaced while committing.** If the service is
  stopped, the worker is lost, or the replica is dispatched again before the
  commit lands, the assignment is not sent. A stopped service's replica is
  released as if the worker had reported it killed. A worker lost before it
  was sent the assignment counts no restart: the replica never ran there
  (CM13-05, fixed after 1.3.0-rc.5, which counted one).
- **A failed commit starts nothing.** The replica goes back to pending,
  counts nothing, and is tried again 1 s later. A coordinator whose storage
  keeps failing therefore starts no new replicas; the log says
  `cannot commit replica start records`.
- **An attempt that never started counts nothing.** When the worker cannot
  start the replica's process (no free port, its workspace or inputs cannot
  be prepared, the spawn fails, or the broker refuses it), the replica waits
  out its restart backoff and is tried again, but `restarts` and `attempts`
  do not change. The task's last result shows why: usually
  `failed to start: …`, or for inputs `timed out after Ns (fetching
  inputs)`, `this worker has no artifact store …` or `the coordinator does
  not support artifacts …`.
  This needs a 1.3.0-rc.7 or later worker: an older one does not say whether
  the process started, so its failed attempts count as before (CM13-06,
  fixed after 1.3.0-rc.6). A broker result in state `error` counts, since
  the broker does not say whether the workload ran.

Design and tests: [CM13-04](design/cm13-04-service-start-durability.md).

### Exec health checks (1.3 services)

An exec health check (`--health exec:<command>`) gets the same treatment
as a task, with one difference: its tree is **always** ended, including
after it exits normally. A check is a probe, so nothing it starts may
outlive it.

* **Unix:** the check runs in its own process group. The worker waits for
  the check's shell to exit without reaping it, so the group id cannot be
  reused, then kills the group with `killpg(SIGKILL)` and reaps the shell.
* **Windows:** the check runs in its own Job Object, started suspended as
  above, and the job is closed when the check ends.

The tree is also ended when the check is abandoned:

* on a check timeout;
* when the service is stopped;
* when the replica exits;
* when the worker shuts down or its connection ends.

This is process-tree cleanup, not isolation. A process that leaves the
check's process group on purpose (`setsid`, `setpgid`, a daemonizing double
fork) is not tracked; containing that is what `--isolation broker` is for,
and services cannot use it yet. If the worker process itself is killed with
SIGKILL on Unix, nothing runs to end a check's tree, as for tasks.

## Limits worth knowing

* **Output is a tail.** Only the last 8 KiB of stdout and of stderr is kept,
  per task, for the latest attempt. Write real results to files.
* **Output is bounded by the coordinator, not the worker.** Whatever a
  worker sends, the coordinator keeps at most 8 KiB of stdout and of stderr
  per result (and 1 KiB of error text). Each job also has a 64 MiB output
  budget: once a job has stored that much, later results keep only their
  last 256 bytes. Worst case for a million-task job is therefore roughly
  0.5 GiB of output instead of 16 GiB. The budget counter restarts with the
  coordinator, so it is approximate across restarts.
* **Background processes.** The process tree is killed on timeout,
  abort and disconnect, but not after a task exits normally, on every
  platform. A task that leaves a daemon running and holding its stdout open
  keeps the task "running" until the timeout.
* **Unplaceable jobs wait.** A job whose `--require`, `--min-mem`, `--mem`
  or `--cpus` no connected worker can satisfy stays pending until such a
  worker joins; `submit` accepts it. `cmesh status`, `cmesh job` and the
  `--wait` progress say why (1.0.1+), e.g. `waiting: no workers
  connected`, `waiting: requires tag gpu: no connected worker has it`,
  `waiting: needs 12000 MiB per task: largest worker offers 8000`.
  Reasons describe *connected* workers only, and are computed when you ask.
* **Finished jobs expire** after `--finished-ttl-hours` (168) or beyond
  `--max-finished-jobs` (1,000), whichever comes first. Read results (and
  `cmesh fetch` outputs) before then. A job an unfinished job depends on is
  kept until that job finishes.
* **Workspaces are deleted** after each task (1.1). Anything a task writes
  that its `--collect` patterns do not match is gone afterwards; use
  `cmesh worker --keep-workspaces` to debug.
