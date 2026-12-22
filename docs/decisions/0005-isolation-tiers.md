# ADR 0005: Explicit isolation tiers and host capability discovery

* **Status:** Proposed. Not part of the 1.3.0 release candidate; awaiting
  the owner's decision. Branch `claude/isolation-tiers`, based on
  `claude/broker-fencing-leases` ([ADR 0004](0004-fenced-and-leased-broker-attempts.md)).
* **Date:** 2026-12-22
* **Context:** [ADR 0003](0003-execution-backends.md) reserved the names
  `container` and `microvm`. Sandbox has prototypes of both behind
  `broker.exec/v1`. **No released Sandbox offers either.** A microVM needs
  hardware virtualisation (`/dev/kvm`), which many hosts lack, and shares no
  directory with the host, so it runs on a copy of the workspace. Two things
  must therefore never happen without a word: running a job in another tier
  because the one it named is missing, and losing files the job wrote.

## Decision

* **A job runs in exactly the tier it names, or waits.** `--isolation` takes
  `native`, `broker`, `container` or `microvm`. A weaker tier is never a
  substitute. Neither is a stronger one: the tiers differ in what they return
  and in what they can run, so the job's owner chooses. There is no `auto`
  and no fallback setting.
* **`isolation` is the only authority.** A worker offers the tiers its
  broker lists in `isolation` of `broker capabilities --json`. The broker's
  `tiers` and `virtualization` fields (feature `tiers/v1`) are carried along
  for people, as reasons and KVM state. They never make a worker eligible.
  One further condition: `microvm` counts only if the broker also has
  `workspace_copy/v1`, without which it cannot be asked for.
* **A new field, `NodeInfo.tiers`.** It is not added to `NodeInfo.broker`,
  because a 1.3.0 coordinator takes that field to mean "runs `broker` jobs".
  A host that offers only `microvm` leaves `NodeInfo.broker` empty. Tier
  names are strings on the wire, so an unknown one is dropped instead of
  making the worker's whole hello unreadable.
* **A new protocol feature, `isolation_tiers`,** both ways. The client
  library sends a `container` or `microvm` job only to a coordinator that
  announced it. The coordinator places one only on a worker that announced it.
* **The worker checks again.** Before each `container` or `microvm` task it
  asks the broker again whether it runs that tier under that policy. If not,
  the attempt fails as not started. The request also names the tier, and the
  broker refuses a tier it does not run.
* **A success must name the tier.** A brokered task (`broker` included)
  succeeds only if the result's `effective_policy.isolation` equals the tier
  asked for. A result that names another tier, or none, is a failed attempt,
  and nothing it returned is published. The attempt counts, since something
  may have run. This needs a Sandbox with `effective_policy/v1`.
* **Waiting jobs say why, per cause:** `KVM absent on 2 workers; no access to
  /dev/kvm on 1 worker; no isolation tiers reported (no --broker, or an older
  cmesh) on 1 worker`.
* **`microvm` returns named files only.** Each `--collect` value becomes a
  declared `outputs` path. What cannot be declared is refused at submit:
  globs, directories, and `{i}`/`{job}` (which `--collect` never filled in).
  The broker fails a run whose declared output is missing or irregular
  (`output_invalid`), and refuses, before anything runs, an output at a path
  its policy denies writing. As a second line, a success whose result does
  not list every declared output is a failure here too.
  The other tiers run in the live workspace and keep glob patterns.
* **The job acknowledges the copy.** `JobSpec.workspace_copy` is required
  for `microvm` and refused otherwise, as in the contract. The CLI fills it
  in; `--workspace-scratch` and `--workspace-max` set its two bounds.
* Refused at submit for `microvm`: MCP servers, which the broker refuses too
  (`launch_refused`). `container` accepts them; each runs as its own session
  in the same tier.
  Refused for every brokered tier, as before: GPUs, services, `--cwd`.

## Old and new components

| Combination | What happens to a `container` or `microvm` job |
|---|---|
| New client, 1.3.0 or older coordinator | The client refuses to send it |
| Other sender, 1.3.0 coordinator | Its decoder rejects the unknown tier: an error |
| New coordinator, 1.3.0 or older worker | Never placed there. If it were, the worker could not decode the task |
| 1.3.0 coordinator, new worker with only `microvm` | Looks like a native-only worker. `broker` jobs do not go to it |
| 1.3.0 coordinator, database written by this version | Refused: the schema moves to 5 |

The schema version moves without a schema change, as 4 did. 1.3.0 skips a job
it cannot decode, so without the bump a downgrade would make such jobs vanish.
The cost is that no database can go back to 1.3.0 after an upgrade, even one
with no such job, without a pre-upgrade backup.

## Consequences

* A worker's offer is its own claim, like its tags and memory: whoever holds
  a worker token can claim any tier. Tiers protect hosts and other work from
  a task, not a job from a dishonest worker.
* A worker reports its tiers when it connects. One that gains KVM later must
  reconnect to be used; one that loses it fails tasks until then. A failed
  attempt counts, so a job can use up `--attempts` on such a worker.
* The tier in the result is the broker's own statement. The check catches a
  broker that ran something else and says so, or cannot say; it does not
  catch one that lies.
* **A Sandbox without `effective_policy/v1` can no longer complete `broker`
  tasks.** Its results name no tier, so every brokered task there fails
  after it ran. The revision CI pinned until 2026-12-22 (`1893840`) was one.
  With the Sandbox owner's agreement CI now pins `e1808d6`, on Sandbox's
  `main`, which has it.
* `cmesh status` shows each worker's tiers and KVM state (`--hardware` adds
  the reasons); `--json` gains `isolation` on a worker.
* KVM is discovered only through the broker. A worker without `--broker`
  reports nothing, even on a machine that has KVM.
* This makes no claim about how strong either prototype is as a boundary.

## Alternatives considered

* **Order the tiers and accept "at least".** A `broker` job on a microVM
  would silently lose every file it did not declare, and could not use MCP
  servers. Strength is also not one line: it depends on the host.
* **The worker probes `/dev/kvm` itself.** Two answers that can disagree,
  and KVM alone runs nothing.
* **Expand globs after the run.** Nothing is left to expand: the copy is
  gone. The broker would have to accept patterns.

## Tests

* `src/isolation/tiers_tests.rs`: every pair of tier asked and tier offered;
  incomplete offers; reasons per cause; the probe against `isolation`,
  `tiers` and `workspace_copy/v1` in contradiction; decoding by 1.3 shapes;
  claims bounded; undeclarable outputs and inconsistent jobs refused; the
  request's keys.
* `src/isolation/tests.rs`: every tier asked against every tier named in a
  result, and results that name none.
* `tests/tiers.rs`: end to end through a coordinator and workers with a
  **stand-in** broker script: waits, runs as `microvm`, `broker` job kept off
  the microVM-only host, a result naming another tier or none, a missing
  declared output, a tier lost after
  registration.
* `tests/mesh.rs`: nothing is sent to a coordinator with only `isolation`.
* All capabilities are hand-written fixtures marked as proposed
  (`tests/fixtures/broker-exec-v1/proposed/`). **No real microVM or container
  backend was exercised.**
