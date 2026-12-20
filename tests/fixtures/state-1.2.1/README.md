# Coordinator database written by ComputeMesh 1.2.1

`state.db` was written by the released `cmesh 1.2.1` binary (schema 3,
bundled SQLite 3.50.2), checkpointed by a clean shutdown:

- job 1 `done-in-1.2.1`: 3 tasks (`echo from-1.2.1-{i}`), all succeeded;
- job 2 `pending-from-1.2.1`: 2 tasks (`echo resumed-{i}`), submitted with no
  worker connected, so still pending.

`tests/upgrade.rs` opens it with the current version (schema 4, bundled
SQLite 3.54.1): the migration, the persisted jobs and recovery of the
pending one must all survive the SQLite upgrade. Never regenerate it with a
newer version; add a new fixture instead.

How it was made (2026-12-20):

```sh
cmesh coordinator --listen 127.0.0.1:47811 --state-dir coord &
cmesh worker -c 127.0.0.1:47811 -f "$fp" -t "$worker_token" --name fx-worker &
cmesh submit -r 1:3 --name done-in-1.2.1 --wait -- echo from-1.2.1-{i}
kill %2                      # the worker
cmesh submit -r 1:2 --name pending-from-1.2.1 -- echo resumed-{i}
kill -TERM %1                # clean coordinator shutdown
```
