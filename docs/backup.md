# Backing up and restoring the coordinator

Everything the mesh cannot recreate is in the coordinator's state directory
(`--state-dir` / `CMESH_STATE_DIR`, default `~/.computemesh`). With a backup
of it, a new coordinator has the same fingerprint and tokens, so workers
reconnect without any change, finished jobs keep their results and outputs,
and unfinished jobs go on.

Workers need no backup: their state directory is a cache.

| Part | Without it |
|---|---|
| `coordinator-key.pem`, `coordinator-cert.pem` | New fingerprint: every worker and client must be set up again |
| `credentials.json` | New worker and admin tokens |
| `state.db`, and `state.db-wal` if it exists | All jobs, results and per-worker tokens are gone |
| `artifacts/blobs/` | Inputs and outputs of jobs are gone |
| `artifacts/index.db`, and `index.db-wal` if it exists | Nothing records which job needs which file: outputs cannot be fetched, and the files are deleted over time |

A backup contains the private key, the admin token and all job data in plain
text. Protect it like an SSH key.

`tests/backup.rs` runs the scripts on this page on Linux and macOS.

## Back up

This works while the coordinator is running, and nothing has to stop. It
needs the `sqlite3` command, version 3.27 or newer (macOS has it; on Debian
and Ubuntu: `apt install sqlite3`). Run it as the coordinator's user.

<!-- tested: backup -->
```sh
set -eu
umask 077
STATE=${CMESH_STATE_DIR:-$HOME/.computemesh}
BACKUP=${BACKUP:-$HOME/computemesh-backup-$(date +%Y%m%d-%H%M%S)}
mkdir "$BACKUP"
mkdir "$BACKUP/artifacts"
cp -p "$STATE/coordinator-key.pem" "$STATE/coordinator-cert.pem" "$STATE/credentials.json" "$BACKUP/"
# Keep this order: jobs, then the index of files, then the files.
sqlite3 -cmd '.timeout 10000' "$STATE/state.db" "VACUUM INTO '$BACKUP/state.db'"
sqlite3 -cmd '.timeout 10000' "$STATE/artifacts/index.db" "VACUUM INTO '$BACKUP/artifacts/index.db'"
cp -Rp "$STATE/artifacts/blobs" "$BACKUP/artifacts/"
```

The backup is good only if the script ends without an error. `cp` can fail
because the coordinator deleted a file it no longer needs at that moment:
delete that backup and run the script again. Then copy the backup to another
machine.

* **Never copy only `state.db`, or the databases of a running coordinator
  with `cp`.** Recent changes are in `state.db-wal`, also after the
  coordinator has stopped. A copy of `state.db` alone can be an empty
  database, and a coordinator started on it has no jobs and reports no error.
* The order matters because jobs go on during the backup. This way the files
  are at least as new as the jobs that need them.

### Without `sqlite3`

Stop the coordinator first. Its workers then stop their running tasks, which
run again later. Wait until the process has ended, then copy:

<!-- tested: backup-stopped -->
```sh
set -eu
umask 077
STATE=${CMESH_STATE_DIR:-$HOME/.computemesh}
BACKUP=${BACKUP:-$HOME/computemesh-backup-$(date +%Y%m%d-%H%M%S)}
mkdir "$BACKUP"
cp -p "$STATE"/coordinator-*.pem "$STATE/credentials.json" "$STATE"/state.db* "$BACKUP/"
cp -Rp "$STATE/artifacts" "$BACKUP/"
```

On Windows, stop the coordinator and copy the same files. (No test covers
that.)

## Restore

1. **Make sure the old coordinator is stopped and stays stopped.** Two
   coordinators with the same identity would both run the unfinished jobs.
2. **Move an old state directory away** (`mv ~/.computemesh
   ~/.computemesh.old`). Never copy a backup over one: a leftover
   `state.db-wal` damages the restored database. The script refuses a
   directory that exists.
3. Restore, with `BACKUP` set to the backup's directory:

   <!-- tested: restore -->
   ```sh
   set -eu
   umask 077
   STATE=${CMESH_STATE_DIR:-$HOME/.computemesh}
   mkdir "$STATE"
   cp -Rp "${BACKUP:?set it to the directory of the backup}/." "$STATE/"
   ```

4. **Skip the numbers that were already used.** The restored coordinator does
   not know the jobs submitted after the backup and would give their numbers
   to new jobs. Someone who still uses an old number would then fetch or
   cancel the wrong job. This leaves a gap of 10,000; use a larger one if
   more jobs than that were submitted since the backup. It also makes sure
   that no run of a task gets a number used before. You can leave this out if
   the coordinator never ran again after the backup, for example when you
   move it to another machine.

   <!-- tested: skip-numbers -->
   ```sh
   set -eu
   STATE=${CMESH_STATE_DIR:-$HOME/.computemesh}
   sqlite3 "$STATE/state.db" "
     UPDATE meta SET value = value + 10000 WHERE key = 'next_job';
     UPDATE meta SET value = value + 1000 WHERE key = 'epoch';"
   ```

5. **Look before the workers come back.** Start the coordinator on a port no
   worker uses, for example `cmesh coordinator --listen 127.0.0.1:7979`, and
   check that `cmesh coordinator --show-credentials` prints the fingerprint
   you know. With `-c 127.0.0.1:7979`, go through what is listed below. Then
   stop it.
6. Start the coordinator as usual, with the same version as before or a newer
   one. Workers reconnect on their own if the address is the same; otherwise
   restart them with the new `-c`. The fingerprint does not depend on the
   address.

### What an older backup brings back

The mesh is as it was at the time of the backup:

* **Revoked worker tokens work again.** Revoke them again
  (`cmesh token revoke`). If the admin token or the shared worker token was
  replaced since, the old ones are valid again too: start once with
  `--rotate-credentials`, which replaces both, and give workers and clients
  the new ones.
* **Cancelled jobs run again** if they were cancelled after the backup.
  Cancel them again.
* **Tasks that finished after the backup run again**, with all their side
  effects.
* Jobs submitted after the backup are gone, and so are their request ids:
  submitting one again with the same `--request-id` creates a new job.
* Worker tokens created after the backup are refused. Create new ones.
