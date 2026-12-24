# Packages

## Debian and Ubuntu

Releases after 1.4.1 have a `.deb` for x86_64 (`amd64`) and arm64, next to the
archives. It holds the same `cmesh` binary as the archive and needs glibc
2.34 or newer: Debian 12, Ubuntu 22.04, or later.

```sh
# From https://github.com/Marioiubas/computemesh/releases, together with
# SHA256SUMS:
sha256sum --ignore-missing -c SHA256SUMS
sudo apt install ./cmesh-v<version>-x86_64-unknown-linux-gnu.deb
```

There is no apt repository, so `apt upgrade` does not find new versions:
install the newer `.deb` the same way.

### Running the worker with systemd

The package adds a unit, `cmesh-worker`, but does not start it. It runs
`cmesh worker` as the user `computemesh`, which the package creates. Tasks run
as that user too, so they cannot read files that are private to your own
account, but they are [not sandboxed](security-model.md#non-goals).

1. Copy the settings file, readable by root only because it holds a token:

   ```sh
   sudo install -D -m 600 /usr/share/doc/computemesh/examples/worker.env \
       /etc/computemesh/worker.env
   ```

2. Edit `/etc/computemesh/worker.env`: the coordinator's address, its
   fingerprint, and a worker token. `cmesh token create` makes one for this
   machine that can be revoked on its own. Further `cmesh worker` options go
   into `CMESH_WORKER_ARGS`.

3. Start it, now and at every boot:

   ```sh
   sudo systemctl enable --now cmesh-worker
   journalctl -u cmesh-worker -f
   ```

Good to know:

- **Upgrades do not restart a running worker**, because that would stop its
  tasks. Run `sudo systemctl restart cmesh-worker` when it suits you; stopped
  tasks run again.
- The artifact cache and workspaces are in `/var/lib/computemesh/worker`.
- For AMD and Intel GPUs, the user usually has to be in the group `render`:
  `sudo usermod -aG render computemesh`, then restart the worker.
- Removing the package stops the worker. `/etc/computemesh`,
  `/var/lib/computemesh` and the user stay; delete them by hand if you no
  longer need them.

There is no unit for the coordinator: on its first start it prints its
credentials, and they do not belong in a system log.

## Homebrew

```sh
brew install Marioiubas/tap/computemesh
```

This installs the prebuilt release archive on macOS and Linux (x86_64 and
arm64). `brew upgrade` finds new versions once the tap has them.

The formula is in
[Marioiubas/homebrew-tap](https://github.com/Marioiubas/homebrew-tap), and
`scripts/homebrew_formula.py` writes it. After each release, with a checkout
of the tap next to this one:

```sh
gh release download v<version> --repo Marioiubas/computemesh --pattern SHA256SUMS
python3 scripts/homebrew_formula.py SHA256SUMS > ../homebrew-tap/Formula/computemesh.rb
```

Then commit and push it there.

## How the packages are built

`scripts/build-release.sh` builds the `.deb` from the archive it has just made,
with `scripts/package_deb.py`. The `.deb` is
[reproducible](reproducible-builds.md) like the archive, and is listed in
`SHA256SUMS`. To build one from a release archive, on any platform:

```sh
python3 scripts/package_deb.py cmesh-v<version>-x86_64-unknown-linux-gnu.tar.gz .
```

`scripts/test-deb.sh` installs a package, runs a job through the systemd
worker, and removes it again. CI runs it for both architectures.
