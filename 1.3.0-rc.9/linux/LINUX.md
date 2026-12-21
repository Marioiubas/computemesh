# 1.3.0-rc.9 on Linux: independent rebuilds and runs

Done by the implementing agent on 2026-12-21, in Docker on a macOS arm64 host: Docker Desktop with the Linux 7.0 linuxkit kernel. The arm64 Linux target runs natively and x86_64 under emulation. The candidate binaries are the CI ones from `release-candidate-e4a7c96a4b9391d2a5e4ded294b9ef702e910cd9`. This is not an acceptance verdict.

## Rebuilds from source (`rebuild.sh`, `scripts/build-release.sh`)

| Target | Archive | Binary |
|---|---|---|
| aarch64-unknown-linux-gnu | byte-identical to CI (`e6463dde…`) | byte-identical (`fe94a9fc…`) |
| x86_64-unknown-linux-gnu | byte-identical to CI (`42cb7a1a…`) | byte-identical (`6de15b44…`) |

The build environment matches CI's runner: `ubuntu:22.04`, glibc 2.35, Rust 1.96.0 pinned by the script.

**gcc has to match exactly.** The first arm64 rebuild used Ubuntu's current gcc-11 package (`11.4.0-1ubuntu1~22.04.5`) and gave a different binary. CI's runner image (2026-12-13) had `~22.04.4`. gcc compiles the bundled SQLite.
- With every package from the `gcc-11` source downgraded to `~22.04.4` (from Launchpad; see `Dockerfile.arm64fix` and `Dockerfile.amd64fix`), both targets match.
- Ubuntu's snapshot archive serves amd64 but not arm64 (HTTP 401), so the downgrade from Launchpad is used for both.
- The only lines that differ in the build records are `host:` and `runner_image:`. See `local-*.buildinfo`.

So independent rebuilds of the Linux targets need the gcc package version that CI used, which the build record names in its `cc:` line.

## Runs (`run.sh`, as a non-root user)

The full results are in `summary-arm64.txt` (3 runs of each core case) and `summary-x86_64.txt` (1 run, under emulation).

| Check | arm64 Linux | x86_64 Linux |
|---|---|---|
| CM13-04 scenario | CONSISTENT 3 of 3 | CONSISTENT 1 of 1 |
| CM13-01/D-1 services check | PASS | PASS |
| Cancellation exit code | PASS | PASS |
| 1.2.3 database opened by rc.9 | PASS | PASS |
| rc.9 database opened by 1.2.3 | refused (schema 4 > 3) | refused |
| e6, failed start | 0/0, then 1 start / `restarts` 0, 3 of 3 | same, 1 of 1 |
| e10, stopped during backoff | 3 starts / 3, 3 of 3 | same |
| e11, worker lost with no replacement | 1 / 1, 3 of 3 | same |
| e12, 2 replicas stopped during backoff | 6 / 6 (one ahead per replica), 3 of 3 | same |
| a–d, e1–e5 | within the contract | within the contract |
| e9, crash loop | no undercount (6/6) | no undercount (8/7) |
| Leftover processes | none | none |

All counts are the same as on macOS, and all are within the documented per-replica bound.

The e10 and e11 scripts still print the pre-rc.8 verdict (VIOLATION). Their `VERDICT8` line applies the current bound and says WITHIN.

## Not covered

- Windows: no run and no rebuild.
- A real Linux kernel on bare metal or a VM other than Docker Desktop's.
- x86_64 timing under emulation is not representative. It was a single pass.
