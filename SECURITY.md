# Security policy

ComputeMesh runs shell commands on other machines by design, so security
reports are taken seriously. Please read the
[security model](docs/security-model.md) first: it lists what ComputeMesh
protects against and what is deliberately out of scope (for example, an
admin running commands on workers, or tasks reading the worker user's files,
are features, not vulnerabilities).

## Supported versions

| Version | Supported |
|---|---|
| 1.x (latest minor) | Yes: security fixes are released as 1.x patch versions |
| 0.1 | No. It sent traffic, including its token, in plaintext; upgrade to 1.x |

## Reporting a vulnerability

**Do not open a public issue.** Use GitHub's private vulnerability reporting
on this repository (the **Security** tab, then **Report a vulnerability**).
If that isn't available to you, open a public issue that says only that you
have a security report and ask for a private contact, without any details.

Please include:

* the ComputeMesh version (`cmesh --version`) and platform;
* what an attacker needs (network access only? a worker token? the admin
  token?) and what they gain;
* steps to reproduce or a proof of concept.

What to expect: an acknowledgement within a week, an assessment of severity
against the [security model](docs/security-model.md), and coordinated
disclosure once a fix is released. We will credit you in the changelog
unless you prefer otherwise.

## Especially interesting

* Anything that lets someone **without the admin token** run a command on a
  worker.
* Anything that lets someone **without a token** affect the coordinator
  beyond the documented denial-of-service limits.
* Bypassing fingerprint pinning, or making a worker or client talk to a
  coordinator other than the pinned one.
* A stale or forged result being accepted for a task (lease bypass).
* Secrets (keys, tokens) written to disk with weaker permissions than
  documented, or leaked into logs other than the coordinator's own startup
  banner.
