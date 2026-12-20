# Release-candidate evidence

This branch holds no code, only records. Each directory is one frozen candidate: its manifest, its per-target build records and a provenance note.

- [1.2.3](1.2.3/PROVENANCE.md) at `62fbc19`: frozen ref `candidate/1.2.3`. See its [release package](1.2.3/RELEASE.md).
- [1.3.0-rc.2](1.3.0-rc.2/PROVENANCE.md) at `36f688d`: frozen ref `candidate/1.3.0-rc.2`. This is the current 1.3 candidate, reconciled with 1.2.3, and needs its own independent review.
- [1.3.0-rc.1](1.3.0-rc.1/PROVENANCE.md) at `0979592`: superseded by rc.2; frozen ref `candidate/1.3.0-rc.1`.
  - This is a candidate only. It will be reconciled with 1.2.3 after that lands, and a changed revision needs fresh verification.

**Historical, never to be published:** 1.2.2 at `278c45e` (branch `release-1.2.2`), held because of RUSTSEC-2026-0459.

**What is never recorded here:** Alpha 001 pins, acceptance contracts and verdicts. They are owned by Noetform Assurance and untouched.
