//! Data handoff between dependent jobs (`--inputs-from`).
//!
//! When every dependency of a job with `inputs_from` has succeeded, the
//! scheduler asks for that job's effective input manifest
//! ([`crate::scheduler::DepEvent::NeedsInputs`]). It is built here from the
//! job's own input manifest plus every output manifest of each
//! `inputs_from` dependency, re-rooted at
//! `deps/<job id>/<task index>/<path>`. Only a new manifest is written: its
//! entries reference the blobs the dependencies already published, so no
//! file is copied on the coordinator. The manifest and every blob it lists
//! are pinned `job:<id>`, so they stay as long as the dependent job does,
//! independently of the dependency's own retention.
//!
//! The manifest is a pure function of its inputs (canonical encoding), so
//! a restarted coordinator rebuilds exactly the same digest for a job whose
//! tasks already ran with it.

use crate::artifacts::{
    BlobStore, Digest, Entry, Manifest, RelPath, MAX_ENTRIES, MAX_MANIFEST_BYTES,
};
use crate::hub::job_owner;
use crate::protocol::DEPS_DIR;
use crate::scheduler::InputsPlan;

/// Builds, stores and pins the combined input manifest of `plan.job`.
/// Blocking (reads manifests from and writes one to `store`). The error is
/// a readable reason, shown as the job's cancel reason.
pub fn build_inputs(store: &BlobStore, plan: &InputsPlan) -> Result<Digest, String> {
    let mut entries: Vec<Entry> = match &plan.base {
        Some(d) => store
            .get_manifest(d)
            .map_err(|e| format!("its own input manifest {d}: {e}"))?
            .entries()
            .to_vec(),
        None => Vec::new(),
    };
    for (dep, tasks) in &plan.deps {
        for (index, outputs) in tasks {
            // A successful task of a collecting job always reports outputs
            // (possibly an empty manifest); be lenient with `None`.
            let Some(md) = outputs else { continue };
            let m = store
                .get_manifest(md)
                .map_err(|e| format!("outputs of job {dep} task {index}: {e}"))?;
            if entries.len() + m.len() > MAX_ENTRIES {
                return Err(format!(
                    "the outputs of its dependencies add up to more than {MAX_ENTRIES} files, \
                     the most one task's inputs may hold"
                ));
            }
            let root = RelPath::parse(&format!("{DEPS_DIR}/{dep}/{index}"))
                .map_err(|e| format!("job {dep} task {index}: {e}"))?;
            for e in m.entries() {
                let path = root
                    .join(&e.path)
                    .map_err(|err| format!("output {} of job {dep}: {err}", e.path))?;
                entries.push(Entry { path, ..e.clone() });
            }
        }
    }
    let m = Manifest::new(entries).map_err(|e| format!("combined inputs: {e}"))?;
    let size = m.to_canonical_json().len() as u64;
    if size > MAX_MANIFEST_BYTES {
        return Err(format!(
            "the combined input manifest would be {size} bytes, over the limit of \
             {MAX_MANIFEST_BYTES} (too many or too long file names)"
        ));
    }
    let owner = job_owner(plan.job);
    let d = store
        .put_manifest(&m, Some(&owner))
        .map_err(|e| format!("storing the combined input manifest: {e}"))?;
    store
        .pin_manifest(&m, Some(&d), &owner)
        .map_err(|e| format!("pinning the combined inputs: {e}"))?;
    let missing = store
        .missing(&m)
        .map_err(|e| format!("checking the combined inputs: {e}"))?;
    if let Some(first) = missing.first() {
        return Err(format!(
            "{} input blob(s) are missing from the coordinator's artifact store (first: {first})",
            missing.len()
        ));
    }
    Ok(d)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::artifacts::StoreConfig;

    fn store() -> (tempfile::TempDir, BlobStore) {
        let tmp = tempfile::tempdir().unwrap();
        let store = BlobStore::open_dir(
            tmp.path().join("a"),
            StoreConfig {
                durable: false,
                ..Default::default()
            },
        )
        .unwrap();
        (tmp, store)
    }

    fn manifest(store: &BlobStore, files: &[(&str, &[u8])]) -> Digest {
        let mut entries = Vec::new();
        for (p, c) in files {
            let (d, n) = store.put_reader(*c, None, None).unwrap();
            entries.push(Entry {
                digest: d,
                executable: false,
                path: RelPath::parse(p).unwrap(),
                size: n,
            });
        }
        store
            .put_manifest(&Manifest::new(entries).unwrap(), None)
            .unwrap()
    }

    #[test]
    fn combines_without_copying_and_pins_for_the_dependent() {
        let (_t, s) = store();
        let base = manifest(&s, &[("script.sh", b"echo hi")]);
        let o1 = manifest(&s, &[("out/a.png", b"A"), ("log.txt", b"same")]);
        let o2 = manifest(&s, &[("out/a.png", b"B"), ("log.txt", b"same")]);
        let blobs_before = s.stats().unwrap().blob_count;
        let plan = InputsPlan {
            job: 9,
            base: Some(base),
            deps: vec![(4, vec![(1, Some(o1)), (-2, Some(o2)), (3, None)])],
        };
        let d = build_inputs(&s, &plan).unwrap();
        // Only the manifest itself is new.
        assert_eq!(s.stats().unwrap().blob_count, blobs_before + 1);
        let m = s.get_manifest(&d).unwrap();
        let paths: Vec<&str> = m.entries().iter().map(|e| e.path.as_str()).collect();
        assert_eq!(
            paths,
            vec![
                "deps/4/-2/log.txt",
                "deps/4/-2/out/a.png",
                "deps/4/1/log.txt",
                "deps/4/1/out/a.png",
                "script.sh"
            ]
        );
        let pinned = s.pins(&job_owner(9)).unwrap();
        assert!(pinned.contains(&d));
        for e in m.entries() {
            assert!(pinned.contains(&e.digest));
        }
        // Deterministic: a rebuild (after a restart) gives the same digest.
        assert_eq!(build_inputs(&s, &plan).unwrap(), d);
    }

    #[test]
    fn conflicts_and_missing_manifests_are_reasons() {
        let (_t, s) = store();
        let base = manifest(&s, &[("deps/4/1/x", b"user file")]);
        let o = manifest(&s, &[("x", b"output")]);
        let plan = InputsPlan {
            job: 9,
            base: Some(base),
            deps: vec![(4, vec![(1, Some(o))])],
        };
        let e = build_inputs(&s, &plan).unwrap_err();
        assert!(e.contains("duplicate path deps/4/1/x"), "{e}");
        let plan = InputsPlan {
            job: 9,
            base: None,
            deps: vec![(4, vec![(1, Some(Digest::of_bytes(b"gone")))])],
        };
        let e = build_inputs(&s, &plan).unwrap_err();
        assert!(e.starts_with("outputs of job 4 task 1"), "{e}");
        // Paths that become too long under deps/<job>/<index>/ are refused.
        let long = vec!["d".repeat(200); 5].join("/") + "/01234567890";
        assert_eq!(long.len(), 1016);
        let o = manifest(&s, &[(&long, b"x")]);
        let plan = InputsPlan {
            job: 9,
            base: None,
            deps: vec![(4, vec![(1, Some(o))])],
        };
        let e = build_inputs(&s, &plan).unwrap_err();
        assert!(e.contains("longer than 1024 bytes"), "{e}");
    }
}
