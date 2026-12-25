use super::super::tests::{accept, gpu_node, job, node, service, service_node};
use super::super::{Completion, RETRY_WAIT};
use super::*;
use crate::protocol::JobSpec;

/// splitmix64: repeatable numbers without another dependency.
struct Rng(u64);

impl Rng {
    /// A number in `0..n`.
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % n
    }

    fn pick<T: Copy>(&mut self, of: &[T]) -> T {
        of[self.below(of.len() as u64) as usize]
    }

    fn percent(&mut self, p: u64) -> bool {
        self.below(100) < p
    }
}

fn why(s: &Scheduler, id: JobId) -> Vec<String> {
    s.wait_reasons(&[id], 1).remove(&id).unwrap_or_default()
}

fn cpus(n: i64, cpus: u32) -> JobSpec {
    JobSpec { cpus, ..job(n) }
}

#[test]
fn small_job_behind_a_big_one() {
    let mut s = Scheduler::new();
    s.add_worker(1, node("a", 2, 0, &[]));
    s.add_worker(2, node("b", 2, 0, &[]));
    let (big, _) = s.submit(job(100)).unwrap();
    s.schedule();
    let (small, _) = s.submit(job(1)).unwrap();
    s.schedule();
    assert_eq!(
        why(&s, small),
        [
            "every slot it could use is busy (4 on 2 machines): job 1 uses 4",
            "job 1 is older and is served first, with 96 tasks queued",
        ]
    );
    // The big job has nothing ahead of it.
    assert_eq!(
        why(&s, big),
        ["every slot it could use is busy (4 on 2 machines): this job uses 4"]
    );
    // It is queued, not blocked.
    assert!(s.job_blocked_reasons(small).is_empty());

    s.submit(job(5)).unwrap();
    let (last, _) = s.submit(job(1)).unwrap();
    assert_eq!(
        why(&s, last)[1],
        "3 older jobs are served first, with 102 tasks queued"
    );
}

#[test]
fn only_older_jobs_for_the_same_machines_count() {
    let mut s = Scheduler::new();
    s.add_worker(1, node("a", 1, 0, &["x"]));
    s.add_worker(2, node("b", 1, 0, &["y"]));
    let tagged = |n, t: &str| JobSpec {
        require_tags: vec![t.into()],
        ..job(n)
    };
    s.submit(tagged(50, "x")).unwrap();
    s.submit(tagged(3, "nowhere")).unwrap();
    s.submit(tagged(1, "y")).unwrap();
    s.schedule();
    let (y, _) = s.submit(tagged(1, "y")).unwrap();
    s.schedule();
    assert_eq!(
        why(&s, y),
        ["every slot it could use is busy (1 on 1 machine): job 3 uses 1"]
    );
}

#[test]
fn wide_job_says_what_is_free() {
    let mut s = Scheduler::new();
    s.add_worker(1, node("a", 4, 0, &[]));
    s.add_worker(2, node("b", 8, 0, &[]));
    s.submit(job(7)).unwrap();
    s.schedule();
    let (wide, _) = s.submit(cpus(1, 8)).unwrap();
    s.schedule();
    let r = why(&s, wide);
    assert_eq!(r.len(), 1, "{r:?}");
    assert!(
        r[0].starts_with(
            "needs 8 free slots on one machine: the most free now is 3 of 8 (b); job 1 uses 5."
        ),
        "{r:?}"
    );
    assert!(r[0].contains("newer jobs"), "{r:?}");
}

#[test]
fn memory_gpus_and_both() {
    let mut s = Scheduler::new();
    s.add_worker(1, node("a", 4, 8000, &[]));
    let mem = |mem_mb| JobSpec { mem_mb, ..job(1) };
    s.submit(mem(6000)).unwrap();
    s.schedule();
    let (id, _) = s.submit(mem(3000)).unwrap();
    s.schedule();
    assert_eq!(
        why(&s, id),
        ["needs 3000 MiB of memory that no task has reserved: the most on one machine now is 2000 of 8000 (a)"]
    );

    let mut s = Scheduler::new();
    s.add_worker(1, gpu_node("g", 4, &[8000]));
    let gpu = JobSpec { gpus: 1, ..job(1) };
    s.submit(gpu.clone()).unwrap();
    s.schedule();
    let (id, _) = s.submit(gpu.clone()).unwrap();
    s.schedule();
    assert_eq!(
        why(&s, id),
        ["needs 1 gpu free on one machine: other tasks are using them"]
    );

    // A slot is free on one machine and a GPU on the other, never both.
    let mut s = Scheduler::new();
    s.add_worker(1, gpu_node("g", 2, &[8000]));
    s.submit(gpu.clone()).unwrap();
    s.schedule();
    let mut fill = job(1);
    fill.require_tags = vec!["h".into()];
    let mut h = gpu_node("h", 1, &[8000]);
    h.tags = vec!["h".into()];
    s.add_worker(2, h);
    s.submit(fill).unwrap();
    s.schedule();
    let (id, _) = s.submit(gpu).unwrap();
    s.schedule();
    assert_eq!(
        why(&s, id),
        ["no machine has all it needs free at the same time: 1 slot, 1 gpu"]
    );
}

#[test]
fn nothing_when_blocked_finished_or_unknown() {
    let mut s = Scheduler::new();
    let (id, _) = s.submit(job(1)).unwrap();
    assert!(why(&s, id).is_empty());
    assert!(!s.job_blocked_reasons(id).is_empty());
    assert!(why(&s, 99).is_empty());
    s.add_worker(1, node("a", 1, 0, &[]));
    // Room: it is about to start.
    assert!(why(&s, id).is_empty());
    let a = s.schedule();
    assert!(why(&s, id).is_empty());
    let after = JobSpec {
        after: vec![id],
        ..job(1)
    };
    let (dep, _) = s.submit(after).unwrap();
    assert!(why(&s, dep).is_empty());
    accept(&mut s, &a[0], true);
    assert!(why(&s, id).is_empty());
}

#[test]
fn services_that_hold_everything_are_named() {
    let mut s = Scheduler::new();
    s.add_worker(1, service_node("a", 2));
    let (svc, _) = s.submit(service(2)).unwrap();
    let a = s.schedule();
    let (id, _) = s.submit(job(1)).unwrap();
    s.schedule();
    let r = why(&s, id);
    assert!(
        r[0].contains("do not end by themselves: job 1 (`cmesh service stop <id>`"),
        "{r:?}"
    );
    // One replica ends and pauses before it starts again.
    accept(&mut s, &a[0], true);
    let r = why(&s, svc);
    assert!(
        r[0].contains("starts again after a pause: next in"),
        "{r:?}"
    );
    s.cancel(svc);
    assert!(why(&s, svc).is_empty());
}

#[test]
fn retry_that_waits_for_another_machine() {
    let mut s = Scheduler::new();
    s.add_worker(1, node("bad", 1, 0, &[]));
    let (id, _) = s.submit(job(1)).unwrap();
    let first = s.schedule();
    s.add_worker(2, node("good", 1, 0, &[]));
    s.submit(job(1)).unwrap();
    assert_eq!(s.schedule()[0].worker, 2);
    accept(&mut s, &first[0], false);
    assert!(
        s.schedule().is_empty(),
        "went back to the machine it failed on"
    );
    assert_eq!(
        why(&s, id),
        [format!(
            "1 task failed before and waits for a machine without that failure, all busy now: good. \
             In {} min at the latest, one goes back to a machine it failed on",
            RETRY_WAIT.as_secs() / 60
        )]
    );
}

#[test]
fn older_retries_do_not_count_as_served_first() {
    let mut s = Scheduler::new();
    s.add_worker(1, node("bad", 1, 0, &[]));
    s.submit(job(1)).unwrap();
    let first = s.schedule();
    s.add_worker(2, node("good", 1, 0, &[]));
    s.submit(job(1)).unwrap();
    s.schedule();
    // Job 1 waits for `good`, so job 3 gets `bad`, and so will job 4.
    accept(&mut s, &first[0], false);
    s.submit(job(1)).unwrap();
    let third = s.schedule();
    let (newer, _) = s.submit(job(1)).unwrap();
    assert_eq!(why(&s, newer).len(), 1, "{:?}", why(&s, newer));
    accept(&mut s, &third[0], true);
    assert_eq!(s.schedule()[0].task.job, newer);
}

#[test]
fn long_queue_is_not_walked() {
    let mut s = Scheduler::new();
    s.add_worker(1, node("a", 1, 0, &[]));
    let mut last = 0;
    for _ in 0..LOOK_AHEAD + 2 {
        last = s.submit(job(2)).unwrap().0;
    }
    s.schedule();
    // The first job has one task queued and all but the last are older:
    // one more than looked at.
    assert_eq!(
        why(&s, last)[1],
        format!(
            "at least {LOOK_AHEAD} older jobs are served first, with at least {} tasks queued",
            2 * LOOK_AHEAD - 1
        )
    );
    // A limit keeps the oldest.
    let ids: Vec<JobId> = (1..=last).rev().collect();
    let mut some: Vec<_> = s.wait_reasons(&ids, 3).into_keys().collect();
    some.sort_unstable();
    assert_eq!(some, [1, 2, 3]);
    assert!(why(&s, last - 1)[1].starts_with(&format!("{LOOK_AHEAD} older jobs")));
}

const KINDS: [&str; 10] = [
    "every slot it could use is busy",
    "free slots on one machine",
    "of memory that no task has reserved",
    "free on one machine: other tasks",
    "no machine has all it needs",
    "services hold what it needs",
    "failed before and wait",
    "a replica that ended starts again",
    "is older and is served first",
    "older jobs are served first",
];

/// After a scheduling pass every job with queued tasks is explained, and by
/// one side only: nothing waits without a reason, whatever the mix of
/// sizes, tags, GPUs, services, failures and lost workers.
#[test]
fn no_queued_job_is_left_unexplained() {
    let mut kinds: BTreeMap<&str, usize> = BTreeMap::new();
    for seed in 0..120 {
        let mut rng = Rng(seed);
        let mut s = Scheduler::new();
        let mut running = Vec::new();
        for step in 0..60 {
            match rng.below(10) {
                0 | 1 => {
                    let mut n = gpu_node(
                        &format!("w{step}"),
                        rng.below(5) as u32 + 1,
                        &[8000, 16000][..rng.below(3) as usize],
                    );
                    n.mem_mb = 8000;
                    n.features.push(crate::protocol::features::SERVICES.into());
                    if rng.percent(50) {
                        n.tags.push("t".into());
                    }
                    s.add_worker(step + 1, n);
                }
                2 if rng.percent(30) => {
                    let ids: Vec<_> = s.workers().map(|w| w.id).collect();
                    if let Some(&w) = ids.first() {
                        s.remove_worker(w);
                        running.retain(|a: &super::super::Assignment| a.worker != w);
                    }
                }
                2..=5 => {
                    let mut j = if rng.percent(20) {
                        service(rng.below(2) as i64 + 1)
                    } else {
                        job(rng.below(7) as i64 + 1)
                    };
                    j.cpus = rng.below(4) as u32 + 1;
                    j.mem_mb = rng.pick(&[0, 0, 3000, 6000]);
                    j.gpus = rng.pick(&[0, 0, 1, 2]);
                    if rng.percent(30) {
                        j.require_tags.push("t".into());
                    }
                    s.submit(j).unwrap();
                }
                _ if !running.is_empty() => {
                    let a = running.swap_remove(rng.below(running.len() as u64) as usize);
                    let r = super::super::tests::result(&a, rng.percent(50));
                    assert_eq!(s.complete(a.worker, r), Completion::Accepted);
                }
                _ => {}
            }
            running.extend(s.schedule());
            let ids: Vec<JobId> = s.jobs().map(|j| j.id).collect();
            let all = s.wait_reasons(&ids, usize::MAX);
            for &id in &ids {
                let queued = s.job(id).unwrap().has_queued() && !s.job(id).unwrap().is_finished();
                let blocked = !s.job_blocked_reasons(id).is_empty();
                let paused = s.delayed.iter().any(|d| d.1 == id);
                assert_eq!(
                    all.contains_key(&id),
                    (queued && !blocked) || paused,
                    "seed {seed} step {step} job {id}: {:?}",
                    all.get(&id)
                );
                // Asking for one job gives the same as asking for all
                // (but for the seconds of a pause).
                if !paused {
                    assert_eq!(all.get(&id).cloned().unwrap_or_default(), why(&s, id));
                }
                for r in all.get(&id).into_iter().flatten() {
                    let kind = KINDS.iter().find(|k| r.contains(*k));
                    *kinds
                        .entry(*kind.unwrap_or_else(|| panic!("new kind: {r}")))
                        .or_default() += 1;
                }
            }
        }
    }
    // The mix really produced each kind of reason.
    assert_eq!(kinds.len(), KINDS.len(), "{kinds:?}");
}

/// Two machines, one older and one newer queued job: if the newer one is told
/// that the older is served first, then it is, whichever machine gets free.
#[test]
fn served_first_is_true() {
    let (mut said, mut silent_and_passed) = (0, 0);
    for seed in 0..3000 {
        let mut rng = Rng(seed);
        let mut s = Scheduler::new();
        for w in 1..=2 {
            let mut n = gpu_node(&format!("w{w}"), 4, &[8000, 16000]);
            n.mem_mb = 8000;
            n.tags.push(format!("t{w}"));
            s.add_worker(w, n);
        }
        // Fill both machines, one task per slot.
        // Every GPU is taken, too.
        for gpus in [1, 0] {
            let mut fill = job(4);
            fill.mem_mb = 2000;
            fill.gpus = gpus;
            s.submit(fill).unwrap();
        }
        let mut running = s.schedule();
        assert_eq!(running.len(), 8);
        let mut some = || {
            let mut j = job(1);
            j.cpus = rng.below(3) as u32 + 1;
            j.mem_mb = rng.pick(&[0, 2000, 4000]);
            j.gpus = rng.pick(&[0, 0, 1, 2]);
            j.vram_mb = if j.gpus > 0 { rng.pick(&[0, 12000]) } else { 0 };
            if rng.percent(40) {
                j.require_tags.push(rng.pick(&["t1", "t2"]).into());
            }
            j
        };
        let (older, _) = s.submit(some()).unwrap();
        let (newer, _) = s.submit(some()).unwrap();
        let first = why(&s, newer).iter().any(|r| r.contains("is served first"));
        said += usize::from(first);
        while !running.is_empty() {
            let a = running.swap_remove(rng.below(running.len() as u64) as usize);
            accept(&mut s, &a, true);
            let started: Vec<_> = s.schedule().iter().map(|a| a.task.job).collect();
            if started.first() == Some(&newer) {
                assert!(!first, "seed {seed}: job {newer} started before {older}");
                silent_and_passed += 1;
            }
            if !started.is_empty() {
                break;
            }
        }
    }
    // Both cases really happened.
    assert!(
        said > 300 && silent_and_passed > 100,
        "{said} {silent_and_passed}"
    );
}
