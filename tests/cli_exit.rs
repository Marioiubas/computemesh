//! 1.2.2: `cmesh wait` on a job a user cancelled exits nonzero. The real
//! binary against an in-process coordinator and worker, as in Noetform's
//! Alpha 001 case `cancelled-workload`: two running tasks, `cmesh cancel`,
//! then `cmesh wait` must report both cancelled and exit 2, and the task
//! processes must be gone.
#![cfg(unix)]

use std::process::Output;
use std::time::Duration;

use computemesh::coordinator::{Coordinator, CoordinatorConfig};
use computemesh::protocol::NodeInfo;
use computemesh::worker::{self, WorkerConfig};
use tokio::process::Command;

async fn cmesh(addr: &str, fp: &str, token: &str, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_cmesh"))
        .args(args)
        .env("CMESH_COORDINATOR", addr)
        .env("CMESH_FINGERPRINT", fp)
        .env("CMESH_ADMIN_TOKEN", token)
        .env("CMESH_LOG", "off")
        .kill_on_drop(true)
        .output()
        .await
        .unwrap()
}

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

#[tokio::test(flavor = "multi_thread")]
async fn wait_on_a_user_cancelled_job_exits_2() {
    let tmp = tempfile::tempdir().unwrap();
    let c = Coordinator::bind("127.0.0.1:0", CoordinatorConfig::new(tmp.path()))
        .await
        .unwrap();
    let (addr, fp, creds) = (
        c.local_addr().to_string(),
        c.fingerprint().to_string(),
        c.credentials().clone(),
    );
    let _coord = tokio::spawn(c.run());
    let info = NodeInfo {
        name: "w1".into(),
        os: "test".into(),
        arch: "test".into(),
        cpus: 2,
        slots: 2,
        mem_mb: 4096,
        tags: vec![],
        features: vec![],
        gpus: vec![],
        cpu_model: None,
        broker: None,
    };
    let mut cfg = WorkerConfig::new(addr.clone(), &fp, &creds.worker_token, info);
    cfg.heartbeat = Duration::from_millis(100);
    let _worker = tokio::spawn(worker::run(cfg));
    let tok = creds.admin_token.as_str();

    // A unique duration, so this test's processes can be told apart.
    let secs = "6612";
    let o = cmesh(
        &addr,
        &fp,
        tok,
        &["submit", "-r", "0:1", "--", "sleep", secs],
    )
    .await;
    assert!(o.status.success(), "{}", text(&o));
    let out = text(&o);
    let job = out
        .split("job ")
        .nth(1)
        .and_then(|r| r.split(|c: char| !c.is_ascii_digit()).next())
        .unwrap_or_else(|| panic!("no job id in {out:?}"))
        .to_string();

    let running = || {
        std::process::Command::new("pgrep")
            .args(["-xf", &format!("sleep {secs}")])
            .output()
            .map(|o| String::from_utf8_lossy(&o.stdout).lines().count())
            .unwrap_or(0)
    };
    let mut n = 0;
    for _ in 0..100 {
        n = running();
        if n == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(n, 2, "the job's 2 tasks never ran");

    let o = cmesh(&addr, &fp, tok, &["cancel", &job]).await;
    assert!(o.status.success(), "cancel: {}", text(&o));
    let o = tokio::time::timeout(
        Duration::from_secs(60),
        cmesh(&addr, &fp, tok, &["wait", &job]),
    )
    .await
    .expect("wait did not return within 60 s");
    let out = text(&o);
    assert!(out.contains("2 cancelled"), "{out}");
    assert_eq!(o.status.code(), Some(2), "wait on a cancelled job: {out}");

    for _ in 0..40 {
        n = running();
        if n == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert_eq!(n, 0, "task processes still running after cancel");
}

/// Broker acceptance F-1 (rc.9): `--broker-network`, `--broker-credential`
/// and `--broker-mcp` without `--broker-policy` were dropped by the CLI and
/// the job ran natively with the worker user's rights. They are refused
/// before anything is sent; no coordinator is needed to show it.
#[test]
fn broker_grants_without_a_policy_are_refused() {
    for flag in ["--broker-network", "--broker-credential", "--broker-mcp"] {
        for isolation in [None, Some("native"), Some("broker")] {
            let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_cmesh"));
            cmd.args(["submit", "-r", "0:1"]);
            if let Some(i) = isolation {
                cmd.args(["--isolation", i]);
            }
            cmd.args([flag, "x", "--", "echo", "hi"])
                // Unreachable on purpose: the CLI must refuse before connecting.
                .env("CMESH_COORDINATOR", "127.0.0.1:1")
                .env("CMESH_FINGERPRINT", "sha256:00")
                .env("CMESH_ADMIN_TOKEN", "x");
            let out = cmd.output().unwrap();
            let err = String::from_utf8_lossy(&out.stderr);
            assert_eq!(out.status.code(), Some(2), "{flag} {isolation:?}: {err}");
            assert!(
                err.contains("--broker-policy"),
                "{flag} {isolation:?}: {err}"
            );
        }
    }
}

/// Broker acceptance F-6 (rc.10): isolation options written after the
/// command became the command's arguments, so `cmesh submit ./tool.sh
/// --isolation broker --broker-policy …` ran natively. They are refused
/// before connecting, unless `--` says they are the command's own.
#[test]
fn isolation_options_after_the_command_are_refused() {
    let run = |args: &[&str]| {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_cmesh"))
            .args(args)
            // Unreachable on purpose: a refusal comes before connecting.
            .env("CMESH_COORDINATOR", "127.0.0.1:1")
            .env("CMESH_FINGERPRINT", "00".repeat(32))
            .env("CMESH_ADMIN_TOKEN", "x")
            .output()
            .unwrap();
        (out.status.code(), text(&out))
    };
    let submit: &[&str] = &["submit"];
    let service: &[&str] = &["service", "run"];
    let flags: [&[&str]; 7] = [
        &["--isolation", "broker"],
        &["--isolation=broker"],
        &["--broker-policy", "sha256:00"],
        &["--broker-network", "x"],
        &["--broker-credential", "x"],
        &["--broker-mcp", "x"],
        &["arg", "--isolation", "broker", "--broker-policy=sha256:00"],
    ];
    for sub in [submit, service] {
        for f in flags {
            let line = [sub, &["./tool.sh"], f].concat();
            let (code, err) = run(&line);
            assert_eq!(code, Some(2), "{line:?}: {err}");
            assert!(err.contains("after the command"), "{line:?}: {err}");

            // The command's own option: accepted, so it gets as far as
            // failing to connect.
            let line = [sub, &["--", "./tool.sh"], f].concat();
            let (code, err) = run(&line);
            assert_eq!(code, Some(1), "{line:?}: {err}");
            assert!(!err.contains("after the command"), "{line:?}: {err}");
        }
        // Other cmesh options after a command are still passed to it, with
        // a warning (O-2) that `--` silences.
        let line = [sub, &["python", "train.py", "--require", "gpu"]].concat();
        let (code, err) = run(&line);
        assert_eq!(code, Some(1), "{line:?}: {err}");
        assert!(err.contains("warning: passed to the command"), "{err}");
        assert!(err.contains("--require"), "{err}");
        let line = [sub, &["--", "python", "train.py", "--require", "gpu"]].concat();
        let (code, err) = run(&line);
        assert_eq!(code, Some(1), "{line:?}: {err}");
        assert!(!err.contains("warning:"), "{line:?}: {err}");
    }
    // Options before the command still apply: this one is a grant problem,
    // not a placement problem.
    let (code, err) = run(&["submit", "--broker-network", "x", "./tool.sh"]);
    assert_eq!(code, Some(2), "{err}");
    assert!(err.contains("--broker-policy"), "{err}");
}
