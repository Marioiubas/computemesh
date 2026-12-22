//! Issue #10, with the real binary: `--env` names that look like secrets are
//! warned about or refused before anything is sent, and a worker started
//! with `--env-allow` passes only the listed variables to its tasks.
#![cfg(unix)]

use std::process::Output;
use std::time::{Duration, Instant};

use computemesh::coordinator::{Coordinator, CoordinatorConfig};
use tokio::process::Command;

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

#[test]
fn secret_looking_env_names_are_warned_about_or_refused() {
    let run = |sub: &[&str], args: &[&str], refuse: Option<&str>| {
        let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_cmesh"));
        cmd.args(sub)
            .args(args)
            .args(["--", "true"])
            // Unreachable on purpose: exit 1 means it got as far as
            // connecting, exit 2 that it was refused before.
            .env("CMESH_COORDINATOR", "127.0.0.1:1")
            .env("CMESH_FINGERPRINT", "00".repeat(32))
            .env("CMESH_ADMIN_TOKEN", "x")
            .env_remove("CMESH_REFUSE_SECRET_ENV");
        if let Some(v) = refuse {
            cmd.env("CMESH_REFUSE_SECRET_ENV", v);
        }
        let out = cmd.output().unwrap();
        let err = text(&out);
        assert!(!err.contains("hunter2"), "the value was printed: {err}");
        (out.status.code(), err)
    };
    const E: &str = "AWS_SECRET_ACCESS_KEY=hunter2";
    const NAME: &str = "AWS_SECRET_ACCESS_KEY";
    for sub in [&["submit"][..], &["service", "run"][..]] {
        // Default: a warning; the job is still submitted, as in 1.3.0.
        let (code, err) = run(sub, &["-e", E], None);
        assert_eq!(code, Some(1), "{err}");
        assert!(err.contains("warning: secret-looking"), "{err}");
        assert!(err.contains(NAME), "{err}");

        // Asked to refuse, by option or for the whole shell.
        for (args, var) in [
            (&["-e", E, "--refuse-secret-env"][..], None),
            (&["-e", E][..], Some("1")),
        ] {
            let (code, err) = run(sub, args, var);
            assert_eq!(code, Some(2), "{err}");
            assert!(err.contains(NAME), "{err}");
        }
        let (code, err) = run(sub, &["-e", E], Some("0"));
        assert_eq!(code, Some(1), "{err}");

        // Allowed by name: neither, for that name only.
        let allow = ["-e", E, "--allow-secret-env", NAME];
        let (code, err) = run(sub, &allow, Some("1"));
        assert_eq!(code, Some(1), "{err}");
        assert!(!err.contains("secret-looking"), "{err}");
        let two = [&allow[..], &["-e", "GH_TOKEN=hunter2"]].concat();
        let (code, err) = run(sub, &two, Some("1"));
        assert_eq!(code, Some(2), "{err}");
        assert!(err.contains("GH_TOKEN") && !err.contains(NAME), "{err}");

        let (code, err) = run(sub, &["-e", "LR=0.1", "-e", "MAX_TOKENS=5"], Some("1"));
        assert_eq!(code, Some(1), "{err}");
        assert!(!err.contains("secret-looking"), "{err}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn env_allow_limits_every_kind_of_task() {
    let tmp = tempfile::tempdir().unwrap();
    let c = Coordinator::bind("127.0.0.1:0", CoordinatorConfig::new(tmp.path().join("c")))
        .await
        .unwrap();
    let (addr, fp, creds) = (
        c.local_addr().to_string(),
        c.fingerprint().to_string(),
        c.credentials().clone(),
    );
    let _coord = tokio::spawn(c.run());
    let cmesh = |args: &[&str]| {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_cmesh"));
        cmd.args(args)
            .env("CMESH_COORDINATOR", &addr)
            .env("CMESH_FINGERPRINT", &fp)
            .env("CMESH_LOG", "off")
            .env_remove("CMESH_REFUSE_SECRET_ENV")
            .kill_on_drop(true);
        cmd
    };
    // A name that could never match stops the worker instead of passing
    // less than the operator meant.
    let bad = cmesh(&["worker", "--env-allow", "PATH,LC_*"])
        .env("CMESH_WORKER_TOKEN", &creds.worker_token)
        .output()
        .await
        .unwrap();
    assert_eq!(bad.status.code(), Some(1), "{}", text(&bad));
    assert!(text(&bad).contains("LC_*"), "{}", text(&bad));

    let state = tmp.path().join("w");
    let _worker = cmesh(&["worker", "--slots", "2", "--env-allow", "PATH,KEPT_VAR"])
        .arg("--state-dir")
        .arg(&state)
        .env("CMESH_WORKER_TOKEN", &creds.worker_token)
        .env("KEPT_VAR", "kept")
        .env("AWS_SECRET_ACCESS_KEY", "worker-secret")
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let client = |args: &[&str]| {
        let mut cmd = cmesh(args);
        cmd.env("CMESH_ADMIN_TOKEN", &creds.admin_token);
        cmd
    };

    // Without a workspace, and in one (`--collect`).
    let dump = "env; env > env.txt";
    for (id, extra) in [
        ("1", &["--cwd", "/tmp"][..]),
        ("2", &["--collect", "env.txt"]),
    ] {
        let command = if id == "1" { "env" } else { dump };
        let args = [
            &["submit", "--wait", "-e", "FROM_JOB=yes"],
            extra,
            &["--", command],
        ]
        .concat();
        let o = client(&args).output().await.unwrap();
        assert!(o.status.success(), "{}", text(&o));
        let o = client(&["job", id, "-o"]).output().await.unwrap();
        let out = text(&o);
        for want in ["KEPT_VAR=kept", "FROM_JOB=yes", "CMESH_TASK_INDEX=0"] {
            assert!(out.contains(want), "job {id}: {want} missing:\n{out}");
        }
        for leak in ["worker-secret", "AWS_", "HOME=", &creds.worker_token] {
            assert!(!out.contains(leak), "job {id}: {leak} leaked:\n{out}");
        }
    }

    // An exec health check: the replica becomes ready only if the check sees
    // the listed variable and not the secret.
    let check = "exec:test \"$KEPT_VAR\" = kept && test -z \"$AWS_SECRET_ACCESS_KEY\"";
    let args = ["service", "run", "--health", check, "--", "sleep", "45"];
    let o = client(&args).output().await.unwrap();
    assert!(o.status.success(), "{}", text(&o));
    let t0 = Instant::now();
    loop {
        let out = text(&client(&["service", "list"]).output().await.unwrap());
        if out.contains("1/1") {
            break;
        }
        assert!(
            t0.elapsed() < Duration::from_secs(20),
            "never ready:\n{out}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let o = client(&["service", "stop", "3"]).output().await.unwrap();
    assert!(o.status.success(), "{}", text(&o));
}
