//! End-to-end tests of `cmesh … --json`: the real binary against an
//! in-process coordinator and worker. Each command must print exactly one
//! `computemesh.cli/v1` document on stdout and exit with the documented code.

use std::net::SocketAddr;
use std::time::Duration;

use computemesh::cli_json::SCHEMA;
use computemesh::coordinator::{Coordinator, CoordinatorConfig, Credentials};
use computemesh::protocol::NodeInfo;
use computemesh::worker::{self, WorkerConfig};
use serde_json::Value;
use tokio::process::Command;
use tokio::task::JoinHandle;

struct Mesh {
    addr: SocketAddr,
    fp: String,
    creds: Credentials,
    _tmp: tempfile::TempDir,
    _handle: JoinHandle<anyhow::Result<()>>,
}

async fn mesh_with_worker() -> (Mesh, JoinHandle<anyhow::Result<()>>) {
    let tmp = tempfile::tempdir().unwrap();
    let c = Coordinator::bind("127.0.0.1:0", CoordinatorConfig::new(tmp.path()))
        .await
        .unwrap();
    let m = Mesh {
        addr: c.local_addr(),
        fp: c.fingerprint().to_string(),
        creds: c.credentials().clone(),
        _tmp: tmp,
        _handle: tokio::spawn(c.run()),
    };
    let info = NodeInfo {
        name: "w1".into(),
        os: "test".into(),
        arch: "test".into(),
        cpus: 2,
        slots: 2,
        mem_mb: 4096,
        tags: vec!["llama.cpp".into()],
        features: vec![],
        gpus: vec![],
        cpu_model: Some("Test CPU".into()),
        broker: None,
    };
    let mut cfg = WorkerConfig::new(m.addr.to_string(), &m.fp, &m.creds.worker_token, info);
    cfg.heartbeat = Duration::from_millis(100);
    let w = tokio::spawn(worker::run(cfg));
    (m, w)
}

/// Runs `cmesh <args>` against `m`; returns (exit code, the one stdout document).
async fn cmesh(m: &Mesh, fingerprint: Option<&str>, args: &[&str]) -> (i32, Value) {
    let out = Command::new(env!("CARGO_BIN_EXE_cmesh"))
        .args(args)
        .env("CMESH_COORDINATOR", m.addr.to_string())
        .env("CMESH_FINGERPRINT", fingerprint.unwrap_or(&m.fp))
        .env("CMESH_ADMIN_TOKEN", &m.creds.admin_token)
        .env("CMESH_LOG", "off")
        .kill_on_drop(true)
        .output()
        .await
        .unwrap();
    let stdout = String::from_utf8(out.stdout).unwrap();
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(
        lines.len(),
        1,
        "cmesh {args:?}: expected one JSON line on stdout, got {stdout:?} (stderr: {})",
        String::from_utf8_lossy(&out.stderr)
    );
    let doc: Value = serde_json::from_str(lines[0]).unwrap();
    assert_eq!(doc["schema"], SCHEMA);
    (out.status.code().unwrap(), doc)
}

/// Runs `cmesh <args>` in text mode; returns its stdout.
async fn cmesh_text(m: &Mesh, args: &[&str]) -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_cmesh"))
        .args(args)
        .env("CMESH_COORDINATOR", m.addr.to_string())
        .env("CMESH_FINGERPRINT", &m.fp)
        .env("CMESH_ADMIN_TOKEN", &m.creds.admin_token)
        .env("CMESH_LOG", "off")
        .kill_on_drop(true)
        .output()
        .await
        .unwrap();
    assert!(out.status.success(), "{args:?}: {out:?}");
    String::from_utf8(out.stdout).unwrap()
}

async fn wait_for_worker(m: &Mesh) -> Value {
    for _ in 0..100 {
        let (code, doc) = cmesh(m, None, &["status", "--json"]).await;
        assert_eq!(code, 0);
        if doc["workers"].as_array().unwrap().len() == 1 {
            return doc;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("worker never connected");
}

#[tokio::test(flavor = "multi_thread")]
async fn json_output_end_to_end() {
    let (m, _w) = mesh_with_worker().await;

    // status: the worker with its hardware and tags.
    let status = wait_for_worker(&m).await;
    assert_eq!(status["kind"], "status");
    let w = &status["workers"][0];
    assert_eq!(w["name"], "w1");
    assert_eq!(w["cpu_model"], "Test CPU");
    assert_eq!(w["tags"][0], "llama.cpp");
    assert!(w["token"].is_null());
    assert!(
        w["broker"].is_null(),
        "a worker without --broker offers none"
    );
    assert_eq!(status["jobs_omitted"], 0);

    // submit --wait: one document with the finished job; exit 0.
    let (code, doc) = cmesh(
        &m,
        None,
        &[
            "submit", "--json", "--wait", "-r", "1:3", "--", "echo", "hi",
        ],
    )
    .await;
    assert_eq!(code, 0, "{doc}");
    assert_eq!(doc["kind"], "submitted");
    assert_eq!(doc["tasks"], 3);
    assert_eq!(doc["job"]["state"], "succeeded");
    assert_eq!(doc["job"]["succeeded"], 3);
    assert_eq!(doc["job"]["isolation"], "native");
    assert!(doc["job"]
        .as_object()
        .unwrap()
        .contains_key("broker_policy"));
    assert!(doc["job"]["broker_policy"].is_null());
    let ok_id = doc["job_id"].as_u64().unwrap();

    // job --output: tasks with exit codes and output tails.
    let (code, doc) = cmesh(&m, None, &["job", "--json", "--output", &ok_id.to_string()]).await;
    assert_eq!(code, 0);
    assert_eq!(doc["kind"], "job");
    assert_eq!(doc["tasks"].as_array().unwrap().len(), 3);
    assert_eq!(doc["tasks"][0]["status"], "succeeded");
    assert_eq!(doc["tasks"][0]["exit_code"], 0);
    if cfg!(any(target_os = "macos", target_os = "linux")) {
        assert!(doc["tasks"][0]["cpu_ms"].is_u64(), "{doc}");
        let text = cmesh_text(&m, &["job", &ok_id.to_string()]).await;
        assert_eq!(text.matches("  cpu ").count(), 3, "{text}");
    }
    let task = doc["tasks"][0].as_object().unwrap();
    assert!(task.contains_key("peak_mem_mb"), "null when unknown");
    assert!(doc["tasks"][0]["stdout_tail"]
        .as_str()
        .unwrap()
        .contains("hi"));
    assert_eq!(doc["tasks_truncated"], false);

    // A failing job: state failed, exit 2.
    let (code, doc) = cmesh(&m, None, &["submit", "--json", "--wait", "--", "exit", "3"]).await;
    assert_eq!(code, 2, "{doc}");
    assert_eq!(doc["job"]["state"], "failed");
    let failed_id = doc["job_id"].as_u64().unwrap();
    let (code, doc) = cmesh(&m, None, &["wait", "--json", &failed_id.to_string()]).await;
    assert_eq!(code, 2);
    assert_eq!(doc["kind"], "job");
    assert_eq!(doc["job"]["failed"], 1);

    // Queued behind a running job: a reason to wait, but not `blocked`.
    let gate = m._tmp.path().join("gate");
    let hold = format!("while [ ! -e '{}' ]; do sleep 0.1; done", gate.display());
    if cfg!(unix) {
        let (_, doc) = cmesh(&m, None, &["submit", "--json", "-r", "1:3", "--", &hold]).await;
        let big = doc["job_id"].as_u64().unwrap();
        let (_, doc) = cmesh(&m, None, &["submit", "--json", "--", "echo", "hi"]).await;
        let small = doc["job_id"].as_u64().unwrap();
        let (_, doc) = cmesh(&m, None, &["job", "--json", &small.to_string()]).await;
        let job = &doc["job"];
        assert_eq!(job["state"], "pending", "{job}");
        assert_eq!(job["blocked_reasons"].as_array().unwrap().len(), 0);
        let why = [
            format!("every slot it could use is busy (2 on 1 machine): job {big} uses 2"),
            format!("job {big} is older and is served first, with 1 task queued"),
        ];
        assert_eq!(job["wait_reasons"], serde_json::json!(why));
        let (_, doc) = cmesh(&m, None, &["status", "--json"]).await;
        let listed = doc["jobs"].as_array().unwrap();
        let of = |id: u64| listed.iter().find(|j| j["id"] == id).unwrap();
        assert_eq!(of(small)["wait_reasons"], serde_json::json!(why));
        assert_eq!(of(big)["state"], "running");
        assert_eq!(of(big)["wait_reasons"].as_array().unwrap().len(), 1);
        assert_eq!(of(ok_id)["wait_reasons"].as_array().unwrap().len(), 0);
        // In text: under the waiting job, not under the running one.
        let text = cmesh_text(&m, &["status"]).await;
        assert_eq!(text.matches("^ queued: ").count(), 2, "{text}");
        let text = cmesh_text(&m, &["job", &big.to_string()]).await;
        assert!(text.contains("queued: every slot"), "{text}");
        // `wait` says it once although it polls all the time.
        let id = small.to_string();
        let args = ["wait", id.as_str()];
        let waiting = cmesh_text(&m, &args);
        let open = async {
            tokio::time::sleep(Duration::from_millis(1500)).await;
            std::fs::write(&gate, "").unwrap();
        };
        let (text, ()) = tokio::join!(waiting, open);
        assert_eq!(text.matches("queued: every slot").count(), 1, "{text}");
        let (_, doc) = cmesh(&m, None, &["wait", "--json", &small.to_string()]).await;
        assert_eq!(doc["job"]["wait_reasons"].as_array().unwrap().len(), 0);
        let (code, _) = cmesh(&m, None, &["wait", "--json", &big.to_string()]).await;
        assert_eq!(code, 0);
    }

    // A job no worker can take: blocked with a reason, then cancelled.
    let (code, doc) = cmesh(
        &m,
        None,
        &[
            "submit",
            "--json",
            "--require",
            "nosuchtag",
            "--",
            "echo",
            "never",
        ],
    )
    .await;
    assert_eq!(code, 0);
    assert!(doc["job"].is_null());
    let blocked_id = doc["job_id"].as_u64().unwrap();
    let mut blocked = Value::Null;
    for _ in 0..50 {
        let (_, doc) = cmesh(&m, None, &["job", "--json", &blocked_id.to_string()]).await;
        if doc["job"]["state"] == "blocked" {
            blocked = doc;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(blocked["job"]["state"], "blocked", "{blocked}");
    assert!(blocked["job"]["blocked_reasons"][0]
        .as_str()
        .unwrap()
        .contains("nosuchtag"));
    let (code, doc) = cmesh(&m, None, &["cancel", "--json", &blocked_id.to_string()]).await;
    assert_eq!(code, 0);
    assert_eq!(doc["kind"], "cancelled");
    assert_eq!(doc["job_id"], blocked_id);
    // A job a user cancelled is not a success: state cancelled, exit 2.
    let (code, doc) = cmesh(&m, None, &["wait", "--json", &blocked_id.to_string()]).await;
    assert_eq!(code, 2, "{doc}");
    assert_eq!(doc["job"]["state"], "cancelled");
    assert!(doc["job"]["cancel_reason"].is_null());

    // Isolation (broker acceptance O-3): a broker job says so and names its
    // policy, in every place a job is shown, though no worker offers it here.
    let policy = format!("sha256:{}", "a".repeat(64));
    let (code, doc) = cmesh(
        &m,
        None,
        &[
            "submit",
            "--json",
            "--isolation",
            "broker",
            "--broker-policy",
            &policy,
            "--",
            "true",
        ],
    )
    .await;
    assert_eq!(code, 0, "{doc}");
    let broker_id = doc["job_id"].as_u64().unwrap();
    let (_, doc) = cmesh(&m, None, &["job", "--json", &broker_id.to_string()]).await;
    assert_eq!(doc["job"]["isolation"], "broker");
    assert_eq!(doc["job"]["broker_policy"], policy);
    let (_, doc) = cmesh(&m, None, &["status", "--json"]).await;
    for j in doc["jobs"].as_array().unwrap() {
        let want = if j["id"] == broker_id {
            "broker"
        } else {
            "native"
        };
        assert_eq!(j["isolation"], want, "{j}");
    }
    let line = format!("isolation: broker, policy {policy}");
    let id = broker_id.to_string();
    for args in [vec!["job", id.as_str()], vec!["status"]] {
        let text = cmesh_text(&m, &args).await;
        assert_eq!(text.matches(&line).count(), 1, "{args:?}: {text}");
    }
    let text = cmesh_text(&m, &["job", &ok_id.to_string()]).await;
    assert!(text.contains("isolation: native"), "{text}");
    let (code, _) = cmesh(&m, None, &["cancel", "--json", &id]).await;
    assert_eq!(code, 0);

    // A misplaced option (O-2) is warned about on stderr; the document on
    // stdout and the exit code are those of a normal submit.
    let (code, doc) = cmesh(
        &m,
        None,
        &["submit", "--json", "--wait", "echo", "--timeout", "5"],
    )
    .await;
    assert_eq!(code, 0, "{doc}");
    assert_eq!(doc["job"]["state"], "succeeded");

    // No services running.
    let (code, doc) = cmesh(&m, None, &["service", "list", "--json"]).await;
    assert_eq!(code, 0);
    assert_eq!(doc["kind"], "services");
    assert_eq!(doc["services"].as_array().unwrap().len(), 0);

    // Failures are a JSON document too, with exit 1.
    let wrong = format!("sha256:{}", "0".repeat(64));
    let (code, doc) = cmesh(&m, Some(&wrong), &["status", "--json"]).await;
    assert_eq!(code, 1);
    assert_eq!(doc["kind"], "error");
    assert!(!doc["error"].as_str().unwrap().is_empty());
    let (code, doc) = cmesh(&m, None, &["job", "--json", "999999"]).await;
    assert_eq!(code, 1);
    assert_eq!(doc["kind"], "error");
}
