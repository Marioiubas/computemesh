//! A connection that the other side closed must be an ordinary error.
//!
//! On Linux a write to such a connection can raise SIGPIPE, and `cmesh` ends
//! on that signal so that `cmesh status | head` stops quietly. A worker was
//! killed that way when its coordinator went away while it was sending: it
//! logged nothing, did not reconnect, and its tasks went on running.
//! macOS never raises the signal for a socket, so these tests can only fail
//! on Linux.
#![cfg(unix)]

use std::process::Stdio;
use std::time::{Duration, Instant};

use computemesh::client::Client;
use computemesh::coordinator::{Coordinator, CoordinatorConfig};
use computemesh::protocol::{read_msg, write_msg, Msg, TaskSpec, PROTOCOL_VERSION};
use computemesh::transport::{self, ServerIdentity};
use tokio::io::{AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::process::{Child, Command};

/// Writes to a closed connection until long after the first error.
/// Returns whether that raised SIGPIPE.
async fn raises_sigpipe<W: AsyncWrite + Unpin>(mut w: W) -> bool {
    // The signal goes to the thread that writes, and stays pending while it
    // is blocked. Each test has its own thread, which ends with it.
    // SAFETY: plain calls on a set that is initialised first.
    unsafe {
        let mut set: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        libc::sigaddset(&mut set, libc::SIGPIPE);
        assert_eq!(
            libc::pthread_sigmask(libc::SIG_BLOCK, &set, std::ptr::null_mut()),
            0
        );
    }
    let mut failed = 0;
    for _ in 0..10 {
        let r = async {
            w.write_all(b"hello").await?;
            w.flush().await
        };
        failed += r.await.is_err() as u32;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(failed > 0, "the connection was not closed");
    // SAFETY: as above.
    unsafe {
        let mut set: libc::sigset_t = std::mem::zeroed();
        assert_eq!(libc::sigpending(&mut set), 0);
        libc::sigismember(&set, libc::SIGPIPE) == 1
    }
}

/// Both ends of a connection, as the coordinator and its peers use it.
async fn pair() -> (transport::ServerStream, transport::ClientStream) {
    let dir = tempfile::tempdir().unwrap();
    let id = ServerIdentity::load_or_create(dir.path()).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let acceptor = id.acceptor();
    let accept = async {
        let (tcp, _) = listener.accept().await.unwrap();
        transport::accept(&acceptor, tcp).await.unwrap()
    };
    let (server, client) = tokio::join!(accept, transport::connect(&addr, id.fingerprint()));
    (server, client.unwrap())
}

#[tokio::test]
async fn client_side_gets_an_error_and_no_signal() {
    let (server, client) = pair().await;
    drop(server);
    assert!(!raises_sigpipe(client).await);
}

#[tokio::test]
async fn server_side_gets_an_error_and_no_signal() {
    let (server, client) = pair().await;
    drop(client);
    assert!(!raises_sigpipe(server).await);
}

fn assert_runs(c: &mut Child, who: &str) {
    if let Some(s) = c.try_wait().unwrap() {
        panic!("the {who} ended: {s}");
    }
}

fn signal(c: &Child, sig: i32) {
    let pid = c.id().expect("it runs") as i32;
    // SAFETY: a child that was not waited for, so the pid is still its own.
    assert_eq!(unsafe { libc::kill(pid, sig) }, 0);
}

fn cmesh() -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_cmesh"));
    c.env("CMESH_LOG", "off")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    c
}

/// Clients ask many things at once and are gone before the answers.
#[tokio::test]
async fn coordinator_survives_clients_that_leave() {
    let dir = tempfile::tempdir().unwrap();
    let (fp, admin) = {
        let c = Coordinator::bind("127.0.0.1:0", CoordinatorConfig::new(dir.path()))
            .await
            .unwrap();
        let admin = c.credentials().admin_token.clone();
        (c.fingerprint().to_string(), admin)
    };
    // See `restart_port` in tests/crash_consistency.rs.
    let mut port = 10_000 + (std::process::id().wrapping_mul(83) % 20_000) as u16;
    while std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
        port += 1;
    }
    let addr = format!("127.0.0.1:{port}");
    let mut coord = cmesh()
        .args(["coordinator", "--listen", &addr, "--state-dir"])
        .arg(dir.path())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while let Err(e) = Client::connect(&addr, &fp, &admin).await {
        assert_runs(&mut coord, "coordinator");
        assert!(Instant::now() < deadline, "{e:#}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    for _ in 0..20 {
        let mut s = transport::connect(&addr, &fp).await.unwrap();
        let hello = Msg::HelloClient {
            version: PROTOCOL_VERSION,
            token: admin.clone(),
        };
        write_msg(&mut s, &hello).await.unwrap();
        let welcome = read_msg(&mut s).await.unwrap();
        assert!(matches!(welcome, Some(Msg::Welcome { .. })), "{welcome:?}");
        // It must not answer before the client is gone: closing a connection
        // with an unread answer resets it, and then no signal is raised.
        signal(&coord, libc::SIGSTOP);
        for _ in 0..50 {
            write_msg(&mut s, &Msg::Status).await.unwrap();
        }
        drop(s);
        signal(&coord, libc::SIGCONT);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_runs(&mut coord, "coordinator");
    }
    let mut c = Client::connect(&addr, &fp, &admin).await.unwrap();
    c.status().await.unwrap();
}

/// The coordinator goes away while a worker reports many results.
#[tokio::test]
async fn worker_survives_a_coordinator_that_leaves() {
    let dir = tempfile::tempdir().unwrap();
    let id = ServerIdentity::load_or_create(dir.path()).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let mut worker = cmesh()
        .args(["worker", "--name", "w", "--slots", "2", "--gpus", "none"])
        .arg("--state-dir")
        .arg(dir.path().join("w"))
        .env("CMESH_COORDINATOR", &addr)
        .env("CMESH_FINGERPRINT", id.fingerprint())
        .env("CMESH_WORKER_TOKEN", "any")
        .spawn()
        .unwrap();
    for round in 0..10 {
        // The worker comes back every time.
        let accept = async {
            let (tcp, _) = listener.accept().await.unwrap();
            transport::accept(&id.acceptor(), tcp).await.unwrap()
        };
        let mut s = match tokio::time::timeout(Duration::from_secs(20), accept).await {
            Ok(s) => s,
            Err(_) => {
                assert_runs(&mut worker, "worker");
                panic!("the worker did not reconnect in round {round}");
            }
        };
        let hello = read_msg(&mut s).await.unwrap();
        assert!(matches!(hello, Some(Msg::HelloWorker { .. })), "{hello:?}");
        let welcome = Msg::Welcome {
            id: 1,
            features: vec![],
            session: None,
        };
        write_msg(&mut s, &welcome).await.unwrap();
        for slot in 0..60 {
            let task = TaskSpec {
                job: 1,
                slot,
                index: slot as i64,
                attempt: 1,
                lease: round * 100 + slot as u64,
                command: "true".into(),
                cpus: 1,
                timeout_secs: None,
                cwd: None,
                env: vec![],
                inputs: None,
                collect: vec![],
                max_output_bytes: None,
                gpus: vec![],
                service: None,
                isolation: Default::default(),
                broker: None,
            };
            write_msg(&mut s, &Msg::Assign { task }).await.unwrap();
        }
        while !matches!(read_msg(&mut s).await.unwrap(), Some(Msg::TaskDone { .. })) {}
        drop(s);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_runs(&mut worker, "worker");
    }
}
