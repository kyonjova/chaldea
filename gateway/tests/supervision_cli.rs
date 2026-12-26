//! Subprocess integration tests for `chaldea-gateway serve`:
//! `--ready-fd <FD>` readiness JSON handshake, `--lifecycle-stdin` EOF graceful shutdown
//! with SQLite WAL truncation, credential-separation fail-closed startup, and `--admin-unix-socket`.

use std::fs::{self, File};
use std::io::Read;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::body::Body;
use http_body_util::BodyExt;
use hyper_util::client::legacy::Client;
use hyper_util::rt::{TokioExecutor, TokioTimer};
use serde_json::Value;

struct TempDir(PathBuf);
impl TempDir {
    fn new(name: &str) -> Self {
        static N: AtomicU64 = AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "chaldea-gw-cli-{name}-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&p);
        fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Create a pipe with `O_CLOEXEC` set on BOTH ends so the child process does not
/// accidentally inherit the original write fd alongside `dup2(write_raw, 3)`.
fn make_cloexec_pipe() -> (OwnedFd, OwnedFd) {
    let mut fds = [0i32; 2];
    let rc = unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) };
    assert_eq!(rc, 0, "pipe2(O_CLOEXEC) failed");
    unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) }
}

#[tokio::test]
async fn ready_fd_and_lifecycle_stdin_eof_graceful_shutdown_truncates_wal() {
    let dir = TempDir::new("ready-eof");
    let data_dir = dir.0.join("data");
    let (read_fd, write_fd) = make_cloexec_pipe();
    let write_raw = write_fd.as_raw_fd();

    let mut cmd = Command::new(env!("CARGO_BIN_EXE_chaldea-gateway"));
    cmd.args(["serve", "--ready-fd", "3", "--lifecycle-stdin"])
        .env("CHALDEA_GATEWAY_DATA_DIR", &data_dir)
        .env("CHALDEA_GATEWAY_BIND", "127.0.0.1")
        .env("CHALDEA_GATEWAY_PORT", "0")
        .env("UPLINK_INFERENCE_URL", "http://192.0.2.10:7979/v1")
        .env("UPLINK_INFERENCE_KEY", "sk-inf-only")
        .env("UPLINK_API_KEY", "sk-ctrl-only")
        .env("CHALDEA_GATEWAY_ADMIN_TOKEN", "cli-test-admin-token")
        .env("CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS", "5")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit());

    // Duplicate the write end onto fd 3 with FD_CLOEXEC cleared; the original pipe fds
    // stay O_CLOEXEC so ONLY fd 3 survives exec and closing fd 3 yields immediate EOF.
    unsafe {
        cmd.pre_exec(move || {
            if write_raw != 3 && libc::dup2(write_raw, 3) == -1 {
                return Err(std::io::Error::last_os_error());
            }
            let flags = libc::fcntl(3, libc::F_GETFD);
            if flags == -1 {
                return Err(std::io::Error::last_os_error());
            }
            if libc::fcntl(3, libc::F_SETFD, flags & !libc::FD_CLOEXEC) == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }

    let mut child = cmd.spawn().expect("spawn chaldea-gateway");
    drop(write_fd);

    let ready_line = tokio::time::timeout(
        Duration::from_secs(10),
        tokio::task::spawn_blocking(move || {
            let mut reader = File::from(read_fd);
            let mut s = String::new();
            reader.read_to_string(&mut s).unwrap();
            s
        }),
    )
    .await
    .expect("timed out waiting for --ready-fd 3 readiness JSON and EOF")
    .unwrap();

    let ready: Value =
        serde_json::from_str(ready_line.trim()).expect("valid JSON line on --ready-fd 3");
    assert_eq!(ready["ready"], true);
    let admin_url = ready["admin_url"].as_str().unwrap().to_owned();
    let listen_addr = ready["listen_addr"].as_str().unwrap().to_owned();
    assert!(admin_url.starts_with("http://127.0.0.1:"));
    assert!(listen_addr.starts_with("127.0.0.1:"));

    // Verify /health on proxy and /admin/status on loopback admin API both respond 200.
    let client = Client::builder(TokioExecutor::new())
        .timer(TokioTimer::new())
        .pool_timer(TokioTimer::new())
        .build_http();

    let health = client
        .request(
            hyper::Request::builder()
                .uri(format!("http://{listen_addr}/health"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(health.status(), http::StatusCode::OK);
    let _ = health.into_body().collect().await.unwrap();

    let status = client
        .request(
            hyper::Request::builder()
                .uri(format!("{admin_url}/admin/status"))
                .header("x-chaldea-admin-token", "cli-test-admin-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(status.status(), http::StatusCode::OK);
    let status_json: Value =
        serde_json::from_slice(&status.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(status_json["state"], "running");

    // Close stdin pipe -> triggers --lifecycle-stdin EOF graceful shutdown even while
    // HTTP keep-alive client is still alive!
    drop(child.stdin.take());

    let exit_status = tokio::time::timeout(
        Duration::from_secs(10),
        tokio::task::spawn_blocking(move || child.wait().unwrap()),
    )
    .await
    .expect("child must shut down promptly on stdin EOF")
    .unwrap();
    assert!(
        exit_status.success(),
        "expected clean exit on stdin EOF, got {exit_status}"
    );

    // Verify WAL truncation on both SQLite databases!
    for db in ["gateway.db", "gateway-logs.db"] {
        let wal = data_dir.join(format!("{db}-wal"));
        if wal.exists() {
            assert_eq!(
                fs::metadata(&wal).unwrap().len(),
                0,
                "expected 0-byte WAL after graceful shutdown for {db}"
            );
        }
    }
}

#[test]
fn serve_fails_closed_when_inference_key_equals_api_key() {
    let dir = TempDir::new("cred-sep");
    let output = Command::new(env!("CARGO_BIN_EXE_chaldea-gateway"))
        .args(["serve"])
        .env("CHALDEA_GATEWAY_DATA_DIR", dir.0.join("data"))
        .env("UPLINK_INFERENCE_URL", "http://192.0.2.10:7979")
        .env("UPLINK_INFERENCE_KEY", "same-secret")
        .env("UPLINK_API_KEY", "same-secret")
        .env("CHALDEA_GATEWAY_ADMIN_TOKEN", "adm-tok")
        .output()
        .expect("run chaldea-gateway");

    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("UPLINK_INFERENCE_KEY must not match UPLINK_API_KEY"),
        "unexpected stderr: {stderr}"
    );
}
