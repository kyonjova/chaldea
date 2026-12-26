//! Unified streaming subprocess runner with process-group isolation and bounded teardown.
//!
//! Every child runs in its own POSIX process group (`setpgid(0, 0)`) so cancellation or timeout
//! kills descendant workers (`-pgid`) and bounds `child.wait()` to 3 s, preventing unkillable
//! setuid helpers (such as local `sudo -n chaldea-spark-update`) or detached descendants from
//! wedging `FleetLease`.

use std::process::{ExitStatus, Stdio};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, BufReader};
use tokio::process::Command;
use tokio::sync::watch;

pub(crate) const POST_KILL_WAIT_GRACE: Duration = Duration::from_secs(3);
const READER_DRAIN_GRACE: Duration = Duration::from_secs(2);

#[derive(Debug)]
pub(crate) enum RunOutcome {
    Exited(ExitStatus),
    TimedOut,
    Cancelled(String),
}

#[derive(Debug)]
pub(crate) enum RunError {
    Spawn(String),
    Wait(String),
}

impl std::fmt::Display for RunError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Spawn(msg) => write!(f, "cannot start command: {msg}"),
            Self::Wait(msg) => write!(f, "wait failed: {msg}"),
        }
    }
}

const MAX_LINE_BYTES: usize = 64 * 1024;

/// Stream lines split on either `\n` or `\r` (handling `\r\n` without emitting empty lines and
/// forwarding `\r`-delimited `rsync --info=progress2` / `hf` progress updates live) while capping
/// per-line memory at `max_line_bytes` *during* reading. Stops early if `on_line` returns `false`.
pub(crate) async fn pump_lines_async<R, F, Fut>(reader: R, max_line_bytes: usize, mut on_line: F)
where
    R: AsyncRead + Unpin,
    F: FnMut(String) -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let mut reader = BufReader::new(reader);
    let mut buf = Vec::with_capacity(512);
    let mut skip_lf = false;

    loop {
        let mut emitted = None;
        let mut eof = false;
        {
            let chunk = match reader.fill_buf().await {
                Ok([]) | Err(_) => {
                    eof = true;
                    &[][..]
                }
                Ok(c) => c,
            };

            let mut consumed = 0usize;
            while consumed < chunk.len() {
                if skip_lf {
                    skip_lf = false;
                    if chunk[consumed] == b'\n' {
                        consumed += 1;
                        continue;
                    }
                }
                let slice = &chunk[consumed..];
                if let Some(pos) = slice.iter().position(|&b| b == b'\n' || b == b'\r') {
                    let take = pos.min(max_line_bytes.saturating_sub(buf.len()));
                    buf.extend_from_slice(&slice[..take]);
                    let delim = slice[pos];
                    consumed += pos + 1;
                    if delim == b'\r' {
                        skip_lf = true;
                    }
                    emitted = Some(String::from_utf8_lossy(&buf).into_owned());
                    buf.clear();
                    break;
                } else {
                    let take = slice.len().min(max_line_bytes.saturating_sub(buf.len()));
                    buf.extend_from_slice(&slice[..take]);
                    consumed += slice.len();
                }
            }
            reader.consume(consumed);
        }

        if let Some(line) = emitted {
            if !on_line(line).await {
                return;
            }
            continue;
        }
        if eof {
            break;
        }
    }

    if !buf.is_empty() {
        let _ = on_line(String::from_utf8_lossy(&buf).into_owned()).await;
    }
}

async fn pump_lines<R: AsyncRead + Unpin>(reader: R, on_line: Arc<dyn Fn(String) + Send + Sync>) {
    pump_lines_async(reader, MAX_LINE_BYTES, |line| {
        on_line(line);
        std::future::ready(true)
    })
    .await;
}

/// RAII process-group guard: sends `SIGKILL` to `-pgid` on drop (including task abort,
/// timeout, cancel, or daemon shutdown) unless explicitly disarmed after a clean exit.
pub(crate) struct ProcessGroupGuard {
    #[cfg(unix)]
    pgid: Option<i32>,
}

impl ProcessGroupGuard {
    #[cfg(unix)]
    pub(crate) fn new(pgid: Option<i32>) -> Self {
        Self { pgid }
    }

    #[cfg(not(unix))]
    pub(crate) fn new(_pgid: Option<i32>) -> Self {
        Self {}
    }

    pub(crate) fn disarm(&mut self) {
        #[cfg(unix)]
        {
            self.pgid = None;
        }
    }

    pub(crate) fn kill_now(&mut self) {
        #[cfg(unix)]
        if let Some(pgid) = self.pgid.take() {
            // SAFETY: signals the isolated process group created via `setpgid(0, 0)` / `setsid()`.
            unsafe {
                let _ = libc::kill(-pgid, libc::SIGKILL);
            }
        }
    }
}

impl Drop for ProcessGroupGuard {
    fn drop(&mut self) {
        self.kill_now();
    }
}

/// Configure `command` with piped stdout/stderr, `Stdio::null()` stdin, `kill_on_drop(true)`,
/// and POSIX process-group isolation (`setpgid(0, 0)`), then spawn it paired with a
/// [`ProcessGroupGuard`].
pub(crate) fn spawn_isolated(
    mut command: Command,
) -> Result<(tokio::process::Child, ProcessGroupGuard), std::io::Error> {
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    #[cfg(unix)]
    // SAFETY: `setpgid(0, 0)` is async-signal-safe and runs between fork and exec.
    unsafe {
        command.pre_exec(|| {
            if libc::setpgid(0, 0) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }

    let child = command.spawn()?;
    let child_pgid = child.id().and_then(|pid| i32::try_from(pid).ok());
    Ok((child, ProcessGroupGuard::new(child_pgid)))
}

#[derive(Debug)]
pub(crate) struct BoundedOutput {
    pub(crate) status: ExitStatus,
    pub(crate) stdout: Vec<u8>,
    pub(crate) stderr: Vec<u8>,
}

#[derive(Debug)]
pub(crate) enum BoundedOutcome {
    Exited(BoundedOutput),
    TimedOut,
}

async fn read_capped<R: AsyncRead + Unpin>(
    mut reader: R,
    max_bytes: usize,
) -> std::io::Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let n = reader.read(&mut chunk).await?;
        if n == 0 {
            break;
        }
        let rem = max_bytes.saturating_sub(out.len());
        if rem > 0 {
            out.extend_from_slice(&chunk[..n.min(rem)]);
        }
    }
    Ok(out)
}

/// Spawn `command` in an isolated POSIX process group (`ProcessGroupGuard`), pipe `stdin_bytes`
/// to child stdin and close it, then capture stdout and stderr capped at `max_bytes` each.
pub(crate) async fn run_bounded_output_with_stdin(
    mut command: Command,
    stdin_bytes: &[u8],
    timeout: Duration,
    max_bytes: usize,
) -> Result<BoundedOutcome, RunError> {
    use tokio::io::AsyncWriteExt;

    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    #[cfg(unix)]
    // SAFETY: `setpgid(0, 0)` is async-signal-safe and runs between fork and exec.
    unsafe {
        command.pre_exec(|| {
            if libc::setpgid(0, 0) != 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }

    let mut child = command
        .spawn()
        .map_err(|e| RunError::Spawn(e.to_string()))?;
    let child_pgid = child.id().and_then(|pid| i32::try_from(pid).ok());
    let mut pgid_guard = ProcessGroupGuard::new(child_pgid);
    let mut stdin_pipe = child.stdin.take().expect("piped stdin");
    let stdout_pipe = child.stdout.take().expect("piped stdout");
    let stderr_pipe = child.stderr.take().expect("piped stderr");

    let write_fut = async {
        // Ignore BrokenPipe if the child exited early before reading all of stdin;
        // the caller inspects `status` and `stderr`.
        if let Err(err) = stdin_pipe.write_all(stdin_bytes).await
            && err.kind() != std::io::ErrorKind::BrokenPipe
        {
            return Err(err);
        }
        let _ = stdin_pipe.shutdown().await;
        drop(stdin_pipe);
        Ok::<(), std::io::Error>(())
    };

    match tokio::time::timeout(timeout, async {
        let ((), status, stdout, stderr) = tokio::try_join!(
            write_fut,
            child.wait(),
            read_capped(stdout_pipe, max_bytes),
            read_capped(stderr_pipe, max_bytes),
        )?;
        Ok::<_, std::io::Error>((status, stdout, stderr))
    })
    .await
    {
        Ok(Ok((status, stdout, stderr))) => {
            pgid_guard.disarm();
            Ok(BoundedOutcome::Exited(BoundedOutput {
                status,
                stdout,
                stderr,
            }))
        }
        Ok(Err(err)) => {
            pgid_guard.kill_now();
            let _ = tokio::time::timeout(POST_KILL_WAIT_GRACE, child.wait()).await;
            Err(RunError::Wait(err.to_string()))
        }
        Err(_) => {
            pgid_guard.kill_now();
            let _ = tokio::time::timeout(POST_KILL_WAIT_GRACE, child.wait()).await;
            Ok(BoundedOutcome::TimedOut)
        }
    }
}

/// Spawn `command` in an isolated POSIX process group (`ProcessGroupGuard`) and capture stdout
/// and stderr capped at `max_bytes` each (continuing to drain excess bytes so the child never
/// deadlocks on a full pipe). Kills the entire process group on timeout or future cancellation.
pub(crate) async fn run_bounded_output(
    command: Command,
    timeout: Duration,
    max_bytes: usize,
) -> Result<BoundedOutcome, RunError> {
    let (mut child, mut pgid_guard) =
        spawn_isolated(command).map_err(|e| RunError::Spawn(e.to_string()))?;
    let stdout_pipe = child.stdout.take().expect("piped stdout");
    let stderr_pipe = child.stderr.take().expect("piped stderr");

    match tokio::time::timeout(timeout, async {
        let (status, stdout, stderr) = tokio::try_join!(
            child.wait(),
            read_capped(stdout_pipe, max_bytes),
            read_capped(stderr_pipe, max_bytes),
        )?;
        Ok::<_, std::io::Error>((status, stdout, stderr))
    })
    .await
    {
        Ok(Ok((status, stdout, stderr))) => {
            pgid_guard.disarm();
            Ok(BoundedOutcome::Exited(BoundedOutput {
                status,
                stdout,
                stderr,
            }))
        }
        Ok(Err(e)) => {
            pgid_guard.kill_now();
            let _ = child.start_kill();
            let _ = tokio::time::timeout(POST_KILL_WAIT_GRACE, child.wait()).await;
            Err(RunError::Wait(e.to_string()))
        }
        Err(_) => {
            pgid_guard.kill_now();
            let _ = child.start_kill();
            let _ = tokio::time::timeout(POST_KILL_WAIT_GRACE, child.wait()).await;
            Ok(BoundedOutcome::TimedOut)
        }
    }
}

/// Spawn `command` with piped stdout/stderr, forward each output line to `on_line`, and wait for
/// completion subject to `timeout` and optional `cancel` watch channel (`Some(actor)` cancels).
pub(crate) async fn run_streaming<F>(
    command: Command,
    timeout: Duration,
    cancel: Option<&mut watch::Receiver<Option<String>>>,
    on_line: F,
) -> Result<RunOutcome, RunError>
where
    F: Fn(String) + Send + Sync + 'static,
{
    let sink = Arc::new(on_line);
    let err_sink = sink.clone();
    run_streaming_split(
        command,
        timeout,
        cancel,
        move |line| sink(line),
        move |line| err_sink(line),
    )
    .await
}

/// Spawn `command` with piped stdout/stderr, forwarding stdout and stderr lines to separate
/// callbacks, with isolated process-group cleanup (`ProcessGroupGuard`) on timeout, cancellation,
/// error, or task drop/abort.
pub(crate) async fn run_streaming_split<FO, FE>(
    command: Command,
    timeout: Duration,
    cancel: Option<&mut watch::Receiver<Option<String>>>,
    on_stdout: FO,
    on_stderr: FE,
) -> Result<RunOutcome, RunError>
where
    FO: Fn(String) + Send + Sync + 'static,
    FE: Fn(String) + Send + Sync + 'static,
{
    if let Some(rx) = cancel.as_deref()
        && let Some(by) = rx.borrow().clone()
    {
        return Ok(RunOutcome::Cancelled(by));
    }

    let (mut child, mut pgid_guard) =
        spawn_isolated(command).map_err(|e| RunError::Spawn(e.to_string()))?;
    let child_pgid = child.id().and_then(|pid| i32::try_from(pid).ok());

    let out_sink: Arc<dyn Fn(String) + Send + Sync> = Arc::new(on_stdout);
    let err_sink: Arc<dyn Fn(String) + Send + Sync> = Arc::new(on_stderr);
    let mut out_task = tokio::spawn(pump_lines(
        child.stdout.take().expect("piped stdout"),
        out_sink,
    ));
    let mut err_task = tokio::spawn(pump_lines(
        child.stderr.take().expect("piped stderr"),
        err_sink,
    ));

    let sleep = tokio::time::sleep(timeout);
    tokio::pin!(sleep);

    let outcome = match cancel {
        Some(rx) => tokio::select! {
            res = child.wait() => res.map(RunOutcome::Exited).map_err(|e| RunError::Wait(e.to_string())),
            _ = &mut sleep => Ok(RunOutcome::TimedOut),
            val = rx.wait_for(Option::is_some) => {
                let by = val
                    .ok()
                    .and_then(|v| v.clone())
                    .unwrap_or_else(|| "operator".to_owned());
                Ok(RunOutcome::Cancelled(by))
            }
        },
        None => tokio::select! {
            res = child.wait() => res.map(RunOutcome::Exited).map_err(|e| RunError::Wait(e.to_string())),
            _ = &mut sleep => Ok(RunOutcome::TimedOut),
        },
    };

    match &outcome {
        Ok(RunOutcome::Exited(_)) => {
            // Preserve detached launchers (e.g. `flare orbit run --detach`) once the parent exits.
            pgid_guard.disarm();
            if tokio::time::timeout(READER_DRAIN_GRACE, &mut out_task)
                .await
                .is_err()
            {
                out_task.abort();
            }
            if tokio::time::timeout(READER_DRAIN_GRACE, &mut err_task)
                .await
                .is_err()
            {
                err_task.abort();
            }
        }
        Ok(RunOutcome::TimedOut | RunOutcome::Cancelled(_)) | Err(_) => {
            pgid_guard.kill_now();
            let _ = child.start_kill();
            // Bound wait after kill so an unkillable setuid child (e.g. `sudo` returning EPERM)
            // cannot wedge the caller or `FleetLease` indefinitely.
            if tokio::time::timeout(POST_KILL_WAIT_GRACE, child.wait())
                .await
                .is_err()
            {
                tracing::warn!(
                    pgid = ?child_pgid,
                    "subprocess did not exit within {}s after SIGKILL; detaching to avoid lease deadlock",
                    POST_KILL_WAIT_GRACE.as_secs()
                );
            }
            out_task.abort();
            err_task.abort();
        }
    }

    outcome
}

#[cfg(all(test, unix))]
pub(crate) fn is_process_dead(pid: i32) -> bool {
    // SAFETY: signal 0 probes existence without delivering a signal.
    if unsafe { libc::kill(pid, 0) } != 0 {
        return true;
    }
    // In PID namespaces without a reaping PID 1 (e.g. containers/sandboxes), a SIGKILL'd
    // grandchild lingers as a zombie (`Z`/`X`) even though it has already terminated.
    #[cfg(target_os = "linux")]
    if let Ok(stat) = std::fs::read_to_string(format!("/proc/{pid}/stat"))
        && let Some((_, rest)) = stat.rsplit_once(')')
        && matches!(rest.trim_start().as_bytes().first(), Some(b'Z' | b'X'))
    {
        return true;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn pump_lines_splits_carriage_return_progress_frames_and_caps_line_length() {
        let mut payload = Vec::new();
        payload.extend_from_slice(b"  10%   12.3MB/s\r  50%   45.6MB/s\r\n 100%   99.9MB/s\n");
        payload.extend(std::iter::repeat_n(b'x', MAX_LINE_BYTES + 4096));

        let lines = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let sink = lines.clone();
        pump_lines(
            &payload[..],
            Arc::new(move |line| {
                sink.lock().unwrap().push(line);
            }),
        )
        .await;

        let captured = lines.lock().unwrap().clone();
        assert_eq!(captured.len(), 4);
        assert_eq!(captured[0], "  10%   12.3MB/s");
        assert_eq!(captured[1], "  50%   45.6MB/s");
        assert_eq!(captured[2], " 100%   99.9MB/s");
        assert_eq!(captured[3].len(), MAX_LINE_BYTES);
        assert!(captured[3].bytes().all(|b| b == b'x'));
    }

    /// Test reader that delivers one byte per `poll_read` to exercise chunk-boundary `\r\n` splits.
    struct OneByteReader<'a> {
        data: &'a [u8],
        pos: usize,
    }

    impl AsyncRead for OneByteReader<'_> {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            if self.pos < self.data.len() {
                buf.put_slice(&self.data[self.pos..self.pos + 1]);
                self.pos += 1;
            }
            std::task::Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn pump_lines_async_handles_early_stop_split_crlf_and_trailing_cr() {
        // 1. Split `\r\n` across 1-byte chunks and trailing `\r` at EOF produce exact lines.
        let mut out = Vec::new();
        pump_lines_async(
            OneByteReader {
                data: b"alpha\r\nbeta\r",
                pos: 0,
            },
            MAX_LINE_BYTES,
            |line| {
                out.push(line);
                std::future::ready(true)
            },
        )
        .await;
        assert_eq!(out, vec!["alpha", "beta"]);

        // 2. Returning `false` stops pumping immediately with no trailing partial flush.
        let mut stopped = Vec::new();
        pump_lines_async(
            OneByteReader {
                data: b"first\nsecond\ntrailing-without-nl",
                pos: 0,
            },
            MAX_LINE_BYTES,
            |line| {
                stopped.push(line);
                std::future::ready(false)
            },
        )
        .await;
        assert_eq!(stopped, vec!["first"]);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn process_group_guard_kills_timed_out_group_and_preserves_detached_exited_child() {
        // 1. Timed-out parent + background grandchild: `-pgid` SIGKILL kills grandchild too.
        let pids = Arc::new(std::sync::Mutex::new(Vec::<i32>::new()));
        let sink = pids.clone();
        let mut cmd = Command::new("sh");
        cmd.args(["-c", "sleep 30 >/dev/null 2>&1 & echo $!; wait"]);
        let outcome = run_streaming(cmd, Duration::from_millis(250), None, move |line| {
            if let Ok(pid) = line.trim().parse::<i32>() {
                sink.lock().unwrap().push(pid);
            }
        })
        .await
        .unwrap();
        assert!(matches!(outcome, RunOutcome::TimedOut));
        let pid = pids
            .lock()
            .unwrap()
            .first()
            .copied()
            .expect("grandchild pid should be reported before timeout");
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        let mut gone = false;
        while std::time::Instant::now() < deadline {
            if is_process_dead(pid) {
                gone = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(gone, "timed-out grandchild pid {pid} survived SIGKILL");

        // 2. Normal exit `0` disarms guard so a detached descendant stays alive until cleaned up.
        let detached_pids = Arc::new(std::sync::Mutex::new(Vec::<i32>::new()));
        let sink2 = detached_pids.clone();
        let mut cmd2 = Command::new("sh");
        cmd2.args([
            "-c",
            "sleep 30 </dev/null >/dev/null 2>&1 & echo $!; exit 0",
        ]);
        let outcome2 = run_streaming(cmd2, Duration::from_secs(5), None, move |line| {
            if let Ok(pid) = line.trim().parse::<i32>() {
                sink2.lock().unwrap().push(pid);
            }
        })
        .await
        .unwrap();
        assert!(matches!(outcome2, RunOutcome::Exited(st) if st.success()));
        let detached_pid = detached_pids
            .lock()
            .unwrap()
            .first()
            .copied()
            .expect("detached pid should be reported before exit");
        let alive = !is_process_dead(detached_pid);
        // Clean up the test's detached sleep unconditionally before asserting.
        unsafe {
            let _ = libc::kill(detached_pid, libc::SIGKILL);
        }
        assert!(
            alive,
            "disarmed guard killed detached descendant pid {detached_pid}"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn run_bounded_output_caps_bytes_and_kills_process_group_on_timeout_or_drop() {
        // 1. Caps stdout cleanly without stalling a noisy child.
        let mut cmd = Command::new("sh");
        cmd.args(["-c", "printf 'abcdefghij'; printf 'err123456' >&2"]);
        let out = run_bounded_output(cmd, Duration::from_secs(5), 4)
            .await
            .unwrap();
        match out {
            BoundedOutcome::Exited(b) => {
                assert!(b.status.success());
                assert_eq!(b.stdout, b"abcd");
                assert_eq!(b.stderr, b"err1");
            }
            BoundedOutcome::TimedOut => panic!("unexpected timeout"),
        }

        // 2. Kills grandchild process group on timeout.
        let pid_file =
            std::env::temp_dir().join(format!("chaldea-bounded-pgid-{}.pid", std::process::id()));
        let _ = std::fs::remove_file(&pid_file);
        let mut cmd2 = Command::new("sh");
        cmd2.args([
            "-c",
            &format!(
                "sleep 30 >/dev/null 2>&1 & echo $! > '{}'; wait",
                pid_file.display()
            ),
        ]);
        let res = run_bounded_output(cmd2, Duration::from_millis(250), 1024)
            .await
            .unwrap();
        assert!(matches!(res, BoundedOutcome::TimedOut));
        if let Ok(raw) = std::fs::read_to_string(&pid_file)
            && let Ok(pid) = raw.trim().parse::<i32>()
        {
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            let mut gone = false;
            while std::time::Instant::now() < deadline {
                if is_process_dead(pid) {
                    gone = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert!(gone, "timed-out grandchild pid {pid} survived SIGKILL");
        }
        let _ = std::fs::remove_file(&pid_file);
    }
}
