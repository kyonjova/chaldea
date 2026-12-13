//! Unified streaming subprocess runner with process-group isolation and bounded teardown.
//!
//! Every child runs in its own POSIX process group (`setpgid(0, 0)`) so cancellation or timeout
//! kills descendant workers (`-pgid`) and bounds `child.wait()` to 3 s, preventing unkillable
//! setuid helpers (such as local `sudo -n chaldea-spark-update`) or detached descendants from
//! wedging `FleetLease`.

use std::process::{ExitStatus, Stdio};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::Command;
use tokio::sync::watch;

const POST_KILL_WAIT_GRACE: Duration = Duration::from_secs(3);
const READER_DRAIN_GRACE: Duration = Duration::from_secs(2);

#[derive(Debug)]
pub(crate) enum RunOutcome {
    Exited(ExitStatus),
    TimedOut,
    Cancelled(String),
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

#[cfg(unix)]
struct ProcessGroupGuard(Option<i32>);

#[cfg(unix)]
impl ProcessGroupGuard {
    fn new(pgid: Option<i32>) -> Self {
        Self(pgid)
    }

    fn disarm(&mut self) {
        self.0 = None;
    }

    fn kill_now(&mut self) {
        if let Some(pgid) = self.0.take() {
            // SAFETY: signals the isolated process group created via `setpgid(0, 0)`.
            unsafe {
                let _ = libc::kill(-pgid, libc::SIGKILL);
            }
        }
    }
}

#[cfg(unix)]
impl Drop for ProcessGroupGuard {
    fn drop(&mut self) {
        self.kill_now();
    }
}

/// Spawn `command` with piped stdout/stderr, forward each output line to `on_line`, and wait for
/// completion subject to `timeout` and optional `cancel` watch channel (`Some(actor)` cancels).
pub(crate) async fn run_streaming<F>(
    command: Command,
    timeout: Duration,
    cancel: Option<&mut watch::Receiver<Option<String>>>,
    on_line: F,
) -> Result<RunOutcome, String>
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
    mut command: Command,
    timeout: Duration,
    cancel: Option<&mut watch::Receiver<Option<String>>>,
    on_stdout: FO,
    on_stderr: FE,
) -> Result<RunOutcome, String>
where
    FO: Fn(String) + Send + Sync + 'static,
    FE: Fn(String) + Send + Sync + 'static,
{
    if let Some(rx) = cancel.as_deref()
        && let Some(by) = rx.borrow().clone()
    {
        return Ok(RunOutcome::Cancelled(by));
    }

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

    let mut child = command
        .spawn()
        .map_err(|e| format!("cannot start command: {e}"))?;
    let child_pgid = child.id().and_then(|pid| i32::try_from(pid).ok());
    #[cfg(unix)]
    let mut pgid_guard = ProcessGroupGuard::new(child_pgid);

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
            res = child.wait() => res.map(RunOutcome::Exited).map_err(|e| format!("wait failed: {e}")),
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
            res = child.wait() => res.map(RunOutcome::Exited).map_err(|e| format!("wait failed: {e}")),
            _ = &mut sleep => Ok(RunOutcome::TimedOut),
        },
    };

    match &outcome {
        Ok(RunOutcome::Exited(_)) => {
            // Preserve detached launchers (e.g. `flare orbit run --detach`) once the parent exits.
            #[cfg(unix)]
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
            #[cfg(unix)]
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
}
