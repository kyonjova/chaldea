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

async fn pump_lines<R: AsyncRead + Unpin>(reader: R, on_line: Arc<dyn Fn(String) + Send + Sync>) {
    let mut reader = BufReader::new(reader);
    let mut buf = Vec::with_capacity(512);
    loop {
        buf.clear();
        match reader.read_until(b'\n', &mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(_) => {
                if buf.len() > 64 * 1024 {
                    buf.truncate(64 * 1024);
                }
                while matches!(buf.last(), Some(b'\n' | b'\r')) {
                    buf.pop();
                }
                on_line(String::from_utf8_lossy(&buf).into_owned());
            }
        }
    }
}

/// Spawn `command` with piped stdout/stderr, forward each output line to `on_line`, and wait for
/// completion subject to `timeout` and optional `cancel` watch channel (`Some(actor)` cancels).
pub(crate) async fn run_streaming<F>(
    mut command: Command,
    timeout: Duration,
    cancel: Option<&mut watch::Receiver<Option<String>>>,
    on_line: F,
) -> Result<RunOutcome, String>
where
    F: Fn(String) + Send + Sync + 'static,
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
            let _ = libc::setpgid(0, 0);
            Ok(())
        });
    }

    let mut child = command
        .spawn()
        .map_err(|e| format!("cannot start command: {e}"))?;
    let child_pgid = child.id().and_then(|pid| i32::try_from(pid).ok());

    let sink: Arc<dyn Fn(String) + Send + Sync> = Arc::new(on_line);
    let mut out_task = tokio::spawn(pump_lines(
        child.stdout.take().expect("piped stdout"),
        sink.clone(),
    ));
    let mut err_task = tokio::spawn(pump_lines(child.stderr.take().expect("piped stderr"), sink));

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
            if let Some(pgid) = child_pgid {
                // SAFETY: signals the isolated process group created via `setpgid(0, 0)`.
                unsafe {
                    let _ = libc::kill(-pgid, libc::SIGKILL);
                }
            }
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
