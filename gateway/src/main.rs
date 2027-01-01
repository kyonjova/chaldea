use std::ffi::OsStr;
use std::fs::File;
use std::io::{Read, Write};
use std::os::fd::{FromRawFd, OwnedFd, RawFd};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use chaldea_gateway::admin::{
    AdminApiState, bind_admin_unix_socket, bind_loopback_admin_tcp, build_admin_router,
};
use chaldea_gateway::config::GatewayConfig;
use chaldea_gateway::metrics::GatewayMetrics;
use chaldea_gateway::proxy::{ProxyState, build_proxy_router, serve_proxy_listener};
use chaldea_gateway::store::backup::run_backup;
use chaldea_gateway::store::{GatewayStore, GatewayStoreConfig};
use chaldea_gateway::upstream::UpstreamClients;
use clap::{Parser, Subcommand};
use serde_json::json;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing_subscriber::EnvFilter;

#[derive(Parser)]
#[command(
    name = "chaldea-gateway",
    version,
    about = "Chaldea standalone inference gateway"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Start the inference gateway server.
    Serve {
        /// Inherited pipe file descriptor (> 2) to receive one readiness JSON line once bound.
        #[arg(long)]
        ready_fd: Option<i32>,
        /// Monitor stdin on a dedicated OS thread and shut down gracefully on EOF.
        #[arg(long)]
        lifecycle_stdin: bool,
        /// Optional Unix domain socket path for the admin API instead of loopback TCP `127.0.0.1:0`.
        #[arg(long)]
        admin_unix_socket: Option<PathBuf>,
    },
    /// Create an online, integrity-checked backup snapshot of the gateway SQLite stores.
    Backup {
        /// Gateway data directory containing `gateway.db`.
        #[arg(long)]
        data_dir: PathBuf,
        /// Output directory for the backup snapshot (must not reside inside `--data-dir`).
        #[arg(long)]
        out: PathBuf,
        /// Omit `gateway-logs.db` from the snapshot.
        #[arg(long)]
        no_logs: bool,
    },
}

/// Parse `--ready-fd <FD>` or `--ready-fd=<FD>` directly from `argv` and claim it as an
/// `OwnedFd` via `fcntl(F_GETFD)` BEFORE `tracing_subscriber`, Tokio, or SQLite open any fds.
fn claim_ready_fd_early() -> Result<Option<OwnedFd>, String> {
    let mut args = std::env::args_os().skip(1);
    let mut raw_val: Option<String> = None;

    while let Some(arg) = args.next() {
        if arg == OsStr::new("--ready-fd") {
            let next = args
                .next()
                .ok_or_else(|| "--ready-fd requires a file descriptor number".to_owned())?;
            raw_val = Some(next.to_string_lossy().into_owned());
            break;
        }
        if let Some(s) = arg.to_str()
            && let Some(val) = s.strip_prefix("--ready-fd=")
        {
            raw_val = Some(val.to_owned());
            break;
        }
    }

    let Some(val_str) = raw_val else {
        return Ok(None);
    };
    let fd: RawFd = val_str
        .parse::<RawFd>()
        .map_err(|_| format!("invalid --ready-fd value '{val_str}'"))?;
    if fd <= 2 {
        return Err(format!(
            "--ready-fd must be a file descriptor > 2 (got {fd})"
        ));
    }
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFD) };
    if flags == -1 {
        let err = std::io::Error::last_os_error();
        return Err(format!("--ready-fd {fd} is not an open descriptor: {err}"));
    }
    // SAFETY: `fd` was passed explicitly by the parent supervisor, validated open via
    // `fcntl(F_GETFD)`, and claimed before any subsystem in this process opens descriptors.
    let owned = unsafe { OwnedFd::from_raw_fd(fd) };
    Ok(Some(owned))
}

fn write_ready_payload(
    ready_fd: Option<OwnedFd>,
    admin_url: &str,
    listen_addr: &str,
) -> Result<(), String> {
    let Some(fd) = ready_fd else {
        return Ok(());
    };
    let mut file = File::from(fd);
    let line = format!(
        "{}\n",
        json!({
            "ready": true,
            "admin_url": admin_url,
            "listen_addr": listen_addr,
        })
    );
    file.write_all(line.as_bytes())
        .and_then(|()| file.flush())
        .map_err(|err| format!("failed to write readiness line to --ready-fd: {err}"))?;
    drop(file);
    Ok(())
}

fn spawn_lifecycle_stdin_watcher(shutdown_tx: watch::Sender<bool>) -> Result<(), String> {
    // Deliberately run on a detached OS thread reading blocking `std::io::stdin()`,
    // never `tokio::io::stdin()`, so Tokio runtime shutdown cannot stall and fd 0 is
    // never switched to `O_NONBLOCK`.
    std::thread::Builder::new()
        .name("gateway-lifecycle-stdin".to_owned())
        .spawn(move || {
            let mut stdin = std::io::stdin();
            let mut buf = [0u8; 64];
            loop {
                match stdin.read(&mut buf) {
                    Ok(0) => {
                        tracing::info!(
                            "lifecycle stdin closed (EOF); initiating graceful shutdown"
                        );
                        let _ = shutdown_tx.send(true);
                        break;
                    }
                    Ok(_) => {}
                    Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(err) => {
                        tracing::info!(
                            error = %err,
                            "lifecycle stdin read error; initiating graceful shutdown"
                        );
                        let _ = shutdown_tx.send(true);
                        break;
                    }
                }
            }
        })
        .map(|_| ())
        .map_err(|err| format!("failed to spawn lifecycle-stdin watcher thread: {err}"))
}

async fn run_serve(
    ready_fd: Option<OwnedFd>,
    lifecycle_stdin: bool,
    admin_unix_socket: Option<PathBuf>,
) -> Result<(), String> {
    let config = Arc::new(
        GatewayConfig::from_env().map_err(|err| format!("gateway configuration error: {err}"))?,
    );
    let upstream = Arc::new(
        UpstreamClients::new(&config)
            .map_err(|err| format!("upstream TLS/client initialization failed: {err}"))?,
    );

    let mut store_cfg = GatewayStoreConfig::new(&config.data_dir);
    store_cfg.retention_days = config.request_retention_days;
    store_cfg.usage_retention_days = config.usage_retention_days;
    let store = GatewayStore::open_with_config(store_cfg)
        .map_err(|err| format!("failed to open gateway SQLite store: {err}"))?;

    let bind_target = config.listen_addr_string();
    let proxy_listener = TcpListener::bind(&bind_target)
        .await
        .map_err(|err| format!("failed to bind gateway proxy on {bind_target}: {err}"))?;
    let actual_listen_addr = proxy_listener
        .local_addr()
        .map(|a| a.to_string())
        .unwrap_or(bind_target);

    enum AdminListener {
        Tcp(TcpListener),
        Unix(tokio::net::UnixListener),
    }

    let mut admin_unix_socket_path: Option<PathBuf> = None;
    let (admin_listener, admin_url) = match admin_unix_socket {
        Some(sock_path) => {
            let (listener, url) = bind_admin_unix_socket(&sock_path).map_err(|err| {
                format!(
                    "failed to bind admin unix socket at {}: {err}",
                    sock_path.display()
                )
            })?;
            admin_unix_socket_path = Some(sock_path);
            (AdminListener::Unix(listener), url)
        }
        None => {
            let (listener, url) = bind_loopback_admin_tcp()
                .await
                .map_err(|err| format!("failed to bind loopback admin API: {err}"))?;
            (AdminListener::Tcp(listener), url)
        }
    };

    let started_at = Instant::now();
    let metrics = Arc::new(GatewayMetrics::new());

    let proxy_state = Arc::new(ProxyState::new(
        Arc::clone(&config),
        store.verifier(),
        store.logs().clone(),
        upstream,
        Arc::clone(&metrics),
        started_at,
    ));
    let proxy_router = build_proxy_router(proxy_state);

    let admin_state = Arc::new(AdminApiState {
        admin_token: config.admin_token.clone(),
        listen_addr: actual_listen_addr.clone(),
        model_prefix: config.model_prefix.clone(),
        retention_days: config.request_retention_days,
        usage_retention_days: config.usage_retention_days,
        started_at,
        admin: store.admin().clone(),
        logs: store.logs().clone(),
        read_pool: store.read_pool().clone(),
        metrics: Arc::clone(&metrics),
    });
    let admin_router = build_admin_router(admin_state);

    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    if lifecycle_stdin && let Err(err) = spawn_lifecycle_stdin_watcher(shutdown_tx.clone()) {
        drop(admin_listener);
        if let Some(sock_path) = admin_unix_socket_path {
            let _ = std::fs::remove_file(&sock_path);
        }
        return Err(err);
    }

    let mut sigterm = match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    {
        Ok(sig) => sig,
        Err(err) => {
            drop(admin_listener);
            if let Some(sock_path) = admin_unix_socket_path {
                let _ = std::fs::remove_file(&sock_path);
            }
            return Err(format!("failed to register SIGTERM signal handler: {err}"));
        }
    };

    {
        let sig_tx = shutdown_tx.clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    tracing::info!("received SIGINT; initiating graceful shutdown");
                }
                _ = sigterm.recv() => {
                    tracing::info!("received SIGTERM; initiating graceful shutdown");
                }
            }
            let _ = sig_tx.send(true);
        });
    }

    if let Err(err) = write_ready_payload(ready_fd, &admin_url, &actual_listen_addr) {
        drop(admin_listener);
        if let Some(sock_path) = admin_unix_socket_path {
            let _ = std::fs::remove_file(&sock_path);
        }
        return Err(err);
    }
    tracing::info!(
        listen_addr = %actual_listen_addr,
        admin_url = %admin_url,
        upstream = %config.uplink_inference_url.normalized,
        "chaldea-gateway listening"
    );

    let mut proxy_sd = shutdown_rx.clone();
    let proxy_shutdown = async move {
        let _ = proxy_sd.wait_for(|&v| v).await;
    };

    let mut admin_sd = shutdown_rx.clone();
    let admin_shutdown = async move {
        let _ = admin_sd.wait_for(|&v| v).await;
    };

    let shutdown_grace = Duration::from_secs(config.shutdown_grace_secs);
    let mut admin_task = tokio::spawn(async move {
        match admin_listener {
            AdminListener::Tcp(listener) => {
                let _ = axum::serve(listener, admin_router)
                    .with_graceful_shutdown(admin_shutdown)
                    .await;
            }
            AdminListener::Unix(listener) => {
                let _ = axum::serve(listener, admin_router)
                    .with_graceful_shutdown(admin_shutdown)
                    .await;
            }
        }
    });

    // Drain proxy connections (and abort/drop any lingering connection tasks so every
    // RequestLogFinalizer enqueues its final event) strictly BEFORE `store.shutdown()`.
    let proxy_res = serve_proxy_listener(
        proxy_listener,
        proxy_router,
        config.max_connections,
        Arc::clone(&metrics),
        shutdown_grace,
        proxy_shutdown,
    )
    .await;

    if tokio::time::timeout(Duration::from_secs(2), &mut admin_task)
        .await
        .is_err()
    {
        admin_task.abort();
        let _ = admin_task.await;
    }

    if let Some(sock_path) = admin_unix_socket_path {
        let _ = std::fs::remove_file(&sock_path);
    }

    if let Err(err) = store.shutdown().await {
        tracing::warn!(error = %err, "gateway SQLite store shutdown reported an error");
    }

    proxy_res.map_err(|err| format!("gateway proxy listener error: {err}"))
}

fn main() {
    // 1. Restrict default file/directory creation permissions to owner-only (0600/0700).
    unsafe {
        libc::umask(0o077);
    }

    // 2. Claim `--ready-fd` immediately before tracing, Tokio, or SQLite open any descriptors.
    let early_ready_fd = match claim_ready_fd_early() {
        Ok(fd) => fd,
        Err(err) => {
            eprintln!("chaldea-gateway startup error: {err}");
            std::process::exit(1);
        }
    };

    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .try_init();

    let cli = Cli::parse();
    match cli.command {
        Command::Serve {
            ready_fd: _,
            lifecycle_stdin,
            admin_unix_socket,
        } => {
            let rt = match tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(err) => {
                    eprintln!("failed to start Tokio runtime: {err}");
                    std::process::exit(1);
                }
            };
            if let Err(err) = rt.block_on(run_serve(
                early_ready_fd,
                lifecycle_stdin,
                admin_unix_socket,
            )) {
                eprintln!("chaldea-gateway serve failed: {err}");
                std::process::exit(1);
            }
        }
        Command::Backup {
            data_dir,
            out,
            no_logs,
        } => {
            drop(early_ready_fd);
            match run_backup(&data_dir, &out, !no_logs) {
                Ok(manifest) => match serde_json::to_string_pretty(&manifest) {
                    Ok(json) => println!("{json}"),
                    Err(err) => {
                        eprintln!("failed to format backup manifest: {err}");
                        std::process::exit(1);
                    }
                },
                Err(err) => {
                    eprintln!("backup failed: {err}");
                    std::process::exit(1);
                }
            }
        }
    }
}
