//! `chaldea`: the command line of Uplink, the Chaldea backend.
//!
//! `chaldea uplink` serves an HTTP API over the `flare orbit` CLI on the Orbit controller host.
//! It runs in the foreground like `flare agent`; `--detach` puts it in the background and
//! `chaldea uplink stop` ends it. `chaldea key` manages the API keys clients present.

mod api;
mod audit;
mod backup;
mod bench;
mod catalog;
mod cli;
mod comfy;
mod config;
mod config_tui;
mod control;
mod daemon;
mod flare;
mod flare_update;
mod gateway;
mod http;
mod init;
mod keys;
mod maint;
mod metrics;
mod notify;
mod nvml;
mod observability;
mod openai;
mod orbit;
mod proc_runner;
mod prom;
mod prompt;
mod quiet_hours;
mod self_update;
mod services;
mod settings;
mod ssh;
mod sys;
mod tls;
mod tools;
mod tui;
mod ups;
mod util;
mod workload;

use std::fs;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;

use config::Config;
use keys::Keys;

pub type Failure = Box<dyn std::error::Error + Send + Sync>;

use cli::{
    Cli, Command, ConfigCommand, MAIN_SHUTDOWN_GRACE, OPENAI_SHUTDOWN_GRACE, Uplink, UplinkCommand,
    key, logs_cmd, openai_cmd, service_cmd, status, stop, systemd_uplink_unit_installed, tls_cmd,
};
use daemon::{log_file, pid_file, running_pid, write_pid_file};
#[cfg(test)]
use daemon::{
    parse_pid_file_contents, parse_proc_stat_starttime, proc_matches_chaldea_uplink,
    proc_start_time,
};
use self_update::run_self_update;

fn resolve_log_format(explicit: Option<&str>) -> Result<observability::LogFormat, Failure> {
    if let Some(raw) = explicit {
        return observability::LogFormat::parse(raw).map_err(Into::into);
    }
    if let Ok(env_val) = std::env::var("CHALDEA_LOG_FORMAT")
        && !env_val.trim().is_empty()
    {
        return observability::LogFormat::parse(&env_val).map_err(Into::into);
    }
    Ok(observability::LogFormat::Text)
}

/// Start this executable again without `--detach`, detached from the terminal.
fn detach(config_dir: Option<&Path>, state_dir: &Path, uplink: &Uplink) -> Result<(), Failure> {
    // Validate logging and strict config options up front so bad flags fail fast before spawning.
    let resolved_format = resolve_log_format(uplink.log_format.as_deref())?;
    observability::build_env_filter(uplink.log_level.as_deref())?;
    let cfg_dir_owned = config_dir
        .map(Path::to_path_buf)
        .unwrap_or_else(config::default_directory);
    if uplink.strict_config {
        Config::load_strict(&cfg_dir_owned)?;
    }
    if let Some(pid) = running_pid(state_dir) {
        return Err(format!("uplink is already running (pid {pid})").into());
    }
    config::ensure_private_dir_0700(state_dir)?;
    let log_path = log_file(state_dir);
    let cfg = Config::load(&cfg_dir_owned).unwrap_or_default();
    let retention = cfg.retention.clone();
    let listen = uplink.listen.clone().unwrap_or_else(|| cfg.listen.clone());
    audit::rotate_generations_sync(
        &log_path,
        retention.log_max_bytes,
        retention.log_keep_files,
        0,
    );
    let log = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(&log_path)?;
    let mut command = std::process::Command::new(std::env::current_exe()?);
    if let Some(dir) = config_dir {
        command.arg("--config-dir").arg(dir);
    }
    command.arg("uplink");
    if let Some(listen) = &uplink.listen {
        command.arg("--listen").arg(listen);
    }
    if let Some(flare) = &uplink.flare {
        command.arg("--flare").arg(flare);
    }
    if let Some(cluster) = &uplink.cluster {
        command.arg("--cluster").arg(cluster);
    }
    command.arg("--log-format").arg(resolved_format.as_str());
    if let Some(level) = &uplink.log_level {
        command.arg("--log-level").arg(level);
    }
    if uplink.strict_config {
        command.arg("--strict-config");
    }
    cli::strip_loaded_uplink_env(&mut command, &cli::loaded_uplink_env_keys());
    command
        .env("CHALDEA_UPLINK_DETACHED", "1")
        .stdin(std::process::Stdio::null())
        .stdout(log.try_clone()?)
        .stderr(log);
    // SAFETY: setsid is async-signal-safe; it gives the child its own session so closing the
    // terminal does not end it.
    unsafe {
        command.pre_exec(|| {
            libc::setsid();
            Ok(())
        });
    }
    let mut child = command.spawn()?;
    let child_pid = child.id() as i32;
    let probe_addr = listen
        .strip_prefix("0.0.0.0:")
        .map(|p| format!("127.0.0.1:{p}"))
        .or_else(|| listen.strip_prefix("[::]:").map(|p| format!("[::1]:{p}")))
        .unwrap_or_else(|| listen.clone());
    // Poll PID registration + listening socket up to 10s instead of sleeping a fixed 800ms:
    // fast startups return in ~100–200ms while slow `flare --version` + bind failures are caught.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let mut ready = false;
    while std::time::Instant::now() < deadline {
        if let Some(status) = child.try_wait()? {
            let text = fs::read_to_string(&log_path).unwrap_or_default();
            let tail: Vec<&str> = text.lines().rev().take(5).collect();
            for line in tail.iter().rev() {
                eprintln!("{line}");
            }
            return Err(format!(
                "uplink did not start ({status}); see {}",
                log_path.display()
            )
            .into());
        }
        if running_pid(state_dir) == Some(child_pid) {
            use std::net::ToSocketAddrs;
            let reachable = probe_addr
                .to_socket_addrs()
                .ok()
                .and_then(|mut it| it.next())
                .is_some_and(|sock| {
                    std::net::TcpStream::connect_timeout(&sock, Duration::from_millis(150)).is_ok()
                });
            if reachable {
                ready = true;
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    if !ready {
        let text = fs::read_to_string(&log_path).unwrap_or_default();
        let tail: Vec<&str> = text.lines().rev().take(5).collect();
        for line in tail.iter().rev() {
            eprintln!("{line}");
        }
        return Err(format!(
            "uplink (pid {child_pid}) did not bind {listen} within 10 s; see {} (`chaldea uplink stop` ends it)",
            log_path.display()
        )
        .into());
    }
    eprintln!(
        "uplink runs in the background (pid {}); output in {}; `chaldea uplink stop` ends it",
        child.id(),
        log_path.display()
    );
    Ok(())
}

/// Supervise a long-lived background task: catches panics and unexpected exits, logs them,
/// and restarts with bounded exponential backoff (1s..30s) so no telemetry/watcher loop can
/// die silently. Dropping or aborting the returned handle aborts the active child task.
fn spawn_supervised<F, Fut>(
    name: &'static str,
    self_metrics: Arc<observability::SelfMetrics>,
    mut factory: F,
) -> tokio::task::JoinHandle<()>
where
    F: FnMut() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    struct AbortOnDrop(tokio::task::JoinHandle<()>);
    impl Drop for AbortOnDrop {
        fn drop(&mut self) {
            self.0.abort();
        }
    }
    tokio::spawn(async move {
        let mut backoff = Duration::from_secs(1);
        loop {
            let started = std::time::Instant::now();
            let mut inner = AbortOnDrop(tokio::spawn(factory()));
            let result = (&mut inner.0).await;
            if started.elapsed() >= Duration::from_secs(60) {
                backoff = Duration::from_secs(1);
            }
            match result {
                Ok(()) => {
                    self_metrics.record_supervised_restart(name);
                    tracing::warn!(
                        task = name,
                        outcome = "exited",
                        backoff_secs = backoff.as_secs(),
                        "supervised background task exited unexpectedly; restarting"
                    );
                }
                Err(err) if err.is_cancelled() => break,
                Err(err) => {
                    self_metrics.record_supervised_restart(name);
                    tracing::error!(
                        task = name,
                        outcome = "panicked",
                        error = %err,
                        backoff_secs = backoff.as_secs(),
                        "supervised background task panicked; restarting"
                    );
                }
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(30));
        }
    })
}

async fn shutdown_signal() {
    let mut terminate =
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("SIGTERM");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = terminate.recv() => {}
    }
}

async fn serve(directory: PathBuf, state_dir: PathBuf, uplink: Uplink) -> Result<bool, Failure> {
    let log_format = resolve_log_format(uplink.log_format.as_deref())?;
    observability::init_logging(log_format, uplink.log_level.as_deref())?;

    let report = Config::load_with_report(&directory)?;
    if uplink.strict_config && !report.warnings.is_empty() {
        return Err(format!(
            "{}: {}",
            directory.join("uplink.toml").display(),
            report.warnings.join("; ")
        )
        .into());
    }
    if !report.unknown_fields.is_empty() {
        tracing::warn!(
            unknown_fields = ?report.unknown_fields,
            "unknown field(s) in uplink.toml ignored for forward-compatibility"
        );
    }
    if let Some(ver) = report.config.schema_version
        && ver > config::CURRENT_SCHEMA_VERSION
    {
        tracing::warn!(
            schema_version = ver,
            supported_schema_version = config::CURRENT_SCHEMA_VERSION,
            "uplink.toml declares a newer schema_version than this Uplink supports"
        );
    }
    let config_warnings = report.warnings;
    let mut config = report.config;
    if let Some(listen) = uplink.listen {
        config.listen = listen;
    }
    if let Some(flare) = uplink.flare {
        config.flare = flare;
    }
    if uplink.cluster.is_some() {
        config.cluster = uplink.cluster;
    }
    let keys = Keys::open(&directory)?;
    if keys.entries().is_empty() {
        return Err(format!(
            "no API key in {}; create one with `chaldea key new` before serving",
            keys.path().display()
        )
        .into());
    }
    if !keys.has_active_key() {
        tracing::warn!(
            keys_path = %keys.path().display(),
            "all API keys are expired; create a new key with `chaldea key new <name>` or reactivate one with `chaldea key expire <name> --no-expiry`"
        );
    }
    if let Some(pid) = running_pid(&state_dir)
        && pid != std::process::id() as i32
    {
        return Err(format!("uplink is already running (pid {pid})").into());
    }
    let orbit_config = config.effective_orbit_config().map(Path::to_path_buf);
    let wire = orbit::OrbitWire {
        orbit_config: orbit_config.clone(),
        controller_key: config.orbit_key.clone(),
        cluster: config.cluster.clone(),
        protocol_version: config.orbit_protocol_version,
    };
    let flare = flare::Flare {
        program: config.flare.clone(),
        cluster: config.cluster.clone(),
        environment: Vec::new(),
        backend: config.orbit_backend,
        wire: Some(wire),
    };
    let version = flare.version().await;
    if version.is_none() {
        tracing::warn!(
            program = %flare.program.display(),
            "flare --version did not run; set flare in uplink.toml or pass --flare"
        );
    }
    let tls_acceptor = config.tls.as_ref().map(tls::load_acceptor).transpose()?;
    let listener = tokio::net::TcpListener::bind(&config.listen)
        .await
        .map_err(|error| format!("cannot listen on {}: {error}", config.listen))?;
    let address = listener.local_addr()?;
    if tls_acceptor.is_none() && !address.ip().is_loopback() {
        tracing::warn!(
            listen = %address,
            "listening beyond loopback without TLS; configure [tls] (see `chaldea tls init`) or keep on a trusted network"
        );
    }
    config::ensure_private_dir_0700(&state_dir)?;
    write_pid_file(&state_dir)?;

    let self_metrics = Arc::new(observability::SelfMetrics::default());
    let store = Arc::new(metrics::Store::new());
    let mut supervised_tasks: Vec<tokio::task::JoinHandle<()>> = Vec::new();
    {
        let flare = flare.clone();
        let store = store.clone();
        supervised_tasks.push(spawn_supervised(
            "metrics",
            self_metrics.clone(),
            move || metrics::supervise(flare.clone(), store.clone()),
        ));
    }
    {
        let flare = flare.clone();
        let store = store.clone();
        let prom_url = config.flare_metrics_url.clone();
        let orbit_cfg = orbit_config.clone();
        supervised_tasks.push(spawn_supervised("prom", self_metrics.clone(), move || {
            prom::supervise(
                flare.clone(),
                store.clone(),
                prom_url.clone(),
                orbit_cfg.clone(),
            )
        }));
    }
    let local_stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let local_sampler = metrics::spawn_local_sampler(store.clone(), local_stop.clone());
    if config.ssh.enabled {
        let mut ssh_cfg = config.ssh.clone();
        ssh_cfg.orbit_config = orbit_config.clone();
        let store = store.clone();
        supervised_tasks.push(spawn_supervised("ssh", self_metrics.clone(), move || {
            ssh::supervise(ssh_cfg.clone(), store.clone())
        }));
    }
    let has_legacy_comfy = config.comfy.is_some();
    // Legacy `[comfy]` is synthesized into `ServiceRegistry` (`id = "comfy"`) and polled by
    // `services::supervise`, which also mirrors its status into `Store::comfy()` — avoiding a
    // second parallel 2 s HTTP poller.
    let is_detached = std::env::var_os("CHALDEA_UPLINK_DETACHED").is_some();
    let restart_requested = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut app_builder = api::App::new(
        config,
        flare,
        store.clone(),
        keys,
        version,
        state_dir.clone(),
    )
    .with_self_metrics(self_metrics.clone())
    .with_config_warnings(config_warnings);
    let detached_restart_rx = if is_detached {
        let (tx, rx) = tokio::sync::oneshot::channel();
        app_builder = app_builder.with_detached_restart(tx);
        Some(rx)
    } else {
        None
    };
    let app = Arc::new(app_builder);
    maint::resume_pending_verification(app.clone());
    {
        let services = app.services.clone();
        let orbit_cfg = orbit_config.clone();
        let store = store.clone();
        supervised_tasks.push(spawn_supervised(
            "services",
            self_metrics.clone(),
            move || {
                services::supervise(
                    services.clone(),
                    orbit_cfg.clone(),
                    store.clone(),
                    has_legacy_comfy,
                )
            },
        ));
    }
    {
        let app_c = app.clone();
        supervised_tasks.push(spawn_supervised(
            "exit_watcher",
            self_metrics.clone(),
            move || control::run_exit_watcher(app_c.clone()),
        ));
    }
    {
        let app_q = app.clone();
        supervised_tasks.push(spawn_supervised(
            "quiet_hours",
            self_metrics.clone(),
            move || quiet_hours::supervise(app_q.clone()),
        ));
    }
    if app.config.ups.enabled {
        let app_u = app.clone();
        supervised_tasks.push(spawn_supervised("ups", self_metrics.clone(), move || {
            ups::supervise(app_u.clone())
        }));
    }
    for warn in gateway::validate_hooks(&app.config.gateway_hooks) {
        tracing::warn!(warning = %warn, "gateway hook validation warning");
    }
    if app.config.gateway_hooks.iter().any(|h| h.enabled) {
        let app_g = app.clone();
        supervised_tasks.push(spawn_supervised(
            "gateway_watcher",
            self_metrics.clone(),
            move || gateway::run_watcher(app_g.clone()),
        ));
    }
    // Always supervise the idle watchdog so a live `idle_unload_minutes` runtime override can
    // enable idle auto-unload without restarting Uplink. Ticks are cheap no-ops when disabled.
    let app_h = app.clone();
    supervised_tasks.push(spawn_supervised(
        "openai_hotswap_idle",
        self_metrics.clone(),
        move || openai::run_idle_return_watchdog(app_h.clone()),
    ));
    let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
    let shutdown_tx = Arc::new(shutdown_tx);
    let signal_tx = shutdown_tx.clone();
    let signal_task = tokio::spawn(async move {
        shutdown_signal().await;
        let _ = signal_tx.send(true);
    });
    let restart_task = detached_restart_rx.map(|rx| {
        let tx = shutdown_tx.clone();
        let flag = restart_requested.clone();
        tokio::spawn(async move {
            if rx.await.is_ok() {
                flag.store(true, std::sync::atomic::Ordering::SeqCst);
                let _ = tx.send(true);
            }
        })
    });
    let mut graceful_rx = shutdown_rx.clone();
    let openai_server = if app.config.openai.enabled {
        let openai_listen = app.config.openai.listen.clone();
        let openai_listener = tokio::net::TcpListener::bind(&openai_listen)
            .await
            .map_err(|error| format!("cannot listen on OpenAI router {openai_listen}: {error}"))?;
        let openai_addr = openai_listener
            .local_addr()
            .map(|a| a.to_string())
            .unwrap_or_else(|_| openai_listen.clone());
        let key_count = openai::configured_key_count(&app.config.openai);
        let auth_mode = if app.config.openai.require_auth {
            format!("bearer ({key_count} key(s))")
        } else {
            "open".to_owned()
        };
        tracing::info!(
            listen = %openai_addr,
            auth = %auth_mode,
            "serving OpenAI router"
        );
        if app.config.openai.require_auth && key_count == 0 {
            tracing::warn!(
                "openai.require_auth is true but 0 API keys are configured (set api_keys or api_key_env); all /v1/* requests will return 503"
            );
        }
        let openai_router = openai::router(app.clone());
        let mut openai_shutdown_rx = shutdown_rx.clone();
        Some(tokio::spawn(async move {
            let _ = axum::serve(
                openai_listener,
                openai_router.into_make_service_with_connect_info::<std::net::SocketAddr>(),
            )
            .with_graceful_shutdown(async move {
                let _ = openai_shutdown_rx.wait_for(|&stopped| stopped).await;
            })
            .await;
        }))
    } else {
        None
    };
    let app_shutdown = app.clone();
    let router = api::router(app);
    let serve_result: Result<(), Failure> = if let Some(acceptor) = tls_acceptor {
        tracing::info!(
            listen = %address,
            scheme = "https",
            tls = true,
            log_format = log_format.as_str(),
            "uplink serving API"
        );
        match tls::TlsListener::new_with_shutdown(listener, acceptor, Some(shutdown_tx.clone())) {
            Ok(tls_listener) => {
                let server = axum::serve(tls_listener, router).with_graceful_shutdown(async move {
                    let _ = graceful_rx.wait_for(|&stopped| stopped).await;
                });
                tokio::select! {
                    result = server => result.map_err(Into::into),
                    _ = async {
                        let _ = shutdown_rx.wait_for(|&stopped| stopped).await;
                        tokio::time::sleep(MAIN_SHUTDOWN_GRACE).await;
                    } => Ok(()),
                }
            }
            Err(err) => Err(err.into()),
        }
    } else {
        tracing::info!(
            listen = %address,
            scheme = "http",
            tls = false,
            log_format = log_format.as_str(),
            "uplink serving API"
        );
        let server = axum::serve(listener, router).with_graceful_shutdown(async move {
            let _ = graceful_rx.wait_for(|&stopped| stopped).await;
        });
        tokio::select! {
            result = server => result.map_err(Into::into),
            // Open event streams would hold a graceful shutdown open; bound by MAIN_SHUTDOWN_GRACE.
            _ = async {
                let _ = shutdown_rx.wait_for(|&stopped| stopped).await;
                tokio::time::sleep(MAIN_SHUTDOWN_GRACE).await;
            } => Ok(()),
        }
    };
    let _ = shutdown_tx.send(true);
    signal_task.abort();
    if let Some(task) = restart_task {
        task.abort();
    }
    // Drain OpenAI streaming responses AND give any in-flight control operation a short window
    // to settle concurrently within OPENAI_SHUTDOWN_GRACE (strictly below STOP_CLI_PATIENCE).
    let op_drain = async {
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while app_shutdown.control.running().is_some() && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let openai_drain = async {
        if let Some(mut task) = openai_server
            && tokio::time::timeout(OPENAI_SHUTDOWN_GRACE, &mut task)
                .await
                .is_err()
        {
            task.abort();
        }
    };
    tokio::join!(op_drain, openai_drain);
    app_shutdown.control.mark_shutdown_interrupted();
    app_shutdown.maint.mark_shutdown_interrupted();
    app_shutdown.flare_update.mark_shutdown_interrupted();
    app_shutdown.catalog.mark_shutdown_interrupted();
    for task in supervised_tasks {
        task.abort();
    }
    local_stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let _ = local_sampler.join();
    let _ = fs::remove_file(pid_file(&state_dir));
    tracing::info!("uplink stopped");
    serve_result?;
    Ok(restart_requested.load(std::sync::atomic::Ordering::SeqCst))
}

fn restart_uplink(
    explicit_config_dir: Option<&Path>,
    directory: &Path,
    state_dir: &Path,
) -> Result<ExitCode, Failure> {
    if explicit_config_dir.is_none() && systemd_uplink_unit_installed() {
        let _ = std::process::Command::new("systemctl")
            .args(["--user", "daemon-reload"])
            .status();
        println!("Restarting chaldea-uplink.service...");
        let rs = std::process::Command::new("systemctl")
            .args(["--user", "restart", "chaldea-uplink.service"])
            .status()
            .map_err(|e| format!("failed to run systemctl: {e}"))?;
        if !rs.success() {
            return Err("systemctl --user restart chaldea-uplink.service failed".into());
        }
        std::thread::sleep(Duration::from_millis(600));
        return status(directory, state_dir);
    }
    if running_pid(state_dir).is_some() {
        stop(state_dir)?;
    }
    let detached = Uplink {
        command: None,
        listen: None,
        flare: None,
        cluster: None,
        detach: true,
        log_format: None,
        log_level: None,
        strict_config: false,
    };
    detach(explicit_config_dir, state_dir, &detached)?;
    status(directory, state_dir)
}

fn run(cli: Cli) -> Result<ExitCode, Failure> {
    let state_dir = config::state_directory_for(cli.config_dir.as_deref());
    let directory = cli
        .config_dir
        .clone()
        .unwrap_or_else(config::default_directory);
    match cli.command {
        Command::Key { command } => {
            key(&directory, command)?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Openai { command } => {
            openai_cmd(&directory, command)?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Restart => restart_uplink(cli.config_dir.as_deref(), &directory, &state_dir),
        Command::Logs(ref args) => logs_cmd(cli.config_dir.as_deref(), &state_dir, args),
        Command::Tls { command } => {
            tls_cmd(&directory, command)?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Service { command } => {
            service_cmd(&directory, &state_dir, command)?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Init(args) => {
            init::run_init(
                &directory,
                init::InitOptions {
                    yes: args.yes,
                    force: args.force,
                    tls: args.tls,
                    install_systemd: args.install_systemd,
                    install_purge: args.install_purge,
                    install_spark_update: args.install_spark_update,
                    install_comfy: args.install_comfy,
                    comfy_nodes: args.comfy_nodes,
                    notify_url: args.notify_url,
                    listen: args.listen,
                    cluster: args.cluster,
                    topology: args.topology,
                    models_dir: args.models_dir,
                    cores_dir: args.cores_dir,
                    public_host: args.public_host,
                },
            )?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Config { command } => {
            match command {
                None => config_tui::run_interactive(&directory)?,
                Some(ConfigCommand::Show) => config_tui::run_show(&directory)?,
                Some(ConfigCommand::Path) => config_tui::run_path(&directory)?,
                Some(ConfigCommand::Set { key, value }) => {
                    config_tui::run_set(&directory, &key, &value)?;
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Doctor(args) => {
            let ok = init::run_doctor(
                &directory,
                &state_dir,
                args.json,
                args.fix,
                args.fabric.as_deref(),
                args.test_notify,
            )?;
            Ok(if ok {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            })
        }
        Command::Uninstall { purge_config, yes } => {
            init::run_uninstall(
                &directory,
                &state_dir,
                init::UninstallOptions { purge_config, yes },
            )?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Update(args) => {
            run_self_update(&directory, args)?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Backup(args) => {
            let report = backup::run_backup(
                &directory,
                &state_dir,
                backup::BackupOptions {
                    output: args.output,
                    include_history: args.include_history,
                    force: args.force,
                },
            )?;
            for w in &report.warnings {
                eprintln!("warning: {w}");
            }
            println!(
                "Backup written (mode 0600): {}",
                report.output_path.display()
            );
            println!(
                "  files: {} ({} bytes raw, {} bytes compressed, history={})",
                report.file_count,
                report.total_bytes,
                report.compressed_bytes,
                report.include_history
            );
            Ok(ExitCode::SUCCESS)
        }
        Command::Restore(args) => {
            let pid = running_pid(&state_dir);
            let archive_display = args.archive.display().to_string();
            let report = backup::run_restore(
                &directory,
                &state_dir,
                pid,
                backup::RestoreOptions {
                    archive: args.archive,
                    force: args.force,
                    dry_run: args.dry_run,
                },
            )?;
            if report.dry_run {
                println!(
                    "Dry-run verified: {} ({} v{}, created_at={}, host={}, {} files)",
                    archive_display,
                    report.manifest.format,
                    report.manifest.version,
                    report.manifest.created_at,
                    report.manifest.hostname,
                    report.restored_files.len()
                );
                for f in &report.restored_files {
                    println!("  + {f}");
                }
                if !report.existing_conflicts.is_empty() {
                    println!(
                        "  would overwrite {} existing file(s) (pass --force to apply; .bak snapshot created automatically):",
                        report.existing_conflicts.len()
                    );
                    for f in &report.existing_conflicts {
                        println!("    ! {f}");
                    }
                }
                if let Some(p) = report.uplink_running_pid {
                    println!(
                        "  note: chaldea uplink is currently running (pid {p}); stop it first or pass --force"
                    );
                }
            } else {
                println!(
                    "Restored {} file(s) from {} ({} backup, created_at={}, host={})",
                    report.restored_files.len(),
                    archive_display,
                    report.manifest.format,
                    report.manifest.created_at,
                    report.manifest.hostname
                );
                if let Some(bak) = &report.backup_dir {
                    println!("  previous files backed up to: {}", bak.display());
                }
                if let Some(p) = report.uplink_running_pid {
                    println!(
                        "  note: chaldea uplink is running (pid {p}); restart it so restored config/keys take effect"
                    );
                }
                println!("  next: run `chaldea doctor` to verify cluster readiness.");
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Top(top) => {
            tui::run(
                &directory,
                tui::TopOptions {
                    url: top.url,
                    key: top.key,
                    ca_cert: top.ca_cert,
                    theme: top.theme,
                    caps: top.caps,
                    once: top.once,
                    demo: top.demo,
                    list_themes: top.themes,
                    cols: top.cols,
                    rows: top.rows,
                },
            )?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Uplink(uplink) => match uplink.command {
            Some(UplinkCommand::Stop) => {
                stop(&state_dir)?;
                Ok(ExitCode::SUCCESS)
            }
            Some(UplinkCommand::Status) => status(&directory, &state_dir),
            Some(UplinkCommand::Restart) => {
                restart_uplink(cli.config_dir.as_deref(), &directory, &state_dir)
            }
            Some(UplinkCommand::Logs(ref args)) => {
                logs_cmd(cli.config_dir.as_deref(), &state_dir, args)
            }
            None if uplink.detach => {
                detach(cli.config_dir.as_deref(), &state_dir, &uplink)?;
                Ok(ExitCode::SUCCESS)
            }
            None => {
                // Load `<config-dir>/uplink.env` while still single-threaded, before spawning
                // Tokio worker threads, so non-systemd and `--config-dir` launches see the same
                // secrets as systemd's `EnvironmentFile=`.
                cli::load_uplink_env_into_process(&directory);
                let uplink_for_restart = uplink.clone();
                let should_restart = {
                    let rt = tokio::runtime::Builder::new_multi_thread()
                        .worker_threads(2)
                        .enable_all()
                        .build()?;
                    rt.block_on(serve(directory, state_dir.clone(), uplink))?
                };
                if should_restart {
                    detach(cli.config_dir.as_deref(), &state_dir, &uplink_for_restart)?;
                }
                Ok(ExitCode::SUCCESS)
            }
        },
    }
}

fn main() -> ExitCode {
    match run(Cli::parse()) {
        Ok(code) => code,
        Err(error) => {
            eprintln!("Error: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_file_rotates_once_it_reaches_the_cap() {
        let dir = std::env::temp_dir().join(format!("chaldea-logrot-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("uplink.log");
        let rotated = dir.join("uplink.log.1");

        fs::write(&path, "small").unwrap();
        audit::rotate_generations_sync(&path, 100, 3, 0);
        assert!(path.exists() && !rotated.exists());

        fs::write(&path, vec![b'x'; 128]).unwrap();
        audit::rotate_generations_sync(&path, 100, 3, 0);
        assert!(!path.exists() && rotated.exists());
        assert_eq!(fs::metadata(&rotated).unwrap().len(), 128);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn pid_file_parses_starttime_and_rejects_mismatched_start_time() {
        let fake_stat =
            "1234 (chaldea (v1)) S 1 1234 1234 0 -1 4194304 1 0 0 0 1 1 0 0 20 0 4 0 987654321 0 0";
        assert_eq!(parse_proc_stat_starttime(fake_stat), Some(987_654_321));
        assert_eq!(
            parse_pid_file_contents("42 987654321\n"),
            Some((42, Some(987_654_321)))
        );
        assert_eq!(parse_pid_file_contents("42\n"), Some((42, None)));
        // Current test process has a real /proc/<pid>/stat starttime; passing a bogus starttime
        // must fail verification (prevents PID reuse collisions, CR-7).
        let me = std::process::id() as i32;
        assert!(proc_start_time(me).is_some());
        assert!(!proc_matches_chaldea_uplink(me, Some(u64::MAX)));
    }

    #[tokio::test]
    async fn supervised_task_restarts_after_panic() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let runs = Arc::new(AtomicUsize::new(0));
        let self_metrics = Arc::new(observability::SelfMetrics::default());
        let r = runs.clone();
        let sup = spawn_supervised("panic-test", self_metrics.clone(), move || {
            let r = r.clone();
            async move {
                let n = r.fetch_add(1, Ordering::SeqCst);
                if n == 0 {
                    panic!("simulated background panic");
                }
                std::future::pending::<()>().await;
            }
        });
        let deadline = std::time::Instant::now() + Duration::from_secs(3);
        while runs.load(Ordering::SeqCst) < 2 && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            runs.load(Ordering::SeqCst) >= 2,
            "supervisor must restart panicked task"
        );
        let snap = self_metrics.snapshot(observability::LiveSelfMetrics::default());
        assert_eq!(snap.supervised_restarts.get("panic-test").copied(), Some(1));
        sup.abort();
    }
}
