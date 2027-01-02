//! Cluster topology, saved/running group lifecycle, ping, logs, and operation routes.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::keys::KeyScope;

use axum::extract::{Extension, Path, Query, State};
use axum::http::StatusCode;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use futures_util::{Stream, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::control::{self, LaunchResult, OrbitRunSpec, SleepLevel, StopDrain};

use super::services::spawn_child_logs_sse;
use super::{
    ApiError, App, Json, KeyName, StopOptions, SwitchRequest, accepted, body, required_body,
    sse_job_stream,
};

/// `url` with its host replaced: `http://spark-0:7777/v1` and `192.0.2.11` give
/// `http://192.0.2.11:7777/v1`. IPv6 hosts are bracketed automatically.
pub(super) fn with_host(url: &str, host: &str) -> String {
    let Some((scheme, rest)) = url.split_once("://") else {
        return url.to_owned();
    };
    let (authority, suffix) = match rest.find(['/', '?', '#']) {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };
    let port = if let Some(after_bracket) = authority.strip_prefix('[') {
        after_bracket
            .split_once("]:")
            .map(|(_, p)| p)
            .filter(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
    } else {
        authority
            .rsplit_once(':')
            .map(|(_, p)| p)
            .filter(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
    };
    let formatted_host = if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]")
    } else {
        host.to_owned()
    };
    match port {
        Some(port) => format!("{scheme}://{formatted_host}:{port}{suffix}"),
        None => format!("{scheme}://{formatted_host}{suffix}"),
    }
}

/// Nodes with their memory, GPUs and the groups holding them, from the metrics stream; the
/// free space of each node's core cache from `flare orbit status`.
pub(super) async fn cluster(State(app): State<Arc<App>>) -> Json {
    let live = app.store.live();
    let (status, warning) = match app.status().await {
        Ok(status) => (Some(status), None),
        Err(error) => (None, Some(error.0)),
    };
    let nodes: Vec<Value> = live["nodes"]
        .as_object()
        .into_iter()
        .flatten()
        .map(|(name, node)| {
            let mut node = node.clone();
            node["name"] = name.clone().into();
            node["disk_free"] = status
                .as_ref()
                .and_then(|status| status.nodes.iter().find(|node| &node.name == name))
                .and_then(|node| node.free_bytes)
                .into();
            node
        })
        .collect();
    let mut out = json!({
        "cluster": live["cluster"],
        "at": live["at"],
        "nodes": nodes,
        "warning": warning,
        "metrics_stream": app.store.stream(),
    });
    if let Some(comfy) = app.store.comfy() {
        out["comfy"] = json!(comfy);
    }
    let services_list = app.services.all_statuses();
    if !services_list.is_empty() {
        out["services"] = json!(services_list);
    }
    Json(out)
}

/// Resolve a saved/running group's externally reachable serving URL.
///
/// Only substitutes `[uplink].public_host` when the group's rank-0 node IS the local controller;
/// when rank-0 is a peer node (e.g. a TP2 group on `spark-2,spark-3`), preserves that peer's
/// address from `orbit.toml` (falling back to the peer hostname) so clients do not get pointed at
/// the wrong host.
pub(super) fn resolve_group_display_url(
    app: &App,
    raw_url: &str,
    rank0_node: Option<&str>,
    controller_node: Option<&str>,
    orbit_addrs: &std::collections::HashMap<String, String>,
) -> String {
    let local_host = crate::sys::hostname_short();
    let url_host = crate::prom::parse_http_url(raw_url).map(|(h, _)| h);
    let rank0 = rank0_node.or(url_host.as_deref());
    let matches_name = |a: &str, b: &str| {
        a.eq_ignore_ascii_case(b)
            || a.split('.')
                .next()
                .zip(b.split('.').next())
                .is_some_and(|(x, y)| !x.is_empty() && x.eq_ignore_ascii_case(y))
    };
    let is_controller = rank0.is_none_or(|n| {
        n == "127.0.0.1"
            || n == "localhost"
            || matches_name(n, &local_host)
            || controller_node.is_some_and(|c| matches_name(n, c))
    });
    if is_controller {
        if let Some(pub_host) = &app.config.public_host {
            return with_host(raw_url, pub_host);
        }
        return raw_url.to_owned();
    }
    if let Some(peer) = rank0
        && let Some(ip) = orbit_addrs.get(peer)
    {
        return with_host(raw_url, ip);
    }
    raw_url.to_owned()
}

fn infer_controller_node<'a>(app: &'a App, ls: &'a crate::flare::Ls) -> Option<&'a str> {
    let local_host = crate::sys::hostname_short();
    if let Some(n) = ls.nodes.iter().find(|n| {
        n.name.eq_ignore_ascii_case(&local_host)
            || n.name
                .split('.')
                .next()
                .is_some_and(|s| s.eq_ignore_ascii_case(local_host.split('.').next().unwrap_or("")))
    }) {
        return Some(n.name.as_str());
    }
    if let Some(first) = app.config.topology.nodes.first() {
        return Some(first.as_str());
    }
    ls.nodes.first().map(|n| n.name.as_str())
}

/// Reconstruct saved `flare orbit run ...` commands per group name by reading `orbit.toml`
/// read-only (for operator inspection in `chaldea top [i]` and Aurora).
fn load_saved_group_commands(
    orbit_config: Option<&std::path::Path>,
    flare_program: &std::path::Path,
) -> std::collections::BTreeMap<String, String> {
    let mut out = std::collections::BTreeMap::new();
    let path = match orbit_config {
        Some(p) => p.to_path_buf(),
        None => {
            let Some(home) = std::env::var_os("HOME") else {
                return out;
            };
            std::path::PathBuf::from(home).join(".config/flare/orbit.toml")
        }
    };
    let Ok(raw) = std::fs::read_to_string(&path) else {
        return out;
    };
    let Ok(doc) = raw.parse::<toml::Table>() else {
        return out;
    };
    let Some(groups) = doc.get("group").and_then(toml::Value::as_array) else {
        return out;
    };
    for g in groups {
        let Some(tbl) = g.as_table() else { continue };
        let Some(name) = tbl.get("name").and_then(toml::Value::as_str) else {
            continue;
        };
        let core = tbl
            .get("core")
            .or_else(|| tbl.get("package"))
            .and_then(toml::Value::as_str)
            .unwrap_or("");
        let mut parts: Vec<String> = vec![
            flare_program.display().to_string(),
            "orbit".into(),
            "run".into(),
        ];
        if !core.is_empty() {
            parts.push(core.to_owned());
        }
        if let Some(nodes) = tbl.get("nodes").and_then(toml::Value::as_array) {
            let ns: Vec<&str> = nodes.iter().filter_map(toml::Value::as_str).collect();
            if !ns.is_empty() {
                parts.push("--nodes".into());
                parts.push(ns.join(","));
            }
        }
        parts.push("--name".into());
        parts.push(name.to_owned());
        parts.push("--persistent".into());
        for key in ["serving", "rank_zero"] {
            if let Some(arr) = tbl.get(key).and_then(toml::Value::as_array) {
                for item in arr.iter().filter_map(toml::Value::as_str) {
                    parts.push(item.to_owned());
                }
            }
        }
        if let Some(pks) = tbl.get("publisher_keys").and_then(toml::Value::as_array) {
            for pk in pks.iter().filter_map(toml::Value::as_str) {
                parts.push("--publisher-keys".into());
                parts.push(pk.to_owned());
            }
        }
        out.insert(name.to_owned(), crate::util::shell_join(&parts));
    }
    out
}

/// Saved groups with their state, and the retained runs that are no longer running.
pub(super) async fn groups(State(app): State<Arc<App>>) -> Result<Json, ApiError> {
    let ls = app.ls().await?;
    let orbit_addrs = crate::ssh::load_orbit_addresses(app.config.effective_orbit_config());
    let saved_cmds =
        load_saved_group_commands(app.config.effective_orbit_config(), &app.flare.program);
    let controller_node = infer_controller_node(&app, &ls);
    let live = app.store.live();
    let url = |raw: &Option<String>, rank0: Option<&str>| {
        raw.as_deref()
            .map(|u| resolve_group_display_url(&app, u, rank0, controller_node, &orbit_addrs))
    };
    // The running launch of a group name: its identifier and its ranks' nodes.
    let launch = |name: &str| {
        type LaunchRank<'a> = (u32, &'a str, &'a str, u64, bool, Option<u8>);
        let mut ranks: Vec<LaunchRank<'_>> = ls
            .nodes
            .iter()
            .flat_map(|node| {
                node.groups
                    .iter()
                    .filter(|run| run.running && run.name == name)
                    .map(|run| {
                        (
                            run.rank,
                            node.name.as_str(),
                            run.id.as_str(),
                            run.uptime_seconds,
                            run.sleeping,
                            run.sleep_level,
                        )
                    })
            })
            .collect();
        ranks.sort();
        ranks.first().map(|&(_, _, id, uptime, _, _)| {
            let sleeping = ranks.iter().filter(|rank| rank.2 == id).any(|rank| rank.4);
            let sleep_level = ranks
                .iter()
                .filter(|rank| rank.2 == id)
                .find(|rank| rank.0 == 0)
                .and_then(|rank| rank.5)
                .or_else(|| {
                    ranks
                        .iter()
                        .filter(|rank| rank.2 == id)
                        .find_map(|rank| rank.5)
                });
            json!({
                "id": id,
                "uptime_seconds": uptime,
                "serving": app.store.serving(name, id),
                "sleeping": sleeping,
                "sleep_level": sleep_level,
                // Requests in progress and queued: what a stop would interrupt.
                "active": app.store.activity(name).map(|(active, _)| active),
                "pending": app.store.activity(name).map(|(_, pending)| pending),
                "ranks": ranks
                    .iter()
                    .filter(|rank| rank.2 == id)
                                    .map(|(rank, node, _, _, _, _)| {
                                        json!({"node": node, "rank": rank})
                                    })
                    .collect::<Vec<_>>(),
            })
        })
    };
    let mut groups: Vec<Value> = ls
        .saved
        .iter()
        .map(|saved| {
            let l = launch(&saved.name);
            let rank0 = l
                .as_ref()
                .and_then(|v| v["ranks"].as_array())
                .and_then(|arr| arr.first())
                .and_then(|r| r["node"].as_str())
                .or_else(|| saved.nodes.first().map(String::as_str));
            let model = saved.model.clone().or_else(|| {
                live["groups"][&saved.name]["model"]
                    .as_str()
                    .map(str::to_owned)
            });
            json!({
                "name": saved.name,
                "saved": true,
                "state": saved.state,
                "model": model,
                "url": url(&saved.url, rank0),
                "core": saved.core,
                "nodes": saved.nodes,
                "command": saved_cmds.get(&saved.name),
                "launch": l,
            })
        })
        .collect();
    // Groups started without a saved definition can be seen and stopped, not started.
    let mut unsaved: Vec<&str> = ls
        .nodes
        .iter()
        .flat_map(|node| &node.groups)
        .filter(|run| run.running && !ls.saved.iter().any(|saved| saved.name == run.name))
        .map(|run| run.name.as_str())
        .collect();
    unsaved.sort_unstable();
    unsaved.dedup();
    for name in unsaved {
        groups.push(json!({
            "name": name, "saved": false, "state": "running", "model": null, "url": null,
            "core": null, "nodes": [], "launch": launch(name),
        }));
    }
    let retained: Vec<Value> = ls
        .nodes
        .iter()
        .flat_map(|node| {
            node.groups.iter().filter(|run| !run.running).map(|run| {
                json!({
                    "id": run.id, "name": run.name, "node": node.name, "rank": run.rank,
                    "exit": run.exit, "model": run.model,
                })
            })
        })
        .collect();
    let unreachable: Vec<Value> = ls
        .nodes
        .iter()
        .filter(|node| !node.reachable)
        .map(|node| json!({"node": node.name, "error": node.error}))
        .collect();
    Ok(Json(json!({
        "cluster": ls.cluster,
        "groups": groups,
        "retained": retained,
        "unreachable": unreachable,
        "operation": app.control.snapshot(),
        "last_crash": app.store.last_crash(),
    })))
}

/// Dismiss any recorded `last_crash` banner across clients.
pub(super) async fn dismiss_crash(State(app): State<Arc<App>>) -> Json {
    let cleared = app.store.clear_crash(None);
    Json(json!({ "cleared": cleared }))
}

/// The operation in progress, or the last one; null before the first.
pub(super) async fn operation(State(app): State<Arc<App>>) -> Json {
    Json(json!({"operation": app.control.snapshot()}))
}

/// Server-sent `state` and `line` events for active/recent control operations.
pub(super) async fn stream_operation(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    Extension(scope): Extension<KeyScope>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let rx = app.control.subscribe();
    sse_job_stream(
        &app,
        &key,
        scope,
        app.control.snapshot(),
        rx,
        control::operation_event_to_json,
    )
}

/// Request cancellation of the operation currently in progress.
pub(super) async fn cancel_operation(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
) -> Response {
    match app.control.cancel(&key) {
        Ok(operation) => {
            (StatusCode::ACCEPTED, Json(json!({"operation": operation}))).into_response()
        }
        Err(error) => ApiError(StatusCode::CONFLICT, error).into_response(),
    }
}

pub(super) async fn purge_cluster(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
) -> Response {
    accepted(control::purge_cluster(&app, &key).await)
}

pub(super) async fn start_group(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    Path(name): Path<String>,
) -> Response {
    accepted(control::start(&app, &name, &key).await)
}

pub(super) async fn stop_group(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    Path(name): Path<String>,
    bytes: axum::body::Bytes,
) -> Response {
    match body::<StopOptions>(&bytes) {
        Ok(options) => accepted(control::stop(&app, &name, &key, options.to_drain()).await),
        Err(error) => error.into_response(),
    }
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct SleepOptions {
    level: Option<SleepLevel>,
    timeout_seconds: Option<u64>,
}

/// Put a running group to sleep (`202` operation).
pub(super) async fn sleep_group(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    Path(name): Path<String>,
    bytes: axum::body::Bytes,
) -> Response {
    match body::<SleepOptions>(&bytes) {
        Ok(options) => accepted(
            control::sleep(
                &app,
                &name,
                &key,
                options.level.unwrap_or_default(),
                options.timeout_seconds,
            )
            .await,
        ),
        Err(error) => error.into_response(),
    }
}

/// Wake a sleeping group (`202` operation).
pub(super) async fn wake_group(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    Path(name): Path<String>,
) -> Response {
    accepted(control::wake(&app, &name, &key).await)
}

pub(super) async fn switch_group(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Response {
    match serde_json::from_slice::<SwitchRequest>(&bytes) {
        Ok(request) => accepted(
            control::switch(
                &app,
                &request.to,
                &key,
                StopDrain {
                    force: request.force,
                    drain: request.drain,
                    drain_timeout_seconds: request.drain_timeout_seconds,
                },
            )
            .await,
        ),
        Err(error) => ApiError(
            StatusCode::BAD_REQUEST,
            format!("expected {{\"to\": \"GROUP\"}}: {error}"),
        )
        .into_response(),
    }
}

#[derive(Deserialize)]
pub(super) struct LogsQuery {
    /// A launch identifier of the group; the running launch when absent.
    launch: Option<String>,
}

/// Server-sent events with the output of one launch: a `line` event per line of
/// `flare orbit attach LAUNCH`, retained output first, then `end` when the stream closes.
pub(super) async fn logs(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    Extension(scope): Extension<KeyScope>,
    Path(name): Path<String>,
    Query(query): Query<LogsQuery>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let ls = app.ls().await?;
    // Only a launch the listing shows for this group is attached to; the identifier becomes a
    // command-line word.
    let launch = ls
        .nodes
        .iter()
        .flat_map(|node| &node.groups)
        .filter(|run| run.name == name)
        .filter(|run| match &query.launch {
            Some(wanted) => &run.id == wanted,
            None => run.running,
        })
        .map(|run| run.id.clone())
        .next()
        .ok_or_else(|| {
            ApiError(
                StatusCode::NOT_FOUND,
                match &query.launch {
                    Some(wanted) => format!("group {name} has no launch {wanted}"),
                    None => format!("group {name} is not running; name a retained launch"),
                },
            )
        })?;
    let is_admin = scope == KeyScope::Admin;
    let sse_slot = app.acquire_sse_slot(&key, is_admin)?;
    let attach_slot = app.acquire_attach_slot(&key, is_admin)?;
    let (child, guard) =
        crate::proc_runner::spawn_isolated(app.flare.attach(&launch)).map_err(|error| {
            ApiError(
                StatusCode::BAD_GATEWAY,
                format!("cannot run flare orbit attach: {error}"),
            )
        })?;
    let (sender, receiver) = tokio::sync::mpsc::channel::<Event>(64);
    spawn_child_logs_sse(child, guard, launch, sender);
    let events = tokio_stream::wrappers::ReceiverStream::new(receiver).map(move |ev| {
        let _hold_sse = &sse_slot;
        let _hold_attach = &attach_slot;
        Ok(ev)
    });
    Ok(Sse::new(events).keep_alive(KeepAlive::default()))
}

pub(super) async fn build_group_command(
    State(app): State<Arc<App>>,
    bytes: axum::body::Bytes,
) -> Result<Json, ApiError> {
    let spec: OrbitRunSpec = required_body(&bytes)?;
    let mut built =
        control::build_orbit_run(&spec, app.flare.cluster.as_deref(), &app.config.topology)
            .map_err(|e| ApiError(StatusCode::BAD_REQUEST, e))?;
    built.warnings.extend(control::check_rdma_links_for_nodes(
        &app.store.live(),
        &built.nodes,
    ));
    Ok(Json(json!(built)))
}

const FLARE_PLAN_LOCAL_TIMEOUT: Duration = Duration::from_secs(15);
const FLARE_PLAN_REMOTE_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_FLARE_PLAN_OUTPUT_BYTES: usize = 2 * 1024 * 1024;

pub(super) fn flare_plan_timeout(remote_metadata: bool) -> Duration {
    if remote_metadata {
        FLARE_PLAN_REMOTE_TIMEOUT
    } else {
        FLARE_PLAN_LOCAL_TIMEOUT
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(default)]
pub(super) struct GroupPlanRequest {
    pub node: Option<String>,
    pub gpus: Option<String>,
    #[serde(default)]
    pub allow_remote: bool,
    #[serde(flatten)]
    pub spec: OrbitRunSpec,
}

fn sanitize_cli_stderr(raw: &[u8]) -> String {
    let text = String::from_utf8_lossy(raw);
    let mut out = String::with_capacity(text.len().min(2048));
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        // Strip ANSI CSI escape sequences (`ESC [ ... letter`).
        if c == '\x1b' && chars.peek() == Some(&'[') {
            let _ = chars.next();
            for seq_c in chars.by_ref() {
                if ('@'..='~').contains(&seq_c) {
                    break;
                }
            }
            continue;
        }
        if c == '\n' || c == '\t' || !c.is_control() {
            out.push(c);
            if out.len() >= 2048 {
                break;
            }
        }
    }
    out.trim().to_owned()
}

fn is_missing_plan_subcommand(stderr: &str) -> bool {
    let lower = stderr.to_ascii_lowercase();
    lower.contains("unrecognized subcommand 'plan'")
        || lower.contains("unknown subcommand 'plan'")
        || lower.contains("no such subcommand")
        || lower.contains("invalid choice: 'plan'")
        || lower.contains("unexpected argument 'plan'")
        || (lower.contains("unknown command") && lower.contains("plan"))
}

#[derive(Debug, Serialize)]
struct GroupPlanCandidate {
    id: String,
    selected: bool,
    reason: Option<String>,
}

#[derive(Debug, Serialize)]
struct GroupPlanEstimates {
    pool_bytes: Option<u64>,
    concurrency: Option<u64>,
    device_kv_tokens: Option<u64>,
    host_kv_tokens: Option<u64>,
}

#[derive(Debug, Serialize)]
struct GroupPlanResponse {
    node: String,
    command: String,
    deployment: Option<String>,
    candidates: Vec<GroupPlanCandidate>,
    estimates: GroupPlanEstimates,
    #[serde(skip_serializing_if = "Option::is_none")]
    concurrency_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    memory_class: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    download_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    download_files: Option<u64>,
    raw: Value,
}

fn parse_flare_plan_payload(node: String, command: String, raw: Value) -> GroupPlanResponse {
    let explicit_deployment = raw
        .get("deployment")
        .and_then(|v| {
            v.as_str()
                .map(str::to_owned)
                .or_else(|| v.get("id").and_then(Value::as_str).map(str::to_owned))
                .or_else(|| v.get("name").and_then(Value::as_str).map(str::to_owned))
        })
        .or_else(|| {
            raw.get("selected_deployment")
                .and_then(Value::as_str)
                .map(str::to_owned)
        });

    let raw_candidates = raw
        .get("deployment_candidates")
        .and_then(Value::as_array)
        .or_else(|| raw.get("candidates").and_then(Value::as_array))
        .or_else(|| raw.get("deployments").and_then(Value::as_array));
    let mut candidates = Vec::new();
    let mut selected_from_candidates = None;
    if let Some(items) = raw_candidates {
        for item in items {
            let id = item
                .get("deployment")
                .and_then(Value::as_str)
                .or_else(|| item.get("id").and_then(Value::as_str))
                .or_else(|| item.get("name").and_then(Value::as_str))
                .unwrap_or("")
                .to_owned();
            let selected = item
                .get("selected")
                .or_else(|| item.get("chosen"))
                .and_then(Value::as_bool)
                .or_else(|| {
                    item.get("outcome")
                        .and_then(Value::as_str)
                        .map(|o| o.eq_ignore_ascii_case("selected"))
                })
                .unwrap_or_else(|| {
                    explicit_deployment
                        .as_deref()
                        .is_some_and(|dep| !id.is_empty() && dep == id)
                });
            if selected && selected_from_candidates.is_none() && !id.is_empty() {
                selected_from_candidates = Some(id.clone());
            }
            let reason = item
                .get("reason")
                .or_else(|| item.get("message"))
                .or_else(|| item.get("error"))
                .or_else(|| item.get("status"))
                .and_then(Value::as_str)
                .map(str::to_owned);
            candidates.push(GroupPlanCandidate {
                id,
                selected,
                reason,
            });
        }
    }

    let deployment = explicit_deployment.or(selected_from_candidates);
    let est = raw.get("estimates").unwrap_or(&raw);
    let est_cache = est.get("cache");
    let rank0 = raw
        .get("ranks")
        .and_then(Value::as_array)
        .and_then(|ranks| {
            ranks
                .iter()
                .find(|r| r.get("rank").and_then(Value::as_u64) == Some(0))
                .or_else(|| ranks.first())
        });
    let pick_u64 = |keys: &[&str]| -> Option<u64> {
        for k in keys {
            if let Some(v) = est.get(*k).and_then(Value::as_u64) {
                return Some(v);
            }
            if let Some(v) = est_cache.and_then(|c| c.get(*k)).and_then(Value::as_u64) {
                return Some(v);
            }
            if let Some(v) = raw.get(*k).and_then(Value::as_u64) {
                return Some(v);
            }
        }
        None
    };

    let pool_bytes_from_rank0 = rank0
        .and_then(|r| r.get("estimated_cache_and_pool_bytes"))
        .and_then(Value::as_u64);
    let pool_bytes_from_device_pools = est_cache
        .and_then(|c| c.get("device_pools"))
        .and_then(Value::as_array)
        .and_then(|pools| {
            let mut total: u64 = 0;
            let mut found = false;
            for pool in pools {
                if let Some(b) = pool.get("bytes").and_then(Value::as_u64) {
                    total = total.saturating_add(b);
                    found = true;
                }
            }
            found.then_some(total)
        });
    let pool_bytes = pool_bytes_from_rank0
        .or(pool_bytes_from_device_pools)
        .or_else(|| pick_u64(&["pool_bytes", "memory_pool_bytes"]));

    let concurrency_reason = est
        .get("concurrency_reason")
        .and_then(Value::as_str)
        .or_else(|| raw.get("concurrency_reason").and_then(Value::as_str))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let memory_class = rank0
        .and_then(|r| r.get("memory_class"))
        .and_then(Value::as_str)
        .or_else(|| raw.get("memory_class").and_then(Value::as_str))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let download_bytes = raw
        .get("source")
        .and_then(|s| s.get("download_bytes"))
        .and_then(Value::as_u64)
        .or_else(|| raw.get("download_bytes").and_then(Value::as_u64));
    let download_files = raw
        .get("source")
        .and_then(|s| s.get("download_files"))
        .and_then(Value::as_u64)
        .or_else(|| raw.get("download_files").and_then(Value::as_u64));

    let estimates = GroupPlanEstimates {
        pool_bytes,
        concurrency: pick_u64(&["concurrency", "max_concurrency", "estimated_concurrency"]),
        device_kv_tokens: pick_u64(&["device_kv_tokens", "kv_tokens"]),
        host_kv_tokens: pick_u64(&["host_kv_tokens"]),
    };

    GroupPlanResponse {
        node,
        command,
        deployment,
        candidates,
        estimates,
        concurrency_reason,
        memory_class,
        download_bytes,
        download_files,
        raw,
    }
}

/// Preview single-host serving deployment selection and memory/KV estimates via
/// `flare plan <CORE> [--offline] --json` on the local controller or a selected single peer Spark.
pub(super) async fn plan_group(
    State(app): State<Arc<App>>,
    bytes: axum::body::Bytes,
) -> Result<Json, ApiError> {
    let mut req: GroupPlanRequest = required_body(&bytes)?;
    let initial_plan = control::build_flare_plan_args(
        &req.spec,
        req.node.as_deref(),
        req.gpus.as_deref(),
        req.allow_remote,
    )
    .map_err(|e| ApiError(StatusCode::BAD_REQUEST, e))?;

    let local_node = app
        .config
        .topology
        .nodes
        .iter()
        .find(|n| crate::sys::is_local_node(n))
        .cloned()
        .unwrap_or_else(crate::sys::hostname_short);

    let (target_node, run_locally) = match initial_plan.node.as_deref() {
        None => (local_node, true),
        Some(node) if crate::sys::is_local_node(node) => (node.to_owned(), true),
        Some(node) => {
            if !super::is_known_cluster_node(&app, node) {
                return Err(ApiError(
                    StatusCode::BAD_REQUEST,
                    format!("unknown cluster node '{node}'"),
                ));
            }
            (node.to_owned(), false)
        }
    };

    // Enforce the same strict path/repo containment as `POST /api/catalog/cores/describe` before
    // running `flare plan` locally or over SSH (stripping any `<node>:` prefix before checking
    // allowed storage roots).
    let mut validated_core =
        crate::catalog::validate_contained_core_ref(&app, &req.spec.core, run_locally, true)
            .await?;

    // Resolve a bare local core directory to `<dir>/model.safetensors` asynchronously and ONLY
    // when executing on the local controller (never probing controller FS for a remote peer).
    if run_locally
        && validated_core.starts_with('/')
        && tokio::fs::metadata(&validated_core)
            .await
            .is_ok_and(|m| m.is_dir())
    {
        let candidate = std::path::Path::new(&validated_core).join("model.safetensors");
        if tokio::fs::metadata(&candidate)
            .await
            .is_ok_and(|m| m.is_file())
        {
            let candidate_str = candidate.to_string_lossy().into_owned();
            validated_core =
                crate::catalog::validate_contained_core_ref(&app, &candidate_str, true, false)
                    .await?;
        }
    }

    req.spec.core = validated_core.clone();
    let built = control::build_flare_plan_args(
        &req.spec,
        req.node.as_deref(),
        req.gpus.as_deref(),
        req.allow_remote,
    )
    .map_err(|e| ApiError(StatusCode::BAD_REQUEST, e))?;
    let plan_timeout = flare_plan_timeout(built.remote);

    let output = if run_locally {
        let mut cmd = tokio::process::Command::new(&app.flare.program);
        cmd.args(&built.args);
        cmd.envs(app.flare.environment.iter().cloned());
        match crate::proc_runner::run_bounded_output(cmd, plan_timeout, MAX_FLARE_PLAN_OUTPUT_BYTES)
            .await
        {
            Ok(crate::proc_runner::BoundedOutcome::Exited(out)) => out,
            Ok(crate::proc_runner::BoundedOutcome::TimedOut) => {
                return Err(ApiError(
                    StatusCode::GATEWAY_TIMEOUT,
                    format!("flare plan timed out after {}s", plan_timeout.as_secs()),
                ));
            }
            Err(err) => {
                return Err(ApiError(
                    StatusCode::BAD_GATEWAY,
                    format!("cannot run flare plan: {err}"),
                ));
            }
        }
    } else {
        let orbit_cfg = app
            .config
            .effective_orbit_config()
            .map(std::path::Path::to_path_buf);
        let orbit_addrs = tokio::task::spawn_blocking(move || {
            crate::ssh::load_orbit_addresses(orbit_cfg.as_deref())
        })
        .await
        .unwrap_or_default();
        let targets = crate::ssh::candidate_targets(&target_node, &app.config.ssh, &orbit_addrs);
        let remote_roots = crate::catalog::remote_core_inspection_roots(&app);
        let remote_cmd = crate::catalog::build_remote_flare_cmdline_with_containment(
            &built.args,
            validated_core
                .starts_with('/')
                .then_some(validated_core.as_str()),
            &remote_roots,
        );
        let mut final_out = None;
        let mut last_err = format!("cannot reach peer Spark '{target_node}' over SSH");
        for (idx, target) in targets.iter().enumerate() {
            let cmd = crate::ssh::build_peer_ssh_command(target, &remote_cmd, 10, false);
            match crate::proc_runner::run_bounded_output(
                cmd,
                plan_timeout,
                MAX_FLARE_PLAN_OUTPUT_BYTES,
            )
            .await
            {
                Ok(crate::proc_runner::BoundedOutcome::Exited(out)) => {
                    if out.status.code() == Some(255) && idx + 1 < targets.len() {
                        last_err = format!("SSH transport to {target} failed (exit 255)");
                        continue;
                    }
                    final_out = Some(out);
                    break;
                }
                Ok(crate::proc_runner::BoundedOutcome::TimedOut) => {
                    return Err(ApiError(
                        StatusCode::GATEWAY_TIMEOUT,
                        format!(
                            "flare plan on '{target_node}' timed out after {}s",
                            plan_timeout.as_secs()
                        ),
                    ));
                }
                Err(crate::proc_runner::RunError::Spawn(msg)) if idx + 1 < targets.len() => {
                    last_err = format!("cannot spawn ssh to {target}: {msg}");
                    continue;
                }
                Err(err) => {
                    return Err(ApiError(
                        StatusCode::BAD_GATEWAY,
                        format!("cannot run flare plan on '{target_node}': {err}"),
                    ));
                }
            }
        }
        match final_out {
            Some(out) => out,
            None => return Err(ApiError(StatusCode::BAD_GATEWAY, last_err)),
        }
    };

    if !output.status.success() {
        let stderr = sanitize_cli_stderr(&output.stderr);
        let fallback = if stderr.is_empty() {
            sanitize_cli_stderr(&output.stdout)
        } else {
            stderr
        };
        if output.status.code() == Some(crate::catalog::REMOTE_CONTAINMENT_EXIT_CODE) {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                if fallback.is_empty() {
                    "remote core path escapes allowed storage roots".into()
                } else {
                    fallback
                },
            ));
        }
        if is_missing_plan_subcommand(&fallback) {
            return Err(ApiError(
                StatusCode::NOT_IMPLEMENTED,
                "installed flare binary does not support 'flare plan' (requires HyperFlare v0.7.10+)"
                    .into(),
            ));
        }
        let detail = if fallback.is_empty() {
            format!(
                "flare plan failed with exit status {}",
                output
                    .status
                    .code()
                    .map(|c| c.to_string())
                    .unwrap_or_else(|| "signal".into())
            )
        } else {
            fallback
        };
        return Err(ApiError(StatusCode::UNPROCESSABLE_ENTITY, detail));
    }

    let raw: Value = serde_json::from_slice(&output.stdout).map_err(|err| {
        ApiError(
            StatusCode::BAD_GATEWAY,
            format!("flare plan returned invalid JSON: {err}"),
        )
    })?;
    Ok(Json(json!(parse_flare_plan_payload(
        target_node,
        built.command,
        raw,
    ))))
}

#[derive(Default, Deserialize)]
#[serde(default)]
pub(super) struct PlacementsQuery {
    tp: Option<usize>,
}

/// Compute all physically valid free node placements for `tp` ranks given `[topology]`
/// (`ring`, `chain`, or `switched`), currently running groups, and currently used ports.
pub(super) async fn cluster_placements(
    State(app): State<Arc<App>>,
    Query(query): Query<PlacementsQuery>,
) -> Result<Json, ApiError> {
    let tp = query.tp.unwrap_or(1);
    if tp == 0 || tp > 64 {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "tp must be between 1 and 64".into(),
        ));
    }
    let ls = app.ls().await.ok();
    let live = app.store.live();

    let mut cluster_nodes: Vec<String> = Vec::new();
    let mut busy_nodes: Vec<String> = Vec::new();
    let mut unreachable_nodes: Vec<String> = Vec::new();
    let mut used_ports: Vec<u16> = Vec::new();

    if let Some(ls) = &ls {
        for n in &ls.nodes {
            cluster_nodes.push(n.name.clone());
            if !n.reachable {
                unreachable_nodes.push(n.name.clone());
            } else if n.groups.iter().any(|g| g.running) {
                busy_nodes.push(n.name.clone());
            }
        }
        for s in &ls.saved {
            if s.state == "running"
                && let Some(u) = &s.url
                && let Some((_, port)) = crate::prom::parse_http_url(u)
            {
                used_ports.push(port);
            }
        }
    }
    if cluster_nodes.is_empty()
        && let Some(obj) = live["nodes"].as_object()
    {
        for (name, node) in obj {
            cluster_nodes.push(name.clone());
            let busy = node["gpus"]
                .as_array()
                .is_some_and(|gs| gs.iter().any(|g| !g["group"].is_null()));
            if busy {
                busy_nodes.push(name.clone());
            }
        }
        cluster_nodes.sort();
    }
    for u in app.store.all_url_hints().values() {
        if let Some((_, port)) = crate::prom::parse_http_url(u) {
            used_ports.push(port);
        }
    }
    busy_nodes.extend(app.catalog.ignition.active_nodes());
    busy_nodes.sort();
    busy_nodes.dedup();
    unreachable_nodes.sort();
    unreachable_nodes.dedup();
    used_ports.sort_unstable();
    used_ports.dedup();

    let mut unavailable_nodes = busy_nodes.clone();
    unavailable_nodes.extend(unreachable_nodes.iter().cloned());
    unavailable_nodes.sort();
    unavailable_nodes.dedup();

    let ordered = control::ordered_topology_nodes(&app.config.topology, &cluster_nodes);
    let free_nodes: Vec<String> = ordered
        .iter()
        .filter(|n| !unavailable_nodes.contains(n))
        .cloned()
        .collect();
    let placements = control::compute_placements(
        &app.config.topology,
        &cluster_nodes,
        &unavailable_nodes,
        tp,
        &used_ports,
    );

    let rdma_degraded_nodes = control::rdma_degraded_nodes(&live);
    Ok(Json(json!({
        "topology": {
            "kind": app.config.topology.kind.as_str(),
            "nodes": ordered,
            "shared_models_mount": app.config.topology.shared_models_mount,
        },
        "tp": tp,
        "free_nodes": free_nodes,
        "busy_nodes": busy_nodes,
        "unreachable_nodes": unreachable_nodes,
        "rdma_degraded_nodes": rdma_degraded_nodes,
        "used_ports": used_ports,
        "placements": placements,
    })))
}

pub(super) async fn launch_group(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Response {
    let spec: OrbitRunSpec = match required_body(&bytes) {
        Ok(s) => s,
        Err(err) => return err.into_response(),
    };
    match control::launch_custom(&app, spec, &key).await {
        Ok(LaunchResult::DryRun(val)) => (StatusCode::OK, Json(val)).into_response(),
        Ok(LaunchResult::Started(op)) => accepted(Ok(*op)),
        Err(refusal) => refusal.into(),
    }
}

pub(super) async fn remove_group(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    Path(name): Path<String>,
) -> Response {
    match control::remove_group(&app, &name, &key).await {
        Ok(val) => (StatusCode::OK, Json(val)).into_response(),
        Err(refusal) => refusal.into(),
    }
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct PingRequest {
    prompt: Option<String>,
    max_tokens: Option<u32>,
    timeout_seconds: Option<u64>,
}

const MAX_PING_RESPONSE_BYTES: usize = 1024 * 1024;

async fn http_json_call(
    host: &str,
    port: u16,
    method: &str,
    path: &str,
    body_str: Option<&str>,
    timeout: Duration,
) -> Result<(u16, String), String> {
    let host_hdr = crate::prom::format_host_header(host, port);
    let url = format!("http://{host_hdr}{path}");
    let http_method = reqwest::Method::from_bytes(method.as_bytes())
        .map_err(|_| format!("invalid HTTP method '{method}'"))?;
    tokio::time::timeout(timeout, async {
        let mut req = crate::http::no_redirect_client()
            .request(http_method, &url)
            .timeout(timeout)
            .header(reqwest::header::ACCEPT, "application/json");
        if let Some(b) = body_str {
            req = req
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(b.to_owned());
        }
        let resp = req
            .send()
            .await
            .map_err(|e| crate::http::format_reqwest_error(&url, e))?;
        let status = resp.status().as_u16();
        let text =
            crate::http::read_bounded_text(resp, &url, MAX_PING_RESPONSE_BYTES, false).await?;
        Ok((status, text))
    })
    .await
    .map_err(|_| format!("request timed out after {} s", timeout.as_secs()))?
}

/// Live end-to-end inference ping against a running group's OpenAI-compatible server:
/// probes `GET /v1/models` and `POST /v1/chat/completions` (`max_tokens = 1`) and returns
/// HTTP status, model ID, elapsed latency, and reply snippet.
pub(super) async fn ping_group(
    State(app): State<Arc<App>>,
    Path(name): Path<String>,
    bytes: axum::body::Bytes,
) -> Result<Json, ApiError> {
    let req: PingRequest = body(&bytes)?;
    let ls = app.ls().await?;
    let live = app.store.live();
    let running_in_ls = ls
        .nodes
        .iter()
        .flat_map(|n| &n.groups)
        .any(|g| g.running && g.name == name);
    let live_group = live["groups"].get(&name);
    let serving_in_store = live_group
        .and_then(|g| g.get("serving"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if !running_in_ls && !serving_in_store {
        return Err(ApiError(
            StatusCode::CONFLICT,
            format!("group {name} is not currently running"),
        ));
    }

    let saved = ls.saved.iter().find(|s| s.name == name);
    let raw_url = live_group
        .and_then(|g| g.get("detail"))
        .and_then(|d| d.get("url"))
        .and_then(Value::as_str)
        .map(str::to_owned)
        .or_else(|| saved.and_then(|s| s.url.clone()))
        .or_else(|| app.store.group_url_hint(&name))
        .or_else(|| app.config.flare_metrics_url.clone())
        .ok_or_else(|| {
            ApiError(
                StatusCode::CONFLICT,
                format!("group {name} has no reachable serving URL yet"),
            )
        })?;

    let (mut host, port) = crate::prom::parse_http_url(&raw_url).ok_or_else(|| {
        ApiError(
            StatusCode::BAD_GATEWAY,
            format!("cannot parse group serving URL '{raw_url}'"),
        )
    })?;
    let addrs = crate::ssh::load_orbit_addresses(app.config.effective_orbit_config());
    let controller_node = infer_controller_node(&app, &ls);
    let rank0 = ls
        .saved
        .iter()
        .find(|s| s.name == name)
        .and_then(|s| s.nodes.first().map(String::as_str));
    let display_url = resolve_group_display_url(&app, &raw_url, rank0, controller_node, &addrs);

    // If `host` is a cluster node name listed in `orbit.toml`, prefer its configured IP when
    // connecting directly (mirrors `ssh.rs` fallback when LAN DNS does not resolve node names).
    if host != "127.0.0.1"
        && host != "localhost"
        && let Some(mapped) = addrs.get(&host)
    {
        host = mapped.clone();
    }

    let timeout = Duration::from_secs(req.timeout_seconds.unwrap_or(15).clamp(2, 60));
    let started = Instant::now();

    let model_id = match http_json_call(
        &host,
        port,
        "GET",
        "/v1/models",
        None,
        timeout.min(Duration::from_secs(5)),
    )
    .await
    {
        Ok((200, text)) => {
            let meta = crate::prom::parse_models_json(&text);
            if !meta.id.is_empty() {
                meta.id
            } else {
                saved
                    .and_then(|s| s.model.clone())
                    .unwrap_or_else(|| name.clone())
            }
        }
        Ok((code, text)) => {
            return Ok(Json(json!({
                "ok": false,
                "group": name,
                "url": display_url,
                "model": saved.and_then(|s| s.model.clone()),
                "status": code,
                "latency_ms": started.elapsed().as_millis() as u64,
                "reply": null,
                "error": format!("/v1/models returned HTTP {code}: {}", text.trim().chars().take(200).collect::<String>()),
            })));
        }
        Err(err) => {
            return Ok(Json(json!({
                "ok": false,
                "group": name,
                "url": display_url,
                "model": saved.and_then(|s| s.model.clone()),
                "status": null,
                "latency_ms": started.elapsed().as_millis() as u64,
                "reply": null,
                "error": err,
            })));
        }
    };

    let prompt = req
        .prompt
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("Reply with OK.");
    let max_tokens = req.max_tokens.unwrap_or(1).clamp(1, 32);
    let payload = json!({
        "model": model_id,
        "messages": [{"role": "user", "content": prompt}],
        "max_tokens": max_tokens,
        "temperature": 0,
        "stream": false,
    })
    .to_string();

    let call_started = Instant::now();
    match http_json_call(
        &host,
        port,
        "POST",
        "/v1/chat/completions",
        Some(&payload),
        timeout,
    )
    .await
    {
        Ok((status, text)) => {
            let latency_ms = call_started.elapsed().as_millis() as u64;
            if status == 200 {
                match serde_json::from_str::<Value>(&text) {
                    Ok(parsed) => {
                        let reply = parsed["choices"][0]["message"]["content"]
                            .as_str()
                            .or_else(|| {
                                parsed["choices"][0]["message"]["reasoning_content"].as_str()
                            })
                            .or_else(|| parsed["choices"][0]["text"].as_str())
                            .map(|s| s.trim().to_owned());
                        Ok(Json(json!({
                            "ok": true,
                            "group": name,
                            "url": display_url,
                            "model": model_id,
                            "status": status,
                            "latency_ms": latency_ms,
                            "reply": reply,
                            "error": null,
                        })))
                    }
                    Err(err) => Ok(Json(json!({
                        "ok": false,
                        "group": name,
                        "url": display_url,
                        "model": model_id,
                        "status": status,
                        "latency_ms": latency_ms,
                        "reply": null,
                        "error": format!("/v1/chat/completions returned invalid JSON: {err}"),
                    }))),
                }
            } else {
                Ok(Json(json!({
                    "ok": false,
                    "group": name,
                    "url": display_url,
                    "model": model_id,
                    "status": status,
                    "latency_ms": latency_ms,
                    "reply": null,
                    "error": format!("/v1/chat/completions returned HTTP {status}: {}", text.trim().chars().take(200).collect::<String>()),
                })))
            }
        }
        Err(err) => Ok(Json(json!({
            "ok": false,
            "group": name,
            "url": display_url,
            "model": model_id,
            "status": null,
            "latency_ms": call_started.elapsed().as_millis() as u64,
            "reply": null,
            "error": err,
        }))),
    }
}
