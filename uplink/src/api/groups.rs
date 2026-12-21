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
use serde::Deserialize;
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
