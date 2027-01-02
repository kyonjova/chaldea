//! Core cache inventory, cleanup/push/relocate, recipe/core catalog, and download routes.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use crate::keys::KeyScope;

use axum::extract::{Extension, Query, State};
use axum::http::StatusCode;
use axum::response::sse::{Event, Sse};
use axum::response::{IntoResponse, Response};
use futures_util::Stream;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::catalog::{self, CatalogError, CorePushRequest, DeleteModelRequest, DownloadRequest};

use super::{ApiError, App, Json, KeyName, body, query_flag, required_body, sse_job_stream};

/// Cached model cores and disk usage per node, from `flare orbit cores --json`.
pub(super) async fn cores(State(app): State<Arc<App>>) -> Result<Json, ApiError> {
    let cores = app.cores().await?;
    let nodes: Vec<Value> = cores
        .nodes
        .iter()
        .map(|node| {
            let cache_bytes: u64 = node.cores.iter().map(|c| c.bytes).sum();
            json!({
                "name": node.name,
                "reachable": node.reachable,
                "error": node.error,
                "disk_free": node.free_bytes,
                "cache_bytes": cache_bytes,
                "cores": node.cores,
            })
        })
        .collect();
    Ok(Json(json!({
        "cluster": cores.cluster,
        "nodes": nodes,
    })))
}

impl From<CatalogError> for ApiError {
    fn from(err: CatalogError) -> Self {
        match err {
            CatalogError::BadRequest(msg) => Self(StatusCode::BAD_REQUEST, msg),
            CatalogError::Conflict(msg) => Self(StatusCode::CONFLICT, msg),
            CatalogError::NotFound(msg) => Self(StatusCode::NOT_FOUND, msg),
            CatalogError::TooManyRequests(msg) => Self(StatusCode::TOO_MANY_REQUESTS, msg),
            CatalogError::BadGateway(msg) => Self(StatusCode::BAD_GATEWAY, msg),
            CatalogError::GatewayTimeout(msg) => Self(StatusCode::GATEWAY_TIMEOUT, msg),
            CatalogError::Internal(msg) => Self(StatusCode::INTERNAL_SERVER_ERROR, msg),
        }
    }
}

#[derive(Default, Deserialize)]
#[serde(default)]
pub(super) struct CatalogQuery {
    refresh: Option<String>,
}

pub(super) async fn get_catalog_recipes(
    State(app): State<Arc<App>>,
    Query(query): Query<CatalogQuery>,
) -> Json {
    let refresh = query_flag(query.refresh.as_deref());
    Json(json!(catalog::get_recipe_catalog(&app, refresh).await))
}

#[derive(Deserialize)]
pub(super) struct InspectCoreQuery {
    url: String,
}

pub(super) async fn get_catalog_cores(
    State(app): State<Arc<App>>,
    Query(query): Query<CatalogQuery>,
) -> Json {
    let refresh = query_flag(query.refresh.as_deref());
    Json(json!(catalog::get_core_catalog(&app, refresh).await))
}

pub(super) async fn inspect_catalog_core(
    State(app): State<Arc<App>>,
    Query(query): Query<InspectCoreQuery>,
) -> Result<Json, ApiError> {
    Ok(Json(catalog::inspect_hf_core_repo(&app, &query.url).await?))
}

#[derive(Default, Deserialize)]
#[serde(default)]
pub(super) struct SearchCatalogModelsQuery {
    q: Option<String>,
    platform: Option<String>,
    tp: Option<String>,
    topology: Option<String>,
    all: Option<String>,
}

pub(super) async fn search_catalog_models(
    State(app): State<Arc<App>>,
    Query(query): Query<SearchCatalogModelsQuery>,
) -> Result<Json, ApiError> {
    let tp = match query.tp.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        Some(raw) => Some(raw.parse::<u32>().map_err(|_| {
            ApiError(
                StatusCode::BAD_REQUEST,
                format!("invalid tp '{raw}' (expected integer 1..=64)"),
            )
        })?),
        None => None,
    };
    let all = match query
        .all
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        None => false,
        Some(raw)
            if raw.eq_ignore_ascii_case("true")
                || raw == "1"
                || raw.eq_ignore_ascii_case("yes") =>
        {
            true
        }
        Some(raw)
            if raw.eq_ignore_ascii_case("false")
                || raw == "0"
                || raw.eq_ignore_ascii_case("no") =>
        {
            false
        }
        Some(other) => {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                format!("invalid all '{other}' (expected boolean true/false)"),
            ));
        }
    };
    let _permit = app
        .models_search_slots
        .clone()
        .try_acquire_owned()
        .map_err(|_| {
            ApiError(
                StatusCode::TOO_MANY_REQUESTS,
                "too many concurrent catalog model searches; retry shortly".to_owned(),
            )
        })?;
    let resp = catalog::search_flare_models(
        &app,
        query.q.as_deref(),
        query.platform.as_deref(),
        tp,
        query.topology.as_deref(),
        all,
    )
    .await?;
    Ok(Json(json!(resp)))
}

pub(super) async fn describe_catalog_core(
    State(app): State<Arc<App>>,
    bytes: axum::body::Bytes,
) -> Result<Json, ApiError> {
    let req: catalog::CoreDescribeRequest = required_body(&bytes)?;
    let resp = catalog::describe_local_core(&app, req).await?;
    Ok(Json(json!(resp)))
}

pub(super) async fn validate_ignition(
    State(app): State<Arc<App>>,
    bytes: axum::body::Bytes,
) -> Result<Json, ApiError> {
    let req: catalog::IgnitionValidateRequest = required_body(&bytes)?;
    let resp = catalog::validate_ignition_model(&app, req).await?;
    Ok(Json(json!(resp)))
}

pub(super) async fn get_ignition(State(app): State<Arc<App>>) -> Json {
    let nodes = catalog::collect_node_candidates(&app).await;
    let (active, current, history) = app.catalog.ignition.snapshot();
    let placements = catalog::compute_ignition_placements(&app.config.topology, &nodes);
    let free_idle_nodes = nodes.iter().filter(|n| n.idle).count();
    Json(json!({
        "active": active,
        "current": current,
        "history": history,
        "nodes": nodes,
        "placements": placements,
        "free_idle_nodes": free_idle_nodes,
    }))
}

pub(super) async fn get_ignition_help(
    State(app): State<Arc<App>>,
    Query(query): Query<catalog::IgnitionHelpQuery>,
) -> Result<Json, ApiError> {
    let resp = catalog::probe_ignition_recipe_help(&app, query).await?;
    Ok(Json(json!(resp)))
}

pub(super) async fn start_ignition_build(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<(StatusCode, Json), ApiError> {
    let req: catalog::IgnitionBuildRequest = required_body(&bytes)?;
    let job = catalog::start_ignition_build(&app, &key, req).await?;
    Ok((StatusCode::ACCEPTED, Json(json!({ "job": job }))))
}

pub(super) async fn cancel_ignition_build(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<(StatusCode, Json), ApiError> {
    let req: catalog::IgnitionCancelRequest = if bytes.iter().all(|b| b.is_ascii_whitespace()) {
        catalog::IgnitionCancelRequest::default()
    } else {
        required_body(&bytes)?
    };
    let jobs = app.catalog.ignition.cancel(req.job_id, &key)?;
    let first = jobs.first().cloned();
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({ "job": first, "jobs": jobs })),
    ))
}

pub(super) async fn stream_ignition(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    Extension(scope): Extension<KeyScope>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let rx = app.catalog.ignition.subscribe();
    let (active, current, _) = app.catalog.ignition.snapshot();
    let initial = if !active.is_empty() {
        active
    } else {
        current.into_iter().collect()
    };
    sse_job_stream(
        &app,
        &key,
        scope,
        initial,
        rx,
        catalog::ignition_event_to_json,
    )
}

pub(super) async fn get_downloads(State(app): State<Arc<App>>) -> Json {
    let (current, history) = app.catalog.download_snapshot();
    Json(json!({
        "models_dir": app.config.catalog.models_dir,
        "current": current,
        "history": history,
    }))
}

pub(super) async fn start_download(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<(StatusCode, Json), ApiError> {
    let req: DownloadRequest = required_body(&bytes)?;
    let job = catalog::start_download(&app, &key, req).await?;
    Ok((StatusCode::ACCEPTED, Json(json!({ "job": job }))))
}

pub(super) async fn cancel_download(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
) -> Result<(StatusCode, Json), ApiError> {
    let job = app.catalog.cancel_download(&key)?;
    Ok((StatusCode::ACCEPTED, Json(json!({ "job": job }))))
}

pub(super) async fn stream_downloads(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    Extension(scope): Extension<KeyScope>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let rx = app.catalog.subscribe_downloads();
    let (current, _) = app.catalog.download_snapshot();
    sse_job_stream(
        &app,
        &key,
        scope,
        current,
        rx,
        catalog::download_event_to_json,
    )
}

#[derive(Deserialize)]
pub(super) struct InspectTrustQuery {
    core: String,
}

pub(super) async fn inspect_core_trust(
    State(app): State<Arc<App>>,
    Query(query): Query<InspectTrustQuery>,
) -> Result<Json, ApiError> {
    Ok(Json(catalog::inspect_core_trust(&app, &query.core).await?))
}

pub(super) async fn relocate_core(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<Response, ApiError> {
    let req: catalog::RelocateCoreRequest = required_body(&bytes)?;
    match catalog::relocate_local_core(&app, &key, req).await? {
        catalog::RelocateOutcome::Preview(v) => Ok((StatusCode::OK, Json(v)).into_response()),
        catalog::RelocateOutcome::Started {
            job,
            destination,
            target_node,
            new_path,
            new_core_ref,
            delete_source,
        } => Ok((
            StatusCode::ACCEPTED,
            Json(json!({
                "ok": true,
                "job": job,
                "destination": destination,
                "target_node": target_node,
                "new_path": new_path,
                "new_core_ref": new_core_ref,
                "deleted_source": delete_source,
            })),
        )
            .into_response()),
    }
}

pub(super) async fn delete_model(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<Json, ApiError> {
    let req: DeleteModelRequest = required_body(&bytes)?;
    Ok(Json(catalog::delete_local_model(&app, &key, req).await?))
}

fn is_valid_node_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && !s.starts_with('-')
        && !s.contains("..")
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
}

fn is_valid_core_spec(spec: &str) -> bool {
    let Some((model, version)) = spec.rsplit_once('@') else {
        return false;
    };
    let ok_part = |p: &str| {
        !p.is_empty()
            && p.len() <= 192
            && !p.starts_with('-')
            && !p.contains("..")
            && p.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_.+/".contains(&b))
    };
    ok_part(model) && ok_part(version)
}

/// Allowlist check for remote node targets: must be the local host or appear in `orbit.toml`,
/// `[ssh.nodes]`, `[topology].nodes`, or the live cluster store.
pub(crate) fn is_known_cluster_node(app: &App, node: &str) -> bool {
    if crate::sys::is_local_node(node) {
        return true;
    }
    let orbit_addrs = crate::ssh::load_orbit_addresses(app.config.effective_orbit_config());
    if orbit_addrs.keys().any(|k| k.eq_ignore_ascii_case(node)) {
        return true;
    }
    if app
        .config
        .ssh
        .nodes
        .keys()
        .any(|k| k.eq_ignore_ascii_case(node))
    {
        return true;
    }
    if app
        .config
        .topology
        .nodes
        .iter()
        .any(|k| k.eq_ignore_ascii_case(node))
    {
        return true;
    }
    app.store
        .node_names()
        .iter()
        .any(|k| k.eq_ignore_ascii_case(node))
}

fn ensure_ignition_idle_on_nodes(
    app: &App,
    valid_nodes: &[String],
    action: &str,
) -> Result<(), ApiError> {
    for ign_node in app.catalog.ignition.active_nodes() {
        let hits_ign = if valid_nodes.is_empty() {
            crate::sys::is_local_node(&ign_node)
        } else {
            valid_nodes
                .iter()
                .any(|n| crate::sys::same_spark_node(n, &ign_node))
        };
        if hits_ign {
            return Err(ApiError(
                StatusCode::CONFLICT,
                format!("cannot {action} on '{ign_node}' while an Ignition build is active there"),
            ));
        }
    }
    Ok(())
}

fn validate_and_dedup_nodes(app: &App, nodes: &[String]) -> Result<Vec<String>, ApiError> {
    let mut out = Vec::with_capacity(nodes.len());
    for raw in nodes {
        let trimmed = raw.trim();
        if !is_valid_node_name(trimmed) {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                format!("invalid node name '{raw}'"),
            ));
        }
        if !is_known_cluster_node(app, trimmed) {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                format!("unknown cluster node '{trimmed}'"),
            ));
        }
        if !out
            .iter()
            .any(|existing: &String| existing.eq_ignore_ascii_case(trimmed))
        {
            out.push(trimmed.to_owned());
        }
        if out.len() > 64 {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                "too many target nodes (maximum 64)".into(),
            ));
        }
    }
    Ok(out)
}

/// Run a `flare models ...` command either locally on the controller or over SSH on a peer node.
async fn run_flare_models_on_node(
    app: &App,
    node: Option<&str>,
    args: &[String],
    timeout: Duration,
) -> Result<(bool, String, String), String> {
    let is_local = match node {
        None => true,
        Some(n) => crate::sys::is_local_node(n),
    };

    if is_local {
        let mut cmd = app.flare.models_cmd(args);
        let out = tokio::time::timeout(timeout, cmd.output())
            .await
            .map_err(|_| format!("flare command timed out after {} s", timeout.as_secs()))?
            .map_err(|e| format!("cannot run flare: {e}"))?;
        return Ok((
            out.status.success(),
            String::from_utf8_lossy(&out.stdout).into_owned(),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        ));
    }

    let node_name = node.unwrap();
    if !is_valid_node_name(node_name) {
        return Err(format!("invalid node name '{node_name}'"));
    }
    let orbit_addrs = crate::ssh::load_orbit_addresses(app.config.effective_orbit_config());
    let candidates = crate::ssh::candidate_targets(node_name, &app.config.ssh, &orbit_addrs);
    let mut remote_words = Vec::with_capacity(args.len() + 1);
    remote_words.push(app.flare.program.display().to_string());
    remote_words.extend(args.iter().cloned());
    let remote_cmd = crate::util::shell_join(&remote_words);

    let mut last_err = format!("no SSH candidates for node {node_name}");
    for target in candidates {
        let mut cmd = crate::ssh::build_peer_ssh_command(&target, &remote_cmd, 5, false);
        cmd.stdin(std::process::Stdio::null()).kill_on_drop(true);
        match tokio::time::timeout(timeout, cmd.output()).await {
            Ok(Ok(out)) => {
                if out.status.code() == Some(255) {
                    last_err = format!(
                        "ssh {target} failed: {}",
                        crate::flare::last_line(&out.stderr)
                    );
                    continue;
                }
                return Ok((
                    out.status.success(),
                    String::from_utf8_lossy(&out.stdout).into_owned(),
                    String::from_utf8_lossy(&out.stderr).into_owned(),
                ));
            }
            Ok(Err(e)) => last_err = format!("cannot run ssh: {e}"),
            Err(_) => {
                return Err(format!(
                    "ssh {target} flare command timed out after {} s",
                    timeout.as_secs()
                ));
            }
        }
    }
    Err(last_err)
}

#[derive(Default, Deserialize)]
#[serde(default)]
pub(super) struct CoresLocalQuery {
    node: Option<String>,
}

/// List cached prepared FLARE models via `flare models list --json --offline` (controller or `?node=`).
pub(super) async fn push_core(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<(StatusCode, Json), ApiError> {
    let req: CorePushRequest = required_body(&bytes)?;
    let job = catalog::start_core_push(&app, &key, req).await?;
    Ok((StatusCode::ACCEPTED, Json(json!({ "job": job }))))
}

pub(super) async fn get_catalog_inventory(State(app): State<Arc<App>>) -> Json {
    Json(catalog::get_storage_inventory(&app).await)
}

pub(super) async fn get_cores_local(
    State(app): State<Arc<App>>,
    Query(query): Query<CoresLocalQuery>,
) -> Result<Json, ApiError> {
    let target_node = query
        .node
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if let Some(n) = target_node {
        if !is_valid_node_name(n) {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                format!("invalid node name '{n}'"),
            ));
        }
        if !is_known_cluster_node(&app, n) {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                format!("unknown cluster node '{n}'"),
            ));
        }
    }
    let args: Vec<String> = ["models", "list", "--json", "--offline"]
        .into_iter()
        .map(str::to_owned)
        .collect();
    let (ok, stdout, stderr) =
        run_flare_models_on_node(&app, target_node, &args, Duration::from_secs(20))
            .await
            .map_err(|e| ApiError(StatusCode::BAD_GATEWAY, e))?;
    if !ok {
        return Err(ApiError(
            StatusCode::BAD_GATEWAY,
            format!(
                "flare models list failed: {}",
                crate::flare::last_line(stderr.as_bytes())
            ),
        ));
    }
    let parsed: Value = serde_json::from_str(&stdout).map_err(|e| {
        ApiError(
            StatusCode::BAD_GATEWAY,
            format!("cannot parse flare models list JSON: {e}"),
        )
    })?;
    let label = target_node
        .map(str::to_owned)
        .unwrap_or_else(crate::sys::hostname_short);
    Ok(Json(json!({
        "node": label,
        "models": parsed,
    })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RemoveCoreRequest {
    /// Prepared model version specifier (`MODEL@VERSION`), as shown by `GET /api/cores/local`.
    spec: String,
    #[serde(default = "super::default_true")]
    clear_default: bool,
    /// Target nodes (empty runs on the controller only).
    #[serde(default)]
    nodes: Vec<String>,
    /// Explicit confirmation required before deleting cached core files (not required when `dry_run: true`).
    #[serde(default)]
    confirm: bool,
    /// When true, validate all guards and return the exact planned per-node commands and estimated
    /// bytes without acquiring the fleet lease, mutating disk, or auditing.
    #[serde(default)]
    dry_run: bool,
}

fn target_node_label(target: Option<&str>) -> String {
    target
        .map(str::to_owned)
        .unwrap_or_else(crate::sys::hostname_short)
}

/// Match a `MODEL@VERSION` spec against an Orbit core entry using token boundaries rather than
/// loose substring containment so `M@v1` does not match `M@v10` or `M-updated@v1`.
fn core_entry_matches_spec(c: &crate::flare::CoreEntry, spec: &str) -> bool {
    let spec_lower = spec.to_ascii_lowercase();
    let cname = c.name.to_ascii_lowercase();
    if cname == spec_lower {
        return true;
    }
    let (model_part, ver_part) = spec_lower.split_once('@').unwrap_or((&spec_lower, ""));
    if model_part.is_empty() {
        return false;
    }
    let has_token = |hay: &str, needle: &str| -> bool {
        if needle.is_empty() {
            return true;
        }
        let is_sep = |b: u8| matches!(b, b'@' | b'/' | b'-' | b'_' | b'.' | b':' | b' ');
        let mut start = 0;
        while let Some(rel) = hay[start..].find(needle) {
            let idx = start + rel;
            let end = idx + needle.len();
            let left_ok = idx == 0 || is_sep(hay.as_bytes()[idx - 1]);
            let right_ok = end == hay.len() || is_sep(hay.as_bytes()[end]);
            if left_ok && right_ok {
                return true;
            }
            start = idx + 1;
        }
        false
    };
    let mut candidates = vec![cname];
    candidates.extend(c.files.iter().map(|f| f.name.to_ascii_lowercase()));
    candidates
        .iter()
        .any(|hay| has_token(hay, model_part) && has_token(hay, ver_part))
}

/// Remove a cached FLARE model version via `flare models remove MODEL@VERSION [--clear-default]`.
pub(super) async fn remove_core(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<Json, ApiError> {
    let req: RemoveCoreRequest = required_body(&bytes)?;
    if !req.dry_run && !req.confirm {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "confirm=true is required to remove a cached FLARE core".into(),
        ));
    }
    let spec = req.spec.trim();
    if !is_valid_core_spec(spec) {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            format!("invalid core spec '{spec}' (expected MODEL@VERSION)"),
        ));
    }
    let valid_nodes = validate_and_dedup_nodes(&app, &req.nodes)?;
    let _lease = if req.dry_run {
        None
    } else {
        Some(
            app.fleet_lease
                .try_acquire("cores", format!("remove core {spec}"))
                .map_err(|h| {
                    ApiError(
                        StatusCode::CONFLICT,
                        format!("fleet is busy: {} ({})", h.owner, h.reason),
                    )
                })?,
        )
    };
    // Fail closed if Orbit cannot be queried (matches `models/delete`, M-1).
    let ls = app.ls().await.map_err(|e| {
        ApiError(
            StatusCode::CONFLICT,
            format!(
                "cannot verify running groups before removing cached core '{spec}': {}",
                e.0
            ),
        )
    })?;
    let mut active: Vec<String> = ls
        .nodes
        .iter()
        .flat_map(|n| &n.groups)
        .filter(|g| g.running)
        .map(|g| g.name.clone())
        .collect();
    active.sort();
    active.dedup();
    if !active.is_empty() {
        return Err(ApiError(
            StatusCode::CONFLICT,
            format!(
                "cannot remove cached core '{spec}' while group(s) are running: {}",
                active.join(", ")
            ),
        ));
    }
    ensure_ignition_idle_on_nodes(&app, &valid_nodes, &format!("remove cached core '{spec}'"))?;
    let mut args = vec!["models".into(), "remove".into(), spec.to_owned()];
    if req.clear_default {
        args.push("--clear-default".into());
    }
    let targets: Vec<Option<String>> = if valid_nodes.is_empty() {
        vec![None]
    } else {
        valid_nodes.into_iter().map(Some).collect()
    };
    if req.dry_run {
        let mut cmd_parts = vec!["flare".to_owned()];
        cmd_parts.extend(args.clone());
        let cmd_str = crate::util::shell_join(&cmd_parts);
        let cores_doc = app.cores().await.ok();

        let mut target_previews = Vec::with_capacity(targets.len());
        let mut total_bytes = 0u64;
        for target in &targets {
            let label = target_node_label(target.as_deref());
            let mut matched = Vec::new();
            let mut node_bytes = 0u64;
            if let Some(doc) = &cores_doc
                && let Some(cnode) = doc.nodes.iter().find(|n| {
                    if target.is_some() {
                        n.name == label
                    } else {
                        n.name == label || crate::sys::is_local_node(&n.name)
                    }
                })
            {
                for c in &cnode.cores {
                    if core_entry_matches_spec(c, spec) {
                        node_bytes = node_bytes.saturating_add(c.bytes);
                        matched.push(json!({
                            "name": c.name,
                            "bytes": c.bytes,
                            "verified": c.verified,
                        }));
                    }
                }
            }
            total_bytes = total_bytes.saturating_add(node_bytes);
            target_previews.push(json!({
                "node": label,
                "command": cmd_str,
                "matched_cores": matched,
                "estimated_free_bytes": cores_doc.as_ref().map(|_| node_bytes),
            }));
        }
        let mut warnings = Vec::new();
        if cores_doc.is_none() {
            warnings.push(
                "could not query Orbit core cache inventory; byte estimate unavailable".to_owned(),
            );
        }
        if let Some(holder) = app.fleet_lease.current() {
            warnings.push(format!(
                "fleet is currently busy: {} ({}); confirm will be blocked until it finishes",
                holder.owner, holder.reason
            ));
        }
        return Ok(Json(json!({
            "dry_run": true,
            "action": "cores_remove",
            "spec": spec,
            "clear_default": req.clear_default,
            "targets": target_previews,
            "would_free_bytes": cores_doc.as_ref().map(|_| total_bytes),
            "warnings": warnings,
        })));
    }
    let mut results = Vec::with_capacity(targets.len());
    let mut all_ok = true;
    for target in targets {
        let label = target_node_label(target.as_deref());
        match run_flare_models_on_node(&app, target.as_deref(), &args, Duration::from_secs(60))
            .await
        {
            Ok((ok, stdout, stderr)) => {
                if !ok {
                    all_ok = false;
                }
                results.push(json!({
                    "node": label,
                    "ok": ok,
                    "stdout": stdout.trim(),
                    "stderr": stderr.trim(),
                }));
            }
            Err(err) => {
                all_ok = false;
                results.push(json!({
                    "node": label,
                    "ok": false,
                    "error": err,
                }));
            }
        }
    }
    app.invalidate_cores().await;
    app.record_audit(
        "cores",
        json!({
            "event": "cores_removed",
            "key": key,
            "spec": spec,
            "clear_default": req.clear_default,
            "ok": all_ok,
            "results": results,
        }),
    )
    .await;
    Ok(Json(json!({
        "spec": spec,
        "ok": all_ok,
        "results": results,
    })))
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct CoreGcRequest {
    prune: bool,
    downloads: bool,
    /// Target nodes (empty runs on the controller only).
    nodes: Vec<String>,
    /// When true, validate all guards and return the planned per-node commands and current cache
    /// totals without acquiring the fleet lease, invoking `flare models gc`, or auditing.
    dry_run: bool,
}

/// Reclaim unused FLARE core storage via `flare models gc [--prune] [--downloads] --json`.
pub(super) async fn gc_cores(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<Json, ApiError> {
    let req: CoreGcRequest = body(&bytes)?;
    let valid_nodes = validate_and_dedup_nodes(&app, &req.nodes)?;
    let _lease = if req.dry_run {
        None
    } else {
        Some(
            app.fleet_lease
                .try_acquire("cores", "core cache gc")
                .map_err(|h| {
                    ApiError(
                        StatusCode::CONFLICT,
                        format!("fleet is busy: {} ({})", h.owner, h.reason),
                    )
                })?,
        )
    };
    if req.prune || req.downloads {
        // Fail closed if Orbit cannot be queried when destructive flags are set.
        let ls = app.ls().await.map_err(|e| {
            ApiError(
                StatusCode::CONFLICT,
                format!(
                    "cannot verify running groups before pruning core cache: {}",
                    e.0
                ),
            )
        })?;
        let mut active: Vec<String> = ls
            .nodes
            .iter()
            .flat_map(|n| &n.groups)
            .filter(|g| g.running)
            .map(|g| g.name.clone())
            .collect();
        active.sort();
        active.dedup();
        if !active.is_empty() {
            return Err(ApiError(
                StatusCode::CONFLICT,
                format!(
                    "cannot prune core cache while group(s) are running: {}",
                    active.join(", ")
                ),
            ));
        }
    }
    // Always refuse GC on nodes with an active Ignition build (even default GC without --prune).
    ensure_ignition_idle_on_nodes(&app, &valid_nodes, "garbage-collect core cache")?;
    let mut args = vec!["models".into(), "gc".into(), "--json".into()];
    if req.prune {
        args.push("--prune".into());
    }
    if req.downloads {
        args.push("--downloads".into());
    }
    let targets: Vec<Option<String>> = if valid_nodes.is_empty() {
        vec![None]
    } else {
        valid_nodes.into_iter().map(Some).collect()
    };
    if req.dry_run {
        let mut cmd_parts = vec!["flare".to_owned()];
        cmd_parts.extend(args.clone());
        let cmd_str = crate::util::shell_join(&cmd_parts);
        let cores_doc = app.cores().await.ok();
        let mut target_previews = Vec::with_capacity(targets.len());
        for target in &targets {
            let label = target_node_label(target.as_deref());
            let (cached_cores, cached_bytes, unverified_cores, free_bytes) = cores_doc
                .as_ref()
                .and_then(|doc| {
                    doc.nodes.iter().find(|n| {
                        if target.is_some() {
                            n.name == label
                        } else {
                            n.name == label || crate::sys::is_local_node(&n.name)
                        }
                    })
                })
                .map(|n| {
                    let bytes: u64 = n.cores.iter().map(|c| c.bytes).sum();
                    let unverified = n.cores.iter().filter(|c| !c.verified).count();
                    (
                        Some(n.cores.len()),
                        Some(bytes),
                        Some(unverified),
                        n.free_bytes,
                    )
                })
                .unwrap_or((None, None, None, None));
            target_previews.push(json!({
                "node": label,
                "command": cmd_str,
                "cached_cores": cached_cores,
                "cached_bytes": cached_bytes,
                "unverified_cores": unverified_cores,
                "free_bytes": free_bytes,
            }));
        }
        let mut warnings = Vec::new();
        if let Some(holder) = app.fleet_lease.current() {
            warnings.push(format!(
                "fleet is currently busy: {} ({}); confirm will be blocked until it finishes",
                holder.owner, holder.reason
            ));
        }
        return Ok(Json(json!({
            "dry_run": true,
            "action": "cores_gc",
            "prune": req.prune,
            "downloads": req.downloads,
            "targets": target_previews,
            "warnings": warnings,
        })));
    }
    let mut results = Vec::with_capacity(targets.len());
    let mut all_ok = true;
    for target in targets {
        let label = target_node_label(target.as_deref());
        match run_flare_models_on_node(&app, target.as_deref(), &args, Duration::from_secs(120))
            .await
        {
            Ok((ok, stdout, stderr)) => {
                if !ok {
                    all_ok = false;
                }
                let report: Value = serde_json::from_str(&stdout).unwrap_or(Value::Null);
                results.push(json!({
                    "node": label,
                    "ok": ok,
                    "report": report,
                    "stderr": stderr.trim(),
                }));
            }
            Err(err) => {
                all_ok = false;
                results.push(json!({
                    "node": label,
                    "ok": false,
                    "error": err,
                }));
            }
        }
    }
    app.invalidate_cores().await;
    app.record_audit(
        "cores",
        json!({
            "event": "cores_gc",
            "key": key,
            "prune": req.prune,
            "downloads": req.downloads,
            "ok": all_ok,
            "results": results,
        }),
    )
    .await;
    Ok(Json(json!({
        "prune": req.prune,
        "downloads": req.downloads,
        "ok": all_ok,
        "results": results,
    })))
}
