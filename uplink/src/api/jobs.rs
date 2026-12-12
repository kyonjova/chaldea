//! On-demand `astrolabe` benchmark and fleet OS/firmware maintenance routes.

use std::convert::Infallible;
use std::sync::Arc;

use crate::keys::KeyScope;

use axum::extract::{Extension, State};
use axum::http::StatusCode;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use futures_util::{Stream, StreamExt};
use serde_json::json;
use tokio_stream::wrappers::BroadcastStream;

use crate::bench::{self, BenchError, BenchmarkRequest};
use crate::flare_update::{self, FlareUpdateSettings, StartFlareUpdateRequest, VerifyFlareRequest};
use crate::maint::{self, MaintError, RebootRequest, UpdateRequest};

use super::{ApiError, App, Json, KeyName, body};

pub(super) async fn get_benchmark(State(app): State<Arc<App>>) -> Json {
    let astrolabe_version = bench::version(&app.config.astrolabe.program).await;
    let (current, history) = app.bench.snapshot();
    Json(json!({
        "available": astrolabe_version.is_some(),
        "version": astrolabe_version,
        "program": app.config.astrolabe.program,
        "catalog": bench::catalog_metadata(),
        "current": current,
        "history": history,
    }))
}

pub(super) async fn start_benchmark(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Response {
    let req = match body::<BenchmarkRequest>(&bytes) {
        Ok(r) => r,
        Err(err) => return err.into_response(),
    };
    match bench::start(&app, req, &key).await {
        Ok(run) => (StatusCode::ACCEPTED, Json(json!({"benchmark": run}))).into_response(),
        Err(BenchError::BadRequest(e)) => ApiError(StatusCode::BAD_REQUEST, e).into_response(),
        Err(BenchError::Conflict(e)) => ApiError(StatusCode::CONFLICT, e).into_response(),
        Err(BenchError::Unavailable(e)) => {
            ApiError(StatusCode::SERVICE_UNAVAILABLE, e).into_response()
        }
    }
}

pub(super) async fn cancel_benchmark(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
) -> Response {
    match app.bench.cancel(&key) {
        Ok(run) => (StatusCode::ACCEPTED, Json(json!({"benchmark": run}))).into_response(),
        Err(err) => ApiError(StatusCode::CONFLICT, err).into_response(),
    }
}

/// Server-sent `state` and `line` events for active/recent `astrolabe` benchmarks.
pub(super) async fn stream_benchmark(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    Extension(scope): Extension<KeyScope>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let slot = app.acquire_sse_slot(&key, scope == KeyScope::Admin)?;
    let rx = app.bench.subscribe();
    let (current, _) = app.bench.snapshot();
    let initial = current.map(|run| ("state", json!(run).to_string()));
    let later = BroadcastStream::new(rx)
        .filter_map(|res| async move { res.ok() })
        .map(|ev| {
            let (name, val) = bench::benchmark_event_to_json(&ev);
            (name, val.to_string())
        });
    let events = futures_util::stream::iter(initial)
        .chain(later)
        .map(move |(name, data)| {
            let _hold = &slot;
            Ok(Event::default().event(name).data(data))
        });
    Ok(Sse::new(events).keep_alive(KeepAlive::default()))
}

impl From<MaintError> for ApiError {
    fn from(err: MaintError) -> Self {
        match err {
            MaintError::BadRequest(msg) => Self(StatusCode::BAD_REQUEST, msg),
            MaintError::Conflict(msg) => Self(StatusCode::CONFLICT, msg),
            MaintError::TooManyRequests(msg) => Self(StatusCode::TOO_MANY_REQUESTS, msg),
        }
    }
}

pub(super) async fn get_maintenance(State(app): State<Arc<App>>) -> Json {
    Json(json!({ "job": app.maint.snapshot() }))
}

pub(super) async fn start_maintenance_update(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<(StatusCode, Json), ApiError> {
    let req: UpdateRequest = body(&bytes)?;
    let job = maint::start_update(&app, &key, req).await?;
    Ok((StatusCode::ACCEPTED, Json(json!({ "job": job }))))
}

pub(super) async fn confirm_maintenance_reboot(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<(StatusCode, Json), ApiError> {
    let req: RebootRequest = body(&bytes)?;
    let job = maint::confirm_reboot(&app, &key, req).await?;
    Ok((StatusCode::ACCEPTED, Json(json!({ "job": job }))))
}

pub(super) async fn request_maintenance_shutdown(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<(StatusCode, Json), ApiError> {
    let req: RebootRequest = body(&bytes)?;
    let job = maint::request_shutdown(&app, &key, req).await?;
    Ok((StatusCode::ACCEPTED, Json(json!({ "job": job }))))
}

pub(super) async fn dismiss_maintenance_reboot(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
) -> Result<Json, ApiError> {
    let job = app.maint.dismiss()?;
    app.record_audit(
        "maintenance",
        json!({
            "event": "maintenance_reboot_dismissed",
            "key": key,
            "job": job.id,
        }),
    )
    .await;
    Ok(Json(json!({ "job": job })))
}

pub(super) async fn cancel_maintenance(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
) -> Result<(StatusCode, Json), ApiError> {
    let job = app.maint.cancel(&key)?;
    Ok((StatusCode::ACCEPTED, Json(json!({ "job": job }))))
}

pub(super) async fn stream_maintenance(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    Extension(scope): Extension<KeyScope>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let slot = app.acquire_sse_slot(&key, scope == KeyScope::Admin)?;
    let rx = app.maint.subscribe();
    let initial = app
        .maint
        .snapshot()
        .map(|job| ("state", json!(job).to_string()));
    let later = BroadcastStream::new(rx)
        .filter_map(|res| async move { res.ok() })
        .map(|ev| {
            let (name, val) = maint::event_to_json(&ev);
            (name, val.to_string())
        });
    let events = futures_util::stream::iter(initial)
        .chain(later)
        .map(move |(name, data)| {
            let _hold = &slot;
            Ok(Event::default().event(name).data(data))
        });
    Ok(Sse::new(events).keep_alive(KeepAlive::default()))
}

pub(super) async fn get_flare_update(State(app): State<Arc<App>>) -> Json {
    let (config, job, parity) = app.flare_update.snapshot();
    Json(json!({
        "config": config,
        "helper_installed": app.flare_update.helper_installed(),
        "job": job,
        "parity": parity,
    }))
}

pub(super) async fn update_flare_update_config(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<Json, ApiError> {
    let req = FlareUpdateSettings::from_strict_json(&bytes)
        .map_err(|e| ApiError(StatusCode::BAD_REQUEST, e))?;
    let saved = app
        .flare_update
        .update_settings(req)
        .map_err(|e| ApiError(StatusCode::BAD_REQUEST, e))?;
    app.record_audit(
        "maintenance",
        json!({
            "event": "flare_update_config_updated",
            "key": key,
            "core_repo_url": saved.core_repo_url,
            "core_branch": saved.core_branch,
            "update_recipes": saved.update_recipes,
            "recipes_nodes": saved.recipes_nodes.as_str(),
            "recipes_branch": saved.recipes_branch,
        }),
    )
    .await;
    Ok(Json(json!({ "config": saved })))
}

pub(super) async fn start_flare_update(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<(StatusCode, Json), ApiError> {
    let req: StartFlareUpdateRequest = body(&bytes)?;
    let job = flare_update::start_update(&app, &key, req).await?;
    Ok((StatusCode::ACCEPTED, Json(json!({ "job": job }))))
}

pub(super) async fn verify_flare_update(
    State(app): State<Arc<App>>,
    Extension(scope): Extension<KeyScope>,
    bytes: axum::body::Bytes,
) -> Result<Json, ApiError> {
    let req: VerifyFlareRequest = if bytes.is_empty() {
        VerifyFlareRequest::default()
    } else {
        body(&bytes)?
    };
    if req.has_remote_override() && scope != KeyScope::Admin {
        return Err(ApiError(
            StatusCode::FORBIDDEN,
            "overriding remote repo or branch on verify requires an admin-scoped API key"
                .to_owned(),
        ));
    }
    let parity = flare_update::verify_fleet_parity(&app, req).await?;
    Ok(Json(json!({ "parity": parity })))
}

pub(super) async fn cancel_flare_update(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
) -> Result<(StatusCode, Json), ApiError> {
    let job = app.flare_update.cancel(&key)?;
    Ok((StatusCode::ACCEPTED, Json(json!({ "job": job }))))
}

pub(super) async fn stream_flare_update(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    Extension(scope): Extension<KeyScope>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let slot = app.acquire_sse_slot(&key, scope == KeyScope::Admin)?;
    let rx = app.flare_update.subscribe();
    let (_, cur_job, _) = app.flare_update.snapshot();
    let initial = cur_job.map(|job| ("state", json!(job).to_string()));
    let later = BroadcastStream::new(rx)
        .filter_map(|res| async move { res.ok() })
        .map(|ev| {
            let (name, val) = flare_update::event_to_json(&ev);
            (name, val.to_string())
        });
    let events = futures_util::stream::iter(initial)
        .chain(later)
        .map(move |(name, data)| {
            let _hold = &slot;
            Ok(Event::default().event(name).data(data))
        });
    Ok(Sse::new(events).keep_alive(KeepAlive::default()))
}
