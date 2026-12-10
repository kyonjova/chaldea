//! On-demand `astrolabe` benchmark and fleet OS/firmware maintenance routes.

use std::convert::Infallible;
use std::sync::Arc;

use axum::extract::{Extension, State};
use axum::http::StatusCode;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use futures_util::{Stream, StreamExt};
use serde_json::json;
use tokio_stream::wrappers::BroadcastStream;

use crate::bench::{self, BenchError, BenchmarkRequest};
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
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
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
        .map(|(name, data)| Ok(Event::default().event(name).data(data)));
    Sse::new(events).keep_alive(KeepAlive::default())
}

impl From<MaintError> for ApiError {
    fn from(err: MaintError) -> Self {
        match err {
            MaintError::BadRequest(msg) => Self(StatusCode::BAD_REQUEST, msg),
            MaintError::Conflict(msg) => Self(StatusCode::CONFLICT, msg),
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
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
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
        .map(|(name, data)| Ok(Event::default().event(name).data(data)));
    Sse::new(events).keep_alive(KeepAlive::default())
}
