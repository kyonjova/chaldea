//! On-demand `astrolabe` benchmark and fleet OS/firmware maintenance routes.

use std::convert::Infallible;
use std::sync::Arc;

use crate::keys::KeyScope;

use axum::extract::{Extension, Path, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::sse::{Event, Sse};
use axum::response::{IntoResponse, Response};
use futures_util::Stream;
use serde_json::json;
use tokio::io::AsyncReadExt;

use crate::bench::{self, BenchError, BenchmarkRequest};
use crate::flare_update::{self, FlareUpdateSettings, StartFlareUpdateRequest, VerifyFlareRequest};
use crate::maint::{self, MaintError, RebootRequest, UpdateRequest};

use super::{ApiError, App, Json, KeyName, body, sse_job_stream};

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

impl From<BenchError> for ApiError {
    fn from(err: BenchError) -> Self {
        match err {
            BenchError::BadRequest(msg) => Self(StatusCode::BAD_REQUEST, msg),
            BenchError::Conflict(msg) => Self(StatusCode::CONFLICT, msg),
            BenchError::Unavailable(msg) => Self(StatusCode::SERVICE_UNAVAILABLE, msg),
        }
    }
}

pub(super) async fn start_benchmark(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<(StatusCode, Json), ApiError> {
    let req: BenchmarkRequest = body(&bytes)?;
    let run = bench::start(&app, req, &key).await?;
    Ok((StatusCode::ACCEPTED, Json(json!({"benchmark": run}))))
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

/// Download a generated Astrolabe benchmark artifact (e.g. Tetris HTML) as a sandboxed attachment.
pub(super) async fn download_benchmark_artifact(
    State(app): State<Arc<App>>,
    Path(name): Path<String>,
) -> Result<Response, ApiError> {
    let artifact_dir = app
        .config
        .astrolabe
        .effective_output_dir(&app.state_directory);
    let name_for_resolve = name.clone();
    let (path, _size) = tokio::task::spawn_blocking(move || {
        bench::resolve_artifact_path(&artifact_dir, &name_for_resolve)
    })
    .await
    .map_err(|err| {
        ApiError(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("artifact lookup failed: {err}"),
        )
    })?
    .map_err(|err| match err {
        bench::ArtifactError::InvalidName(msg) => ApiError(StatusCode::BAD_REQUEST, msg),
        bench::ArtifactError::NotFound(msg) => ApiError(StatusCode::NOT_FOUND, msg),
        bench::ArtifactError::TooLarge { bytes, max } => ApiError(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!("artifact exceeds size limit ({bytes} bytes > {max} bytes)"),
        ),
    })?;

    let file = tokio::fs::File::open(&path).await.map_err(|err| {
        if err.kind() == std::io::ErrorKind::NotFound {
            ApiError(
                StatusCode::NOT_FOUND,
                format!("artifact '{name}' not found"),
            )
        } else {
            ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("cannot open artifact: {err}"),
            )
        }
    })?;
    let mut bytes = Vec::new();
    file.take(bench::MAX_ARTIFACT_BYTES + 1)
        .read_to_end(&mut bytes)
        .await
        .map_err(|err| {
            ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("cannot read artifact: {err}"),
            )
        })?;
    if bytes.len() as u64 > bench::MAX_ARTIFACT_BYTES {
        return Err(ApiError(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!(
                "artifact exceeds size limit ({} bytes > {} bytes)",
                bytes.len(),
                bench::MAX_ARTIFACT_BYTES
            ),
        ));
    }

    let disposition = format!("attachment; filename=\"{name}\"");
    let mut resp = (StatusCode::OK, bytes).into_response();
    let headers = resp.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    headers.insert(
        header::CONTENT_DISPOSITION,
        HeaderValue::from_str(&disposition)
            .map_err(|_| ApiError(StatusCode::BAD_REQUEST, "invalid artifact filename".into()))?,
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static("sandbox"),
    );
    Ok(resp)
}

/// Server-sent `state` and `line` events for active/recent `astrolabe` benchmarks.
pub(super) async fn stream_benchmark(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    Extension(scope): Extension<KeyScope>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let rx = app.bench.subscribe();
    let (current, _) = app.bench.snapshot();
    sse_job_stream(
        &app,
        &key,
        scope,
        current,
        rx,
        bench::benchmark_event_to_json,
    )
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

pub(super) async fn clear_maintenance(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
) -> Result<Json, ApiError> {
    let cleared = app.maint.clear()?;
    if cleared {
        app.record_audit(
            "maintenance",
            json!({
                "event": "maintenance_cleared",
                "key": key,
            }),
        )
        .await;
    }
    Ok(Json(json!({ "cleared": cleared, "job": null })))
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
    let rx = app.maint.subscribe();
    sse_job_stream(
        &app,
        &key,
        scope,
        app.maint.snapshot(),
        rx,
        maint::event_to_json,
    )
}

pub(super) async fn get_flare_update(State(app): State<Arc<App>>) -> Json {
    let (config, job, parity) = app.flare_update.snapshot();
    Json(json!({
        "config": config.redacted(),
        "helper_installed": app.flare_update.helper_installed(),
        "job": job.map(|j| j.redacted()),
        "parity": parity.map(|p| p.redacted()),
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
    let saved_redacted = saved.redacted();
    app.record_audit(
        "maintenance",
        json!({
            "event": "flare_update_config_updated",
            "key": key,
            "core_repo_url": saved_redacted.core_repo_url,
            "core_branch": saved_redacted.core_branch,
            "update_recipes": saved_redacted.update_recipes,
            "recipes_nodes": saved_redacted.recipes_nodes.as_str(),
            "recipes_branch": saved_redacted.recipes_branch,
        }),
    )
    .await;
    Ok(Json(json!({ "config": saved_redacted })))
}

pub(super) async fn start_flare_update(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<(StatusCode, Json), ApiError> {
    let req: StartFlareUpdateRequest = body(&bytes)?;
    let job = flare_update::start_update(&app, &key, req).await?;
    Ok((StatusCode::ACCEPTED, Json(json!({ "job": job.redacted() }))))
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
    Ok(Json(json!({ "parity": parity.redacted() })))
}

pub(super) async fn cancel_flare_update(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
) -> Result<(StatusCode, Json), ApiError> {
    let job = app.flare_update.cancel(&key)?;
    Ok((StatusCode::ACCEPTED, Json(json!({ "job": job.redacted() }))))
}

pub(super) async fn clear_flare_update(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
) -> Result<Json, ApiError> {
    let cleared = app.flare_update.clear()?;
    if cleared {
        app.record_audit(
            "maintenance",
            json!({
                "event": "flare_update_cleared",
                "key": key,
            }),
        )
        .await;
    }
    Ok(Json(json!({ "cleared": cleared, "job": null })))
}

pub(super) async fn stream_flare_update(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    Extension(scope): Extension<KeyScope>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let rx = app.flare_update.subscribe();
    let (_, cur_job, _) = app.flare_update.snapshot();
    sse_job_stream(
        &app,
        &key,
        scope,
        cur_job.map(|j| j.redacted()),
        rx,
        flare_update::event_to_json,
    )
}
