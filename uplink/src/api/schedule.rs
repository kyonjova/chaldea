//! Scheduled Quiet Hours / Off-Hours Unload & Auto-Resume routes.

use std::sync::Arc;

use axum::extract::{Extension, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::json;

use crate::quiet_hours::{self, QuietHoursConfig};

use super::{ApiError, App, Json, KeyName, body};

/// Inspect Quiet Hours schedule, timezone, active/next window, snooze, and last outcome.
pub(super) async fn get_quiet_hours(State(app): State<Arc<App>>) -> Json {
    Json(app.quiet_hours.snapshot())
}

/// Inspect live read-only NUT UPS telemetry and battery-protection countdown state (`GET /api/ups`).
pub(super) async fn get_ups(State(app): State<Arc<App>>) -> Json {
    Json(app.ups.snapshot())
}

/// Update and persist Quiet Hours schedule settings (live, no Uplink restart required).
pub(super) async fn update_quiet_hours(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<Json, ApiError> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct UpdateQuietHoursRequest {
        enabled: bool,
        days: Vec<quiet_hours::Weekday>,
        start_time: String,
        end_time: String,
        #[serde(default = "default_true")]
        stop_services: bool,
        #[serde(default)]
        purge_caches: bool,
        #[serde(default = "default_drain_timeout")]
        drain_timeout_seconds: u64,
        #[serde(default)]
        force_after_drain: bool,
        #[serde(default)]
        resume_mode: quiet_hours::ResumeMode,
        #[serde(default)]
        resume_groups: Vec<String>,
        #[serde(default)]
        resume_services: bool,
    }
    fn default_true() -> bool {
        true
    }
    fn default_drain_timeout() -> u64 {
        120
    }

    let req: UpdateQuietHoursRequest = serde_json::from_slice(&bytes)
        .map_err(|err| ApiError(StatusCode::BAD_REQUEST, format!("invalid JSON: {err}")))?;
    let next_cfg = QuietHoursConfig {
        enabled: req.enabled,
        days: req.days,
        start_time: req.start_time,
        end_time: req.end_time,
        stop_services: req.stop_services,
        purge_caches: req.purge_caches,
        drain_timeout_seconds: req.drain_timeout_seconds,
        force_after_drain: req.force_after_drain,
        resume_mode: req.resume_mode,
        resume_groups: req.resume_groups,
        resume_services: req.resume_services,
    };
    let saved = app
        .quiet_hours
        .update_config(next_cfg)
        .map_err(|e| ApiError(StatusCode::BAD_REQUEST, e))?;
    app.record_audit(
        "schedule",
        json!({
            "event": "quiet_hours_updated",
            "key": key,
            "enabled": saved.enabled,
            "days": saved.days,
            "start_time": saved.start_time,
            "end_time": saved.end_time,
            "stop_services": saved.stop_services,
            "purge_caches": saved.purge_caches,
            "resume_mode": saved.resume_mode.as_str(),
            "resume_groups": saved.resume_groups,
            "resume_services": saved.resume_services,
        }),
    )
    .await;
    Ok(Json(app.quiet_hours.snapshot()))
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct SnoozeRequest {
    /// `"skip_next"` (default) or `"clear"`.
    action: Option<String>,
}

/// Skip the current/next Quiet Hours window (one-shot "Skip tonight"), or clear an active snooze.
pub(super) async fn snooze_quiet_hours(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Result<Json, ApiError> {
    let req: SnoozeRequest = body(&bytes)?;
    let skip = match req.action.as_deref().map(str::trim) {
        None | Some("") | Some("skip_next") | Some("skip") | Some("snooze") => true,
        Some("clear") | Some("cancel") | Some("resume") => false,
        Some(other) => {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                format!("unsupported snooze action '{other}' (expected 'skip_next' or 'clear')"),
            ));
        }
    };
    let window_id = app
        .quiet_hours
        .set_snooze(skip)
        .map_err(|e| ApiError(StatusCode::CONFLICT, e))?;
    app.record_audit(
        "schedule",
        json!({
            "event": if skip { "quiet_hours_snoozed" } else { "quiet_hours_snooze_cleared" },
            "key": key,
            "window_id": window_id,
        }),
    )
    .await;
    Ok(Json(app.quiet_hours.snapshot()))
}

/// Immediately run a quiet-hours unload pass using the configured drain/service/cache settings.
pub(super) async fn run_quiet_hours_now(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
) -> Response {
    match quiet_hours::trigger_unload_now(app, key) {
        Ok(val) => (StatusCode::ACCEPTED, Json(val)).into_response(),
        Err((status, msg)) => ApiError(status, msg).into_response(),
    }
}
