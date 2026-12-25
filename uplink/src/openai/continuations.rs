//! HTTP/2 (`h2c`) gRPC pass-through proxy for `flare.continuations.v1.ContinuationService`
//! (`flare code`) and dual HTTP/1.1 + HTTP/2 (`h2c`) server loop on the dedicated `:7979`
//! OpenAI/inference listener.

use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::task::{Context, Poll};

use axum::http::Version;
use http_body::{Body as HttpBody, Frame};
use http_body_util::{BodyExt, Full};
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto::Builder as AutoServerBuilder;
use hyper_util::server::graceful::GracefulShutdown;
use hyper_util::service::TowerToHyperService;

use super::proxy::{
    RouteKind, extract_hotswap_caller, parse_upstream_http_url, rank_active_alias_targets,
    rank_post_wake_targets, rank_targets, upstream_request_target,
};
use super::*;

pub(super) const MAX_CONTINUATION_ENTRIES: usize = 2048;
pub(super) const CONTINUATION_IDLE_TTL: Duration = Duration::from_secs(3600);
pub(super) const GRPC_CONTINUATIONS_PREFIX: &str = "/flare.continuations.v1.ContinuationService/";

/// Bounded buffer limit for unary requests and frame 1 peeking on streaming RPCs (64 MiB).
const MAX_GRPC_FIRST_FRAME_BYTES: usize = 64 * 1024 * 1024;
/// Bounded timeout for reading a unary gRPC body or frame 1 of a streaming RPC.
const GRPC_INITIAL_READ_TIMEOUT: Duration = Duration::from_secs(30);
/// HTTP/2 server limits on `:7979` to bound per-connection memory and stream fan-out.
const HTTP2_MAX_CONCURRENT_STREAMS: u32 = 256;
const HTTP2_MAX_HEADER_LIST_SIZE: u32 = 64 * 1024;
/// Bounded per-frame tap limit when inspecting downstream response metadata frames (16 MiB).
const MAX_TAP_FRAME_BYTES: usize = 16 * 1024 * 1024;
const MAX_CONTINUATION_ID_LEN: usize = 256;

// Standard gRPC status codes (RFC / gRPC PROTOCOL-HTTP2).
pub(super) const GRPC_STATUS_INVALID_ARGUMENT: u8 = 3;
pub(super) const GRPC_STATUS_DEADLINE_EXCEEDED: u8 = 4;
pub(super) const GRPC_STATUS_NOT_FOUND: u8 = 5;
pub(super) const GRPC_STATUS_RESOURCE_EXHAUSTED: u8 = 8;
pub(super) const GRPC_STATUS_FAILED_PRECONDITION: u8 = 9;
pub(super) const GRPC_STATUS_UNIMPLEMENTED: u8 = 12;
pub(super) const GRPC_STATUS_INTERNAL: u8 = 13;
pub(super) const GRPC_STATUS_UNAVAILABLE: u8 = 14;
pub(super) const GRPC_STATUS_UNAUTHENTICATED: u8 = 16;

#[derive(Clone, Debug)]
pub(super) struct ContinuationEntry {
    pub(super) group: String,
    pub(super) rank0_url: String,
    pub(super) instance_epoch: String,
    pub(super) last_seen: Instant,
}

/// Bounded in-memory LRU registry mapping continuation IDs to their owning rank-0 replica and
/// launch identity (`instance_epoch`). Uses an idle TTL refreshed on lookup and never holds its
/// `std::sync::Mutex` across `.await`.
#[derive(Default)]
pub(super) struct ContinuationRegistry {
    entries: Mutex<HashMap<String, ContinuationEntry>>,
}

impl ContinuationRegistry {
    fn prune_expired(map: &mut HashMap<String, ContinuationEntry>, now: Instant) {
        map.retain(|_, v| now.saturating_duration_since(v.last_seen) < CONTINUATION_IDLE_TTL);
    }

    pub(super) fn record(
        &self,
        id: String,
        group: String,
        rank0_url: String,
        instance_epoch: String,
    ) {
        if !is_valid_continuation_id(&id) {
            return;
        }
        let now = Instant::now();
        let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        Self::prune_expired(&mut map, now);
        if map.len() >= MAX_CONTINUATION_ENTRIES && !map.contains_key(&id) {
            let victim = map
                .iter()
                .min_by_key(|(_, v)| v.last_seen)
                .map(|(k, _)| k.clone());
            if let Some(k) = victim {
                map.remove(&k);
            }
        }
        map.insert(
            id,
            ContinuationEntry {
                group,
                rank0_url,
                instance_epoch,
                last_seen: now,
            },
        );
    }

    pub(super) fn lookup(&self, id: &str) -> Option<ContinuationEntry> {
        let now = Instant::now();
        let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let expired = map
            .get(id)
            .is_some_and(|v| now.saturating_duration_since(v.last_seen) >= CONTINUATION_IDLE_TTL);
        if expired {
            map.remove(id);
            return None;
        }
        let entry = map.get_mut(id)?;
        entry.last_seen = now;
        Some(entry.clone())
    }

    pub(super) fn remove(&self, id: &str) {
        self.entries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id);
    }

    #[cfg(test)]
    pub(super) fn entries_for_test(
        &self,
    ) -> std::sync::MutexGuard<'_, HashMap<String, ContinuationEntry>> {
        self.entries.lock().unwrap_or_else(|e| e.into_inner())
    }
}

fn is_valid_continuation_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= MAX_CONTINUATION_ID_LEN
        && id.bytes().all(|b| b.is_ascii_graphic())
}

// ---- Bounds-checked gRPC 5-byte framing & minimal protobuf wire-tag peeker ----

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum GrpcFramePeek<'a> {
    Uncompressed(&'a [u8]),
    Compressed,
}

/// Inspect the first gRPC 5-byte length-prefixed frame in `frame` without copying.
/// Returns `None` if the frame header or payload is truncated or the compression flag is invalid.
pub(super) fn peek_grpc_frame(frame: &[u8]) -> Option<GrpcFramePeek<'_>> {
    if frame.len() < 5 {
        return None;
    }
    let compressed = frame[0];
    let len = u32::from_be_bytes([frame[1], frame[2], frame[3], frame[4]]) as usize;
    let end = 5usize.checked_add(len)?;
    if frame.len() < end {
        return None;
    }
    match compressed {
        0 => Some(GrpcFramePeek::Uncompressed(&frame[5..end])),
        1 => Some(GrpcFramePeek::Compressed),
        _ => None,
    }
}

/// Decode a standard unsigned protobuf base-128 varint (at most 10 bytes), returning
/// `(value, next_pos)`. Rejects truncated or oversized (> 10 byte) varints without panicking.
fn read_varint(buf: &[u8], mut pos: usize) -> Option<(u64, usize)> {
    let mut val = 0u64;
    for shift in 0..10u32 {
        let byte = *buf.get(pos)?;
        pos += 1;
        // On the 10th byte only bit 0 is valid for a 64-bit varint.
        if shift == 9 && byte > 1 {
            return None;
        }
        val |= u64::from(byte & 0x7f) << (shift * 7);
        if (byte & 0x80) == 0 {
            return Some((val, pos));
        }
    }
    None
}

/// Walk all wire fields in a protobuf message slice, invoking `on_len_field(slice)` for every
/// length-delimited (wire type 2) occurrence matching `target_field`. Unknown fields (varint,
/// 64-bit, length-delimited, 32-bit) are skipped safely; malformed wire types or out-of-bounds
/// lengths abort cleanly and return `false`.
fn visit_len_fields<'a, F>(msg: &'a [u8], target_field: u32, mut on_len_field: F) -> bool
where
    F: FnMut(&'a [u8]),
{
    let mut pos = 0usize;
    while pos < msg.len() {
        let Some((key, next)) = read_varint(msg, pos) else {
            return false;
        };
        pos = next;
        let field_num = key >> 3;
        let wire_type = (key & 0x07) as u8;
        if field_num == 0 || field_num > u64::from(u32::MAX) {
            return false;
        }
        match wire_type {
            0 => {
                // Varint
                let Some((_, next)) = read_varint(msg, pos) else {
                    return false;
                };
                pos = next;
            }
            1 => {
                // 64-bit fixed
                let Some(end) = pos.checked_add(8) else {
                    return false;
                };
                if end > msg.len() {
                    return false;
                }
                pos = end;
            }
            2 => {
                // Length-delimited
                let Some((len_u64, next)) = read_varint(msg, pos) else {
                    return false;
                };
                let Ok(len) = usize::try_from(len_u64) else {
                    return false;
                };
                let Some(end) = next.checked_add(len) else {
                    return false;
                };
                if end > msg.len() {
                    return false;
                }
                if field_num as u32 == target_field {
                    on_len_field(&msg[next..end]);
                }
                pos = end;
            }
            5 => {
                // 32-bit fixed
                let Some(end) = pos.checked_add(4) else {
                    return false;
                };
                if end > msg.len() {
                    return false;
                }
                pos = end;
            }
            _ => return false,
        }
    }
    true
}

/// Extract the last non-empty valid UTF-8 string from length-delimited field `field_num`
/// (following protobuf merge last-wins semantics).
fn peek_string_field(msg: &[u8], field_num: u32) -> Option<String> {
    let mut found: Option<&[u8]> = None;
    if !visit_len_fields(msg, field_num, |slice| {
        found = Some(slice);
    }) {
        return None;
    }
    let slice = found?;
    let s = std::str::from_utf8(slice).ok()?;
    (!s.is_empty()).then(|| s.to_owned())
}

/// Peek direct field `1` (`continuation_id`) from `GetContinuationRequest`,
/// `DeleteContinuationRequest`, or `ContinuationInfo`.
pub(super) fn peek_continuation_id(msg: &[u8]) -> Option<String> {
    let id = peek_string_field(msg, 1)?;
    is_valid_continuation_id(&id).then_some(id)
}

/// Peek `continuation_id` from `CreateContinuation` response (`ContinuationInfo` field `1`,
/// with fallback to a wrapped `field 1 -> field 1` message if present).
fn peek_create_response_id(msg: &[u8]) -> Option<String> {
    if let Some(id) = peek_continuation_id(msg) {
        return Some(id);
    }
    let mut found: Option<String> = None;
    if !visit_len_fields(msg, 1, |sub| {
        if let Some(id) = peek_continuation_id(sub) {
            found = Some(id);
        }
    }) {
        return None;
    }
    found
}

/// Peek `AppendRequest` field `1` (`AppendHeader`) -> field `1` (`parent_continuation_id`).
pub(super) fn peek_append_parent_id(msg: &[u8]) -> Option<String> {
    let mut found: Option<String> = None;
    if !visit_len_fields(msg, 1, |header| {
        if let Some(id) = peek_continuation_id(header) {
            found = Some(id);
        }
    }) {
        return None;
    }
    found
}

/// Peek `AppendResponse` field `1` (`ContinuationInfo`) -> field `1` (`continuation_id`).
pub(super) fn peek_append_response_id(msg: &[u8]) -> Option<String> {
    let mut found: Option<String> = None;
    if !visit_len_fields(msg, 1, |info| {
        if let Some(id) = peek_continuation_id(info) {
            found = Some(id);
        }
    }) {
        return None;
    }
    found
}

/// Peek `SessionClientEvent` field `1` (`StartTurn`) -> field `1` (`parent_continuation_id`).
/// Returns `None` when `parent_continuation_id` is absent or empty (root turn).
pub(super) fn peek_session_start_parent_id(msg: &[u8]) -> Option<String> {
    let mut found: Option<String> = None;
    if !visit_len_fields(msg, 1, |start_turn| {
        if let Some(id) = peek_continuation_id(start_turn) {
            found = Some(id);
        }
    }) {
        return None;
    }
    found
}

/// Peek `SessionServerEvent` field `6` (`TurnCompleted`) -> field `1` (`ContinuationInfo`) ->
/// field `1` (`continuation_id`).
pub(super) fn peek_session_turn_completed_id(msg: &[u8]) -> Option<String> {
    let mut found: Option<String> = None;
    if !visit_len_fields(msg, 6, |turn_completed| {
        let _ = visit_len_fields(turn_completed, 1, |info| {
            if let Some(id) = peek_continuation_id(info) {
                found = Some(id);
            }
        });
    }) {
        return None;
    }
    found
}

// ---- gRPC header detection, percent-encoding, and Trailers-Only error helpers ----

pub(super) fn is_grpc_content_type(headers: &HeaderMap) -> bool {
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| {
            let trimmed = ct.trim();
            trimmed.len() >= 16
                && trimmed[..16].eq_ignore_ascii_case("application/grpc")
                && trimmed
                    .as_bytes()
                    .get(16)
                    .is_none_or(|&b| b == b'+' || b == b';')
        })
}

pub(super) fn is_grpc_request<B>(req: &axum::http::Request<B>) -> bool {
    is_grpc_content_type(req.headers()) || req.uri().path().starts_with(GRPC_CONTINUATIONS_PREFIX)
}

/// Percent-encode a `grpc-message` value per gRPC over HTTP/2 (`PROTOCOL-HTTP2`).
/// Escapes `%`, spaces, control characters, and non-ASCII bytes as `%XX` uppercase hex.
fn percent_encode_grpc_message(msg: &str) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(msg.len());
    for &b in msg.as_bytes() {
        if (0x21..=0x7E).contains(&b) && b != b'%' {
            out.push(b as char);
        } else {
            out.push('%');
            out.push(HEX[(b >> 4) as usize] as char);
            out.push(HEX[(b & 0x0f) as usize] as char);
        }
    }
    out
}

/// Build a valid gRPC Trailers-Only error response (`200 OK`, `content-type: application/grpc`,
/// `grpc-status`, percent-encoded `grpc-message`).
pub(super) fn grpc_error_response(code: u8, message: &str) -> Response {
    let encoded = percent_encode_grpc_message(message);
    let mut builder = Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/grpc")
        .header("grpc-status", code.to_string());
    if !encoded.is_empty() {
        builder = builder.header("grpc-message", encoded);
    }
    builder
        .body(Body::empty())
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

/// Translate an HTTP error `Response` returned by `ensure_hotswapped_group` or
/// `ensure_group_awake` into a valid gRPC Trailers-Only error response.
async fn http_error_response_to_grpc(resp: Response) -> Response {
    let status = resp.status();
    let grpc_code = match status {
        StatusCode::BAD_REQUEST => GRPC_STATUS_INVALID_ARGUMENT,
        StatusCode::UNAUTHORIZED => GRPC_STATUS_UNAUTHENTICATED,
        StatusCode::NOT_FOUND => GRPC_STATUS_NOT_FOUND,
        StatusCode::TOO_MANY_REQUESTS => GRPC_STATUS_RESOURCE_EXHAUSTED,
        StatusCode::GATEWAY_TIMEOUT | StatusCode::REQUEST_TIMEOUT => GRPC_STATUS_DEADLINE_EXCEEDED,
        StatusCode::SERVICE_UNAVAILABLE | StatusCode::BAD_GATEWAY => GRPC_STATUS_UNAVAILABLE,
        _ => GRPC_STATUS_INTERNAL,
    };
    let msg = match resp.into_body().collect().await {
        Ok(collected) => {
            let bytes = collected.to_bytes();
            serde_json::from_slice::<Value>(&bytes)
                .ok()
                .and_then(|v| {
                    v.get("error")
                        .and_then(|e| e.get("message"))
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                })
                .unwrap_or_else(|| format!("upstream routing failed ({status})"))
        }
        Err(_) => format!("upstream routing failed ({status})"),
    };
    grpc_error_response(grpc_code, &msg)
}

// ---- RPC classification & routing ----

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ContinuationRpc {
    GetCapabilities,
    CreateContinuation,
    GetContinuation,
    DeleteContinuation,
    Append,
    Session,
}

impl ContinuationRpc {
    fn from_method(method: &str) -> Option<Self> {
        match method {
            "GetCapabilities" => Some(Self::GetCapabilities),
            "CreateContinuation" => Some(Self::CreateContinuation),
            "GetContinuation" => Some(Self::GetContinuation),
            "DeleteContinuation" => Some(Self::DeleteContinuation),
            "Append" => Some(Self::Append),
            "Session" => Some(Self::Session),
            _ => None,
        }
    }

    fn is_streaming(self) -> bool {
        matches!(self, Self::Append | Self::Session)
    }
}

fn is_stripped_grpc_request_header(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "connection"
            | "keep-alive"
            | "proxy-connection"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "transfer-encoding"
            | "upgrade"
            | "host"
            | "content-length"
            | "expect"
            | "te"
            | "authorization"
            | "x-api-key"
            | "x-chaldea-model"
            | "origin"
            | "sec-fetch-site"
            | "sec-fetch-mode"
            | "sec-fetch-dest"
    )
}

fn is_stripped_grpc_response_header(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "connection"
            | "keep-alive"
            | "proxy-connection"
            | "transfer-encoding"
            | "upgrade"
            | "te"
            | "x-chaldea-group"
    )
}

fn active_text_targets(targets: &[RouteTarget]) -> Vec<RouteTarget> {
    targets
        .iter()
        .filter(|t| {
            t.model_meta
                .as_ref()
                .is_none_or(ModelMetadata::produces_text)
        })
        .cloned()
        .collect()
}

fn matches_continuation_replica(target: &RouteTarget, entry: &ContinuationEntry) -> bool {
    target.group == entry.group
        && target.url == entry.rank0_url
        && target.launch == entry.instance_epoch
}

async fn resolve_pinned_target(
    app: &Arc<App>,
    continuation_id: &str,
    extensions: &axum::http::Extensions,
    headers: &HeaderMap,
    uri: &axum::http::Uri,
) -> Result<Vec<RouteTarget>, Box<Response>> {
    let Some(entry) = app.openai.continuations.lookup(continuation_id) else {
        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
        return Err(Box::new(grpc_error_response(
            GRPC_STATUS_NOT_FOUND,
            "continuation not found",
        )));
    };
    let targets = collect_targets(app);
    let Some(live) = targets
        .into_iter()
        .find(|t| matches_continuation_replica(t, &entry))
    else {
        app.openai.continuations.remove(continuation_id);
        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
        return Err(Box::new(grpc_error_response(
            GRPC_STATUS_NOT_FOUND,
            "continuation expired after group restart or hotswap",
        )));
    };

    if live.sleeping && app.config.openai.hotswap.wake_sleeping_groups {
        let caller = extract_hotswap_caller(extensions, headers, uri);
        if let Err(err_resp) = ensure_group_awake(app, &live.group, caller).await {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return Err(Box::new(http_error_response_to_grpc(*err_resp).await));
        }
        let refreshed = collect_targets(app);
        let Some(awake) = refreshed
            .into_iter()
            .find(|t| matches_continuation_replica(t, &entry))
        else {
            app.openai.continuations.remove(continuation_id);
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return Err(Box::new(grpc_error_response(
                GRPC_STATUS_NOT_FOUND,
                "continuation expired after group restart or hotswap",
            )));
        };
        return Ok(vec![awake]);
    }
    Ok(vec![live])
}

async fn resolve_unpinned_targets(
    app: &Arc<App>,
    extensions: &axum::http::Extensions,
    headers: &HeaderMap,
    uri: &axum::http::Uri,
) -> Result<Vec<RouteTarget>, Box<Response>> {
    let explicit_model = headers
        .get("x-chaldea-model")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    let mut targets = collect_targets(app);
    let policy = resolve_policy_warm(app).await;

    let (requested_model, is_active_alias) = match explicit_model {
        Some(m) => {
            let is_alias = app
                .config
                .openai
                .effective_active_model_alias()
                .is_some_and(|alias| alias == m);
            (m, is_alias)
        }
        None => {
            if let Some(alias) = app.config.openai.effective_active_model_alias() {
                (alias.to_owned(), true)
            } else {
                let text_targets = active_text_targets(&targets);
                let distinct_models: BTreeSet<&str> =
                    text_targets.iter().map(|t| t.model.as_str()).collect();
                match distinct_models.len() {
                    1 => (
                        distinct_models
                            .into_iter()
                            .next()
                            .expect("sole active text model")
                            .to_owned(),
                        false,
                    ),
                    0 => {
                        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                        return Err(Box::new(grpc_error_response(
                            GRPC_STATUS_UNAVAILABLE,
                            "no active text model is currently serving",
                        )));
                    }
                    _ => {
                        let names: Vec<&str> = distinct_models.into_iter().collect();
                        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                        return Err(Box::new(grpc_error_response(
                            GRPC_STATUS_FAILED_PRECONDITION,
                            &format!(
                                "multiple text models are active ({}); set x-chaldea-model metadata or configure active_model_alias",
                                names.join(", ")
                            ),
                        )));
                    }
                }
            }
        }
    };

    let mapped_group = policy
        .as_ref()
        .and_then(|p| p.alias_target(&requested_model))
        .map(str::to_owned);
    let mut ranked = rank_targets(
        &targets,
        &requested_model,
        mapped_group.as_deref(),
        &app.openai.rr_counter,
    );
    if ranked.is_empty() && is_active_alias {
        ranked = rank_active_alias_targets(&targets, RouteKind::Chat, &app.openai.rr_counter);
        if ranked.is_empty() {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return Err(Box::new(grpc_error_response(
                GRPC_STATUS_UNAVAILABLE,
                "no active model is currently serving",
            )));
        }
    }
    if ranked.is_empty()
        && !is_active_alias
        && let Some(target_group) = policy
            .as_ref()
            .and_then(|p| p.resolve_target(app, &requested_model))
    {
        let caller = extract_hotswap_caller(extensions, headers, uri);
        if let Err(err_resp) =
            ensure_hotswapped_group(app, &target_group, &requested_model, caller).await
        {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return Err(Box::new(http_error_response_to_grpc(*err_resp).await));
        }
        targets = collect_targets(app);
        ranked = rank_targets(
            &targets,
            &requested_model,
            Some(target_group.as_str()),
            &app.openai.rr_counter,
        );
    }
    if ranked.is_empty() {
        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
        return Err(Box::new(grpc_error_response(
            GRPC_STATUS_NOT_FOUND,
            &format!("model '{requested_model}' is not currently served"),
        )));
    }

    if app.config.openai.hotswap.wake_sleeping_groups && ranked[0].sleeping {
        let caller = extract_hotswap_caller(extensions, headers, uri);
        let max_wakes = ranked.len();
        for _ in 0..max_wakes {
            if !ranked[0].sleeping {
                break;
            }
            let wake_group = ranked[0].group.clone();
            if let Err(err_resp) = ensure_group_awake(app, &wake_group, caller.clone()).await {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return Err(Box::new(http_error_response_to_grpc(*err_resp).await));
            }
            targets = collect_targets(app);
            ranked = rank_post_wake_targets(
                &targets,
                &requested_model,
                mapped_group.as_deref(),
                is_active_alias,
                RouteKind::Chat,
                &wake_group,
            );
            if ranked.is_empty() {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return Err(Box::new(grpc_error_response(
                    GRPC_STATUS_UNAVAILABLE,
                    &format!("group '{wake_group}' is no longer serving after wake"),
                )));
            }
            if ranked[0].group == wake_group {
                break;
            }
        }
    }

    Ok(ranked.into_iter().cloned().collect())
}

// ---- Request body framing helpers ----

async fn read_body_bounded(body: Body, max_bytes: usize) -> Result<Bytes, Box<Response>> {
    read_body_bounded_with_timeout(body, max_bytes, GRPC_INITIAL_READ_TIMEOUT).await
}

pub(super) async fn read_body_bounded_with_timeout(
    mut body: Body,
    max_bytes: usize,
    timeout: Duration,
) -> Result<Bytes, Box<Response>> {
    let read_fut = async {
        let mut out = Vec::new();
        while let Some(frame_res) = body.frame().await {
            let frame = frame_res.map_err(|err| {
                Box::new(grpc_error_response(
                    GRPC_STATUS_INVALID_ARGUMENT,
                    &format!("failed reading gRPC request body: {err}"),
                ))
            })?;
            if let Some(data) = frame.data_ref() {
                if out.len().saturating_add(data.len()) > max_bytes {
                    return Err(Box::new(grpc_error_response(
                        GRPC_STATUS_RESOURCE_EXHAUSTED,
                        "gRPC request frame exceeded maximum allowed size",
                    )));
                }
                out.extend_from_slice(data);
            }
        }
        Ok(Bytes::from(out))
    };
    tokio::time::timeout(timeout, read_fut).await.map_err(|_| {
        Box::new(grpc_error_response(
            GRPC_STATUS_DEADLINE_EXCEEDED,
            "timed out waiting for gRPC request body",
        ))
    })?
}

pub(super) struct FirstGrpcFrame {
    /// All bytes already read from the client stream (contains frame 1 plus any trailing bytes
    /// already received from frame 2+ so zero bytes are lost when replaying).
    prefix: Bytes,
    /// Remaining live request body stream.
    rest: Body,
}

async fn read_first_grpc_frame(
    body: Body,
    max_frame_bytes: usize,
) -> Result<FirstGrpcFrame, Box<Response>> {
    read_first_grpc_frame_with_timeout(body, max_frame_bytes, GRPC_INITIAL_READ_TIMEOUT).await
}

pub(super) async fn read_first_grpc_frame_with_timeout(
    mut body: Body,
    max_frame_bytes: usize,
    timeout: Duration,
) -> Result<FirstGrpcFrame, Box<Response>> {
    let read_fut = async {
        let mut buf = Vec::new();
        let mut expected_total: Option<usize> = None;

        loop {
            if expected_total.is_none() && buf.len() >= 5 {
                let msg_len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
                if msg_len > max_frame_bytes {
                    return Err(Box::new(grpc_error_response(
                        GRPC_STATUS_RESOURCE_EXHAUSTED,
                        "initial gRPC frame exceeded maximum allowed size",
                    )));
                }
                let total = 5usize.checked_add(msg_len).ok_or_else(|| {
                    Box::new(grpc_error_response(
                        GRPC_STATUS_RESOURCE_EXHAUSTED,
                        "initial gRPC frame length overflow",
                    ))
                })?;
                expected_total = Some(total);
            }
            if let Some(total) = expected_total
                && buf.len() >= total
            {
                return Ok(FirstGrpcFrame {
                    prefix: Bytes::from(buf),
                    rest: body,
                });
            }
            match body.frame().await {
                Some(Ok(frame)) => {
                    if let Some(data) = frame.data_ref() {
                        let cap = expected_total
                            .unwrap_or(5)
                            .max(max_frame_bytes.saturating_add(5));
                        // Guard against an unbounded chunk arriving before the 5-byte header or
                        // far beyond a single frame.
                        if buf.len().saturating_add(data.len()) > cap.saturating_add(1024 * 1024) {
                            return Err(Box::new(grpc_error_response(
                                GRPC_STATUS_RESOURCE_EXHAUSTED,
                                "initial gRPC frame chunk exceeded maximum allowed size",
                            )));
                        }
                        buf.extend_from_slice(data);
                    }
                }
                Some(Err(err)) => {
                    return Err(Box::new(grpc_error_response(
                        GRPC_STATUS_INVALID_ARGUMENT,
                        &format!("failed reading initial gRPC frame: {err}"),
                    )));
                }
                None => {
                    return Err(Box::new(grpc_error_response(
                        GRPC_STATUS_INVALID_ARGUMENT,
                        "truncated or missing initial gRPC frame",
                    )));
                }
            }
        }
    };
    tokio::time::timeout(timeout, read_fut).await.map_err(|_| {
        Box::new(grpc_error_response(
            GRPC_STATUS_DEADLINE_EXCEEDED,
            "timed out waiting for initial gRPC frame",
        ))
    })?
}

/// Upstream request body that replays buffered initial bytes (frame 1 + any coalesced bytes) and
/// then forwards all remaining frames live from the client `Body`.
struct ReplayGrpcBody {
    prefix: Option<Bytes>,
    rest: Body,
    _guard: Arc<ActiveStreamGuard>,
}

impl HttpBody for ReplayGrpcBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        if let Some(prefix) = self.prefix.take()
            && !prefix.is_empty()
        {
            return Poll::Ready(Some(Ok(Frame::data(prefix))));
        }
        Pin::new(&mut self.rest).poll_frame(cx)
    }
}

/// Abort-on-drop wrapper for the upstream HTTP/2 connection driver task so abrupt client
/// disconnects immediately tear down the upstream stream and release `ActiveStreamGuard`.
struct AbortOnDrop(tokio::task::JoinHandle<()>);
impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

// ---- Incremental zero-delay downstream gRPC frame tap ----

enum TapState {
    Header { buf: [u8; 5], len: usize },
    Payload { buf: Vec<u8>, remaining: usize },
    Skip { remaining: usize },
}

struct GrpcFrameTap {
    state: TapState,
}

impl Default for GrpcFrameTap {
    fn default() -> Self {
        Self {
            state: TapState::Header {
                buf: [0u8; 5],
                len: 0,
            },
        }
    }
}

impl GrpcFrameTap {
    fn feed<F>(&mut self, mut chunk: &[u8], mut on_uncompressed_frame: F)
    where
        F: FnMut(&[u8]),
    {
        while !chunk.is_empty() {
            match &mut self.state {
                TapState::Header { buf, len } => {
                    let take = (5 - *len).min(chunk.len());
                    buf[*len..*len + take].copy_from_slice(&chunk[..take]);
                    *len += take;
                    chunk = &chunk[take..];
                    if *len == 5 {
                        let compressed = buf[0];
                        let msg_len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
                        if msg_len == 0 {
                            if compressed == 0 {
                                on_uncompressed_frame(&[]);
                            }
                            self.state = TapState::Header {
                                buf: [0u8; 5],
                                len: 0,
                            };
                        } else if compressed == 0 && msg_len <= MAX_TAP_FRAME_BYTES {
                            self.state = TapState::Payload {
                                buf: Vec::with_capacity(msg_len.min(4096)),
                                remaining: msg_len,
                            };
                        } else {
                            self.state = TapState::Skip { remaining: msg_len };
                        }
                    }
                }
                TapState::Payload { buf, remaining } => {
                    let take = (*remaining).min(chunk.len());
                    buf.extend_from_slice(&chunk[..take]);
                    *remaining -= take;
                    chunk = &chunk[take..];
                    if *remaining == 0 {
                        on_uncompressed_frame(buf);
                        self.state = TapState::Header {
                            buf: [0u8; 5],
                            len: 0,
                        };
                    }
                }
                TapState::Skip { remaining } => {
                    let take = (*remaining).min(chunk.len());
                    *remaining -= take;
                    chunk = &chunk[take..];
                    if *remaining == 0 {
                        self.state = TapState::Header {
                            buf: [0u8; 5],
                            len: 0,
                        };
                    }
                }
            }
        }
    }
}

#[allow(dead_code)]
enum GrpcLifecycleGuard {
    Streaming(Arc<ActiveStreamGuard>),
    Unary(InflightGuard),
}

/// Downstream Axum response body wrapping an upstream HTTP/2 `Incoming` body, preserving both
/// `DATA` frames and `TRAILERS` frames verbatim while tapping continuation IDs without buffering.
struct GrpcResponseBody<S> {
    upstream: hyper::body::Incoming,
    rpc: ContinuationRpc,
    registry: Arc<ContinuationRegistry>,
    group: String,
    rank0_url: String,
    instance_epoch: String,
    tap: GrpcFrameTap,
    pending_register_id: Option<String>,
    pending_delete_id: Option<String>,
    saw_trailers: bool,
    finished: bool,
    errors_total: Arc<AtomicU64>,
    _send_request: S,
    _conn_driver: AbortOnDrop,
    _guard: GrpcLifecycleGuard,
}

impl<S: Unpin> HttpBody for GrpcResponseBody<S> {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        if this.finished {
            return Poll::Ready(None);
        }
        match Pin::new(&mut this.upstream).poll_frame(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    let rpc = this.rpc;
                    let registry = &this.registry;
                    let group = &this.group;
                    let rank0_url = &this.rank0_url;
                    let instance_epoch = &this.instance_epoch;
                    let pending_register_id = &mut this.pending_register_id;
                    this.tap.feed(data, |msg| match rpc {
                        ContinuationRpc::CreateContinuation => {
                            if let Some(id) = peek_create_response_id(msg) {
                                *pending_register_id = Some(id);
                            }
                        }
                        ContinuationRpc::Append => {
                            if let Some(id) = peek_append_response_id(msg) {
                                *pending_register_id = Some(id);
                            }
                        }
                        ContinuationRpc::Session => {
                            if let Some(id) = peek_session_turn_completed_id(msg) {
                                registry.record(
                                    id,
                                    group.clone(),
                                    rank0_url.clone(),
                                    instance_epoch.clone(),
                                );
                            }
                        }
                        ContinuationRpc::GetCapabilities
                        | ContinuationRpc::GetContinuation
                        | ContinuationRpc::DeleteContinuation => {}
                    });
                } else if let Some(trailers) = frame.trailers_ref() {
                    this.saw_trailers = true;
                    let status_str = trailers
                        .get("grpc-status")
                        .and_then(|v| v.to_str().ok())
                        .map(str::trim);
                    if status_str == Some("0")
                        && let Some(id) = this.pending_register_id.take()
                    {
                        this.registry.record(
                            id,
                            this.group.clone(),
                            this.rank0_url.clone(),
                            this.instance_epoch.clone(),
                        );
                    }
                    if matches!(status_str, Some("0" | "5"))
                        && let Some(del_id) = this.pending_delete_id.take()
                    {
                        this.registry.remove(&del_id);
                    }
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(err))) => {
                this.finished = true;
                this.errors_total.fetch_add(1, Ordering::Relaxed);
                if !this.saw_trailers {
                    let mut trailers = HeaderMap::new();
                    trailers.insert(
                        "grpc-status",
                        HeaderValue::from_static("14"), // UNAVAILABLE
                    );
                    let encoded =
                        percent_encode_grpc_message(&format!("upstream gRPC stream error: {err}"));
                    if let Ok(hv) = HeaderValue::from_str(&encoded) {
                        trailers.insert("grpc-message", hv);
                    }
                    return Poll::Ready(Some(Ok(Frame::trailers(trailers))));
                }
                Poll::Ready(None)
            }
            Poll::Ready(None) => {
                this.finished = true;
                Poll::Ready(None)
            }
        }
    }
}

// ---- Upstream HTTP/2 (h2c) connect & dispatch ----

async fn connect_first_h2c_target<'a>(
    app: &App,
    ranked: &'a [RouteTarget],
) -> Result<
    (
        &'a RouteTarget,
        TcpStream,
        String,
        u16,
        String,
        InflightGuard,
    ),
    Box<Response>,
> {
    let connect_timeout =
        Duration::from_secs(app.config.openai.connect_timeout_seconds.clamp(1, 60));
    let mut last_err: Option<(u8, String)> = None;

    for candidate in ranked {
        let (raw_host, port, base_path) = match parse_upstream_http_url(&candidate.url) {
            Ok(parts) => parts,
            Err(msg) => {
                last_err = Some((GRPC_STATUS_UNAVAILABLE, msg));
                continue;
            }
        };
        let host = app.openai.resolve_orbit_host(app, &raw_host).await;
        let inflight_guard = app.openai.acquire_inflight(&candidate.group);
        match tokio::time::timeout(connect_timeout, TcpStream::connect((host.as_str(), port))).await
        {
            Ok(Ok(stream)) => {
                let _ = stream.set_nodelay(true);
                return Ok((candidate, stream, host, port, base_path, inflight_guard));
            }
            Ok(Err(err)) => {
                last_err = Some((
                    GRPC_STATUS_UNAVAILABLE,
                    format!(
                        "cannot connect to upstream {} ({host}:{port}): {err}",
                        candidate.group
                    ),
                ));
            }
            Err(_) => {
                last_err = Some((
                    GRPC_STATUS_DEADLINE_EXCEEDED,
                    format!(
                        "timed out connecting to upstream {} ({host}:{port})",
                        candidate.group
                    ),
                ));
            }
        }
    }

    let (code, msg) = last_err.unwrap_or_else(|| {
        (
            GRPC_STATUS_UNAVAILABLE,
            "no reachable upstream replica".to_owned(),
        )
    });
    Err(Box::new(grpc_error_response(code, &msg)))
}

fn build_upstream_grpc_request<B>(
    host: &str,
    port: u16,
    base_path: &str,
    method: &str,
    incoming_headers: &HeaderMap,
    body: B,
) -> Result<hyper::Request<B>, Box<Response>> {
    let incoming_path = format!("{GRPC_CONTINUATIONS_PREFIX}{method}");
    let target_path = upstream_request_target(base_path, &incoming_path);
    let authority = format_host_header(host, port);
    let uri = format!("http://{authority}{target_path}");

    let mut req = hyper::Request::builder()
        .method(Method::POST)
        .uri(&uri)
        .version(Version::HTTP_2);

    let mut has_content_type = false;
    for (k, v) in incoming_headers {
        let name = k.as_str();
        if is_stripped_grpc_request_header(name) {
            continue;
        }
        if name.eq_ignore_ascii_case("content-type") {
            has_content_type = true;
        }
        req = req.header(k.clone(), v.clone());
    }
    if !has_content_type {
        req = req.header(header::CONTENT_TYPE, "application/grpc");
    }
    req = req.header(header::TE, "trailers");
    req.body(body).map_err(|err| {
        Box::new(grpc_error_response(
            GRPC_STATUS_INTERNAL,
            &format!("failed building upstream gRPC request: {err}"),
        ))
    })
}

struct UpstreamGrpcSession<S> {
    send_request: S,
    conn_driver: AbortOnDrop,
    guard: GrpcLifecycleGuard,
}

fn build_downstream_grpc_response<S: Unpin + Send + 'static>(
    app: &App,
    target: &RouteTarget,
    rpc: ContinuationRpc,
    pending_delete_id: Option<String>,
    upstream_resp: hyper::Response<hyper::body::Incoming>,
    session: UpstreamGrpcSession<S>,
) -> Response {
    let status = upstream_resp.status();
    let initial_grpc_status = upstream_resp
        .headers()
        .get("grpc-status")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_owned());

    // Handle Trailers-Only OK or NOT_FOUND on DeleteContinuation immediately before building body.
    if matches!(initial_grpc_status.as_deref(), Some("0" | "5"))
        && let Some(ref del_id) = pending_delete_id
    {
        app.openai.continuations.remove(del_id);
    }

    let mut resp_builder = Response::builder().status(status);
    for (k, v) in upstream_resp.headers() {
        if is_stripped_grpc_response_header(k.as_str()) {
            continue;
        }
        resp_builder = resp_builder.header(k.clone(), v.clone());
    }

    let body = GrpcResponseBody {
        upstream: upstream_resp.into_body(),
        rpc,
        registry: app.openai.continuations.clone(),
        group: target.group.clone(),
        rank0_url: target.url.clone(),
        instance_epoch: target.launch.clone(),
        tap: GrpcFrameTap::default(),
        pending_register_id: None,
        pending_delete_id: if initial_grpc_status.is_some() {
            None
        } else {
            pending_delete_id
        },
        saw_trailers: initial_grpc_status.is_some(),
        finished: false,
        errors_total: app.openai.errors_total.clone(),
        _send_request: session.send_request,
        _conn_driver: session.conn_driver,
        _guard: session.guard,
    };

    let mut resp = resp_builder.body(Body::new(body)).unwrap_or_else(|_| {
        grpc_error_response(
            GRPC_STATUS_INTERNAL,
            "failed to build downstream gRPC response",
        )
    });
    if let Ok(hv) = HeaderValue::from_str(&target.group) {
        resp.headers_mut().insert("x-chaldea-group", hv);
    }
    resp
}

pub(super) async fn proxy_continuations_grpc(
    State(app): State<Arc<App>>,
    AxumPath(method): AxumPath<String>,
    request: Request,
) -> Response {
    app.openai.requests_total.fetch_add(1, Ordering::Relaxed);
    app.openai.touch_activity();

    let Some(rpc) = ContinuationRpc::from_method(&method) else {
        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
        return grpc_error_response(
            GRPC_STATUS_UNIMPLEMENTED,
            &format!("unknown ContinuationService method '{method}'"),
        );
    };

    let (parts, body) = request.into_parts();
    let extensions = parts.extensions;
    let headers = parts.headers;
    let uri = parts.uri;

    if rpc.is_streaming() {
        let first = match read_first_grpc_frame(body, MAX_GRPC_FIRST_FRAME_BYTES).await {
            Ok(f) => f,
            Err(err_resp) => {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return *err_resp;
            }
        };

        let pinned_id: Option<String> = match peek_grpc_frame(&first.prefix) {
            Some(GrpcFramePeek::Uncompressed(msg)) => match rpc {
                ContinuationRpc::Append => match peek_append_parent_id(msg) {
                    Some(id) => Some(id),
                    None => {
                        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                        return grpc_error_response(
                            GRPC_STATUS_NOT_FOUND,
                            "continuation not found",
                        );
                    }
                },
                ContinuationRpc::Session => peek_session_start_parent_id(msg),
                _ => None,
            },
            Some(GrpcFramePeek::Compressed) => None,
            None => {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return grpc_error_response(
                    GRPC_STATUS_INVALID_ARGUMENT,
                    "malformed initial gRPC frame",
                );
            }
        };

        let ranked = if let Some(ref cid) = pinned_id {
            match resolve_pinned_target(&app, cid, &extensions, &headers, &uri).await {
                Ok(r) => r,
                Err(err_resp) => return *err_resp,
            }
        } else {
            match resolve_unpinned_targets(&app, &extensions, &headers, &uri).await {
                Ok(r) => r,
                Err(err_resp) => return *err_resp,
            }
        };

        let (target, tcp_stream, host, port, base_path, inflight_guard) =
            match connect_first_h2c_target(&app, &ranked).await {
                Ok(conn) => conn,
                Err(err_resp) => {
                    app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                    return *err_resp;
                }
            };
        app.store.touch_group_activity(&target.group);

        let (mut send_request, conn) =
            match hyper::client::conn::http2::Builder::new(TokioExecutor::new())
                .adaptive_window(true)
                .handshake(TokioIo::new(tcp_stream))
                .await
            {
                Ok(pair) => pair,
                Err(err) => {
                    app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                    return grpc_error_response(
                        GRPC_STATUS_UNAVAILABLE,
                        &format!(
                            "HTTP/2 handshake with upstream {} failed: {err}",
                            target.group
                        ),
                    );
                }
            };
        let conn_driver = AbortOnDrop(tokio::spawn(async move {
            let _ = conn.await;
        }));

        app.openai.active_streams.fetch_add(1, Ordering::Relaxed);
        let active_guard = Arc::new(ActiveStreamGuard {
            active_streams: app.openai.active_streams.clone(),
            last_activity_ms: app.openai.last_activity_ms.clone(),
            store: app.store.clone(),
            group: target.group.clone(),
            touch_on_drop: true,
            group_inflight: inflight_guard,
        });

        let replay_body = ReplayGrpcBody {
            prefix: Some(first.prefix),
            rest: first.rest,
            _guard: active_guard.clone(),
        };
        let upstream_req = match build_upstream_grpc_request(
            &host,
            port,
            &base_path,
            &method,
            &headers,
            replay_body,
        ) {
            Ok(req) => req,
            Err(err_resp) => {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return *err_resp;
            }
        };

        let upstream_resp = match send_request.send_request(upstream_req).await {
            Ok(resp) => resp,
            Err(err) => {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return grpc_error_response(
                    GRPC_STATUS_UNAVAILABLE,
                    &format!("upstream gRPC request to {} failed: {err}", target.group),
                );
            }
        };

        return build_downstream_grpc_response(
            &app,
            target,
            rpc,
            None,
            upstream_resp,
            UpstreamGrpcSession {
                send_request,
                conn_driver,
                guard: GrpcLifecycleGuard::Streaming(active_guard),
            },
        );
    }

    // Unary RPC path: GetCapabilities, CreateContinuation, GetContinuation, DeleteContinuation.
    let req_bytes = match read_body_bounded(body, MAX_GRPC_FIRST_FRAME_BYTES).await {
        Ok(b) => b,
        Err(err_resp) => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return *err_resp;
        }
    };

    let pinned_id: Option<String> = match rpc {
        ContinuationRpc::GetContinuation | ContinuationRpc::DeleteContinuation => {
            match peek_grpc_frame(&req_bytes) {
                Some(GrpcFramePeek::Uncompressed(msg)) => match peek_continuation_id(msg) {
                    Some(id) => Some(id),
                    None => {
                        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                        return grpc_error_response(
                            GRPC_STATUS_NOT_FOUND,
                            "continuation not found",
                        );
                    }
                },
                Some(GrpcFramePeek::Compressed) => None,
                None => {
                    app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                    return grpc_error_response(
                        GRPC_STATUS_INVALID_ARGUMENT,
                        "malformed gRPC request frame",
                    );
                }
            }
        }
        _ => None,
    };

    let ranked = if let Some(ref cid) = pinned_id {
        match resolve_pinned_target(&app, cid, &extensions, &headers, &uri).await {
            Ok(r) => r,
            Err(err_resp) => return *err_resp,
        }
    } else {
        match resolve_unpinned_targets(&app, &extensions, &headers, &uri).await {
            Ok(r) => r,
            Err(err_resp) => return *err_resp,
        }
    };

    let (target, tcp_stream, host, port, base_path, inflight_guard) =
        match connect_first_h2c_target(&app, &ranked).await {
            Ok(conn) => conn,
            Err(err_resp) => {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return *err_resp;
            }
        };
    app.store.touch_group_activity(&target.group);

    let (mut send_request, conn) =
        match hyper::client::conn::http2::Builder::new(TokioExecutor::new())
            .adaptive_window(true)
            .handshake(TokioIo::new(tcp_stream))
            .await
        {
            Ok(pair) => pair,
            Err(err) => {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return grpc_error_response(
                    GRPC_STATUS_UNAVAILABLE,
                    &format!(
                        "HTTP/2 handshake with upstream {} failed: {err}",
                        target.group
                    ),
                );
            }
        };
    let conn_driver = AbortOnDrop(tokio::spawn(async move {
        let _ = conn.await;
    }));

    let upstream_req = match build_upstream_grpc_request(
        &host,
        port,
        &base_path,
        &method,
        &headers,
        Full::new(req_bytes),
    ) {
        Ok(req) => req,
        Err(err_resp) => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return *err_resp;
        }
    };

    let upstream_resp = match send_request.send_request(upstream_req).await {
        Ok(resp) => resp,
        Err(err) => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return grpc_error_response(
                GRPC_STATUS_UNAVAILABLE,
                &format!("upstream gRPC request to {} failed: {err}", target.group),
            );
        }
    };

    let pending_delete_id = (rpc == ContinuationRpc::DeleteContinuation)
        .then_some(pinned_id)
        .flatten();
    build_downstream_grpc_response(
        &app,
        target,
        rpc,
        pending_delete_id,
        upstream_resp,
        UpstreamGrpcSession {
            send_request,
            conn_driver,
            guard: GrpcLifecycleGuard::Unary(inflight_guard),
        },
    )
}

/// Serve the dedicated OpenAI/gRPC router on `listener` with HTTP/1.1 + HTTP/2 (`h2c`)
/// auto-detection, `ConnectInfo<SocketAddr>` injection, and graceful connection draining.
pub async fn serve_listener<F>(
    listener: tokio::net::TcpListener,
    router: Router,
    shutdown: F,
) -> std::io::Result<()>
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let mut builder = AutoServerBuilder::new(TokioExecutor::new());
    builder
        .http2()
        .adaptive_window(true)
        .max_concurrent_streams(HTTP2_MAX_CONCURRENT_STREAMS)
        .max_header_list_size(HTTP2_MAX_HEADER_LIST_SIZE);
    let graceful = GracefulShutdown::new();
    let mut shutdown = pin!(shutdown);

    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (stream, peer_addr): (TcpStream, SocketAddr) = match accepted {
                    Ok(pair) => pair,
                    Err(err) => {
                        tracing::warn!(error = %err, "OpenAI router accept failed");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                };
                let _ = stream.set_nodelay(true);
                let io = TokioIo::new(Box::pin(stream));
                let svc = TowerToHyperService::new(
                    router
                        .clone()
                        .layer(axum::Extension(axum::extract::ConnectInfo(peer_addr))),
                );
                let conn = builder.serve_connection_with_upgrades(io, svc).into_owned();
                let watched = graceful.watch(conn);
                tokio::spawn(async move {
                    let _ = watched.await;
                });
            }
            _ = shutdown.as_mut() => {
                drop(listener);
                break;
            }
        }
    }

    graceful.shutdown().await;
    Ok(())
}
