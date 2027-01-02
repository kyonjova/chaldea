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
    RouteKind, extract_hotswap_caller, is_hop_by_hop_or_stripped, parse_upstream_http_url,
    rank_active_alias_targets, rank_post_wake_targets, rank_targets, upstream_request_target,
};
use super::*;

use chaldea_prism::grpc::{
    ContinuationRpc, GrpcFrameTap, HEADER_GRPC_ACCEPT_ENCODING, TapFrameEvent,
    percent_encode_grpc_message, validate_grpc_identity_encoding,
};
pub(super) use chaldea_prism::grpc::{
    GRPC_CONTINUATIONS_PREFIX, GRPC_STATUS_DEADLINE_EXCEEDED, GRPC_STATUS_FAILED_PRECONDITION,
    GRPC_STATUS_INTERNAL, GRPC_STATUS_INVALID_ARGUMENT, GRPC_STATUS_NOT_FOUND,
    GRPC_STATUS_RESOURCE_EXHAUSTED, GRPC_STATUS_UNAUTHENTICATED, GRPC_STATUS_UNAVAILABLE,
    GRPC_STATUS_UNIMPLEMENTED, GrpcFramePeek, is_grpc_content_type, peek_grpc_frame,
};
use chaldea_prism::headers::{
    HEADER_CHALDEA_GROUP, HEADER_CHALDEA_MODEL, single_content_type, strip_hop_by_hop_headers,
};
use chaldea_prism::proto::{
    ContinuationIdPeek, classify_request_continuation_id, is_valid_continuation_id,
    peek_create_response_id,
};
#[cfg(test)]
pub(super) use chaldea_prism::proto::{
    peek_append_parent_id, peek_continuation_id, peek_session_start_parent_id,
};
pub(super) use chaldea_prism::proto::{peek_append_response_id, peek_session_turn_completed_id};

pub(super) const MAX_CONTINUATION_ENTRIES: usize = 2048;
pub(super) const CONTINUATION_IDLE_TTL: Duration = Duration::from_secs(3600);

/// Bounded per-frame and unary body limit for gRPC `ContinuationService` requests and response taps (64 MiB).
const MAX_GRPC_FRAME_BYTES: usize = 64 * 1024 * 1024;
/// Bounded timeout for reading a unary gRPC body or frame 1 of a streaming RPC.
const GRPC_INITIAL_READ_TIMEOUT: Duration = Duration::from_secs(30);
/// Maximum upstream error payload bytes drained when mapping non-gRPC HTTP responses to gRPC status.
const MAX_NON_GRPC_ERROR_BODY_BYTES: usize = 4096;
/// Deadline for draining a non-gRPC HTTP error body from upstream.
const NON_GRPC_ERROR_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);
/// HTTP/2 server limits on `:7979` to bound per-connection memory and stream fan-out.
const HTTP2_MAX_CONCURRENT_STREAMS: u32 = 256;
const HTTP2_MAX_HEADER_LIST_SIZE: u32 = 64 * 1024;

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

    /// Optimistically record a newly produced continuation ID when parsed from a response `DATA`
    /// frame. Returns `Some(id)` when this call inserted a new entry (so callers can roll it back
    /// on non-zero trailers or stream failure), or `None` when the ID was invalid or already
    /// present in the registry.
    pub(super) fn record_optimistic(
        &self,
        id: String,
        group: String,
        rank0_url: String,
        instance_epoch: String,
    ) -> Option<String> {
        if !is_valid_continuation_id(&id) {
            return None;
        }
        let now = Instant::now();
        let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        Self::prune_expired(&mut map, now);
        if let Some(existing) = map.get_mut(&id) {
            if existing.group == group
                && existing.rank0_url == rank0_url
                && existing.instance_epoch == instance_epoch
            {
                existing.last_seen = now;
            }
            return None;
        }
        if map.len() >= MAX_CONTINUATION_ENTRIES {
            let victim = map
                .iter()
                .min_by_key(|(_, v)| v.last_seen)
                .map(|(k, _)| k.clone());
            if let Some(k) = victim {
                map.remove(&k);
            }
        }
        map.insert(
            id.clone(),
            ContinuationEntry {
                group,
                rank0_url,
                instance_epoch,
                last_seen: now,
            },
        );
        Some(id)
    }

    /// Evict `id` only if it is still mapped to the exact `(group, rank0_url, instance_epoch)`
    /// replica that optimistically recorded it.
    pub(super) fn rollback_if_owned(
        &self,
        id: &str,
        group: &str,
        rank0_url: &str,
        instance_epoch: &str,
    ) {
        let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = map.get(id)
            && entry.group == group
            && entry.rank0_url == rank0_url
            && entry.instance_epoch == instance_epoch
        {
            map.remove(id);
        }
    }

    #[cfg(test)]
    pub(super) fn entries_for_test(
        &self,
    ) -> std::sync::MutexGuard<'_, HashMap<String, ContinuationEntry>> {
        self.entries.lock().unwrap_or_else(|e| e.into_inner())
    }
}

// ---- gRPC request detection and Trailers-Only error helpers ----

pub(super) fn is_grpc_request<B>(req: &axum::http::Request<B>) -> bool {
    is_grpc_content_type(req.headers()) || req.uri().path().starts_with(GRPC_CONTINUATIONS_PREFIX)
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

/// Build a gRPC Trailers-Only `UNIMPLEMENTED` (`12`) response advertising `grpc-accept-encoding: identity`.
fn grpc_compression_unimplemented_response(message: &str) -> Response {
    let mut resp = grpc_error_response(GRPC_STATUS_UNIMPLEMENTED, message);
    resp.headers_mut().insert(
        HEADER_GRPC_ACCEPT_ENCODING,
        HeaderValue::from_static("identity"),
    );
    resp
}

async fn drain_bounded_body(
    mut body: hyper::body::Incoming,
    max_bytes: usize,
    timeout: Duration,
) -> Bytes {
    let read_fut = async {
        let mut out = Vec::new();
        while let Some(frame_res) = body.frame().await {
            let Ok(frame) = frame_res else {
                break;
            };
            if let Some(data) = frame.data_ref() {
                let remaining = max_bytes.saturating_sub(out.len());
                if remaining == 0 {
                    break;
                }
                let take = remaining.min(data.len());
                out.extend_from_slice(&data[..take]);
                if out.len() >= max_bytes {
                    break;
                }
            }
        }
        Bytes::from(out)
    };
    tokio::time::timeout(timeout, read_fut)
        .await
        .unwrap_or_default()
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

// ---- RPC header filtering & routing ----

fn active_text_targets(targets: &[RouteTarget]) -> Vec<RouteTarget> {
    targets
        .iter()
        .filter(|t| {
            t.model_meta
                .as_ref()
                .is_none_or(ModelMetadata::serves_chat_text)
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
) -> Result<(Vec<RouteTarget>, InflightGuard), Box<Response>> {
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
        let guard = app.openai.acquire_inflight(&awake.group);
        return Ok((vec![awake], guard));
    }
    let guard = app.openai.acquire_inflight(&live.group);
    Ok((vec![live], guard))
}

async fn resolve_unpinned_targets(
    app: &Arc<App>,
    extensions: &axum::http::Extensions,
    headers: &HeaderMap,
    uri: &axum::http::Uri,
) -> Result<(Vec<RouteTarget>, InflightGuard), Box<Response>> {
    let explicit_model = headers
        .get(HEADER_CHALDEA_MODEL)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    let policy = resolve_policy_warm(app).await;
    let mut targets = collect_targets(app);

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

    let guard = app.openai.acquire_inflight(&ranked[0].group);
    Ok((ranked.into_iter().cloned().collect(), guard))
}

// ---- Request body framing helpers ----

/// Incremental RAII reservation against `OpenAiRouterState::grpc_buffer_budget` in `64 KiB` quanta.
pub(super) struct GrpcBufferReservation {
    budget: Arc<tokio::sync::Semaphore>,
    reserved_quanta: u32,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
}

impl GrpcBufferReservation {
    fn new(budget: Arc<tokio::sync::Semaphore>) -> Self {
        Self {
            budget,
            reserved_quanta: 0,
            permit: None,
        }
    }

    fn reserve_up_to(&mut self, total_bytes: usize) -> Result<(), ()> {
        let needed_usize = total_bytes.div_ceil(GRPC_BUFFER_QUANTUM_BYTES);
        let needed = u32::try_from(needed_usize).map_err(|_| ())?;
        if needed <= self.reserved_quanta {
            return Ok(());
        }
        let delta = needed - self.reserved_quanta;
        let extra = self
            .budget
            .clone()
            .try_acquire_many_owned(delta)
            .map_err(|_| ())?;
        if let Some(ref mut existing) = self.permit {
            existing.merge(extra);
        } else {
            self.permit = Some(extra);
        }
        self.reserved_quanta = needed;
        Ok(())
    }
}

pub(super) struct UnaryGrpcBody {
    bytes: Bytes,
    permit: GrpcBufferReservation,
}

async fn read_body_bounded(
    body: Body,
    max_bytes: usize,
    budget: Arc<tokio::sync::Semaphore>,
) -> Result<UnaryGrpcBody, Box<Response>> {
    read_body_bounded_with_timeout(body, max_bytes, budget, GRPC_INITIAL_READ_TIMEOUT).await
}

pub(super) async fn read_body_bounded_with_timeout(
    mut body: Body,
    max_bytes: usize,
    budget: Arc<tokio::sync::Semaphore>,
    timeout: Duration,
) -> Result<UnaryGrpcBody, Box<Response>> {
    let read_fut = async {
        let mut out = Vec::new();
        let mut reservation = GrpcBufferReservation::new(budget);
        while let Some(frame_res) = body.frame().await {
            let frame = frame_res.map_err(|err| {
                Box::new(grpc_error_response(
                    GRPC_STATUS_INVALID_ARGUMENT,
                    &format!("failed reading gRPC request body: {err}"),
                ))
            })?;
            if let Some(data) = frame.data_ref() {
                let new_len = out.len().saturating_add(data.len());
                if new_len > max_bytes {
                    return Err(Box::new(grpc_error_response(
                        GRPC_STATUS_RESOURCE_EXHAUSTED,
                        "gRPC request frame exceeded maximum allowed size",
                    )));
                }
                if reservation.reserve_up_to(new_len).is_err() {
                    return Err(Box::new(grpc_error_response(
                        GRPC_STATUS_RESOURCE_EXHAUSTED,
                        "gRPC request buffer budget exhausted",
                    )));
                }
                out.extend_from_slice(data);
            }
        }
        Ok(UnaryGrpcBody {
            bytes: Bytes::from(out),
            permit: reservation,
        })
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
    /// Global buffer permit held until `prefix` is handed off to the upstream HTTP/2 writer.
    permit: GrpcBufferReservation,
}

async fn read_first_grpc_frame(
    body: Body,
    max_frame_bytes: usize,
    budget: Arc<tokio::sync::Semaphore>,
) -> Result<FirstGrpcFrame, Box<Response>> {
    read_first_grpc_frame_with_timeout(body, max_frame_bytes, budget, GRPC_INITIAL_READ_TIMEOUT)
        .await
}

pub(super) async fn read_first_grpc_frame_with_timeout(
    mut body: Body,
    max_frame_bytes: usize,
    budget: Arc<tokio::sync::Semaphore>,
    timeout: Duration,
) -> Result<FirstGrpcFrame, Box<Response>> {
    let read_fut = async {
        let mut buf = Vec::new();
        let mut expected_total: Option<usize> = None;
        let mut reservation = GrpcBufferReservation::new(budget);

        loop {
            if let Some(total) = expected_total
                && buf.len() >= total
            {
                return Ok(FirstGrpcFrame {
                    prefix: Bytes::from(buf),
                    rest: body,
                    permit: reservation,
                });
            }
            match body.frame().await {
                Some(Ok(frame)) => {
                    if let Some(data) = frame.data_ref() {
                        let new_len = buf.len().saturating_add(data.len());
                        if expected_total.is_none() && new_len >= 5 {
                            let mut hdr = [0u8; 5];
                            let from_buf = buf.len().min(5);
                            hdr[..from_buf].copy_from_slice(&buf[..from_buf]);
                            hdr[from_buf..].copy_from_slice(&data[..5 - from_buf]);
                            let msg_len =
                                u32::from_be_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
                            let total = 5usize.checked_add(msg_len).ok_or_else(|| {
                                Box::new(grpc_error_response(
                                    GRPC_STATUS_RESOURCE_EXHAUSTED,
                                    "initial gRPC frame length overflow",
                                ))
                            })?;
                            if total > max_frame_bytes {
                                return Err(Box::new(grpc_error_response(
                                    GRPC_STATUS_RESOURCE_EXHAUSTED,
                                    "initial gRPC frame exceeded maximum allowed size",
                                )));
                            }
                            expected_total = Some(total);
                        }
                        if new_len > max_frame_bytes {
                            return Err(Box::new(grpc_error_response(
                                GRPC_STATUS_RESOURCE_EXHAUSTED,
                                "initial gRPC frame exceeded maximum allowed size",
                            )));
                        }
                        if reservation.reserve_up_to(new_len).is_err() {
                            return Err(Box::new(grpc_error_response(
                                GRPC_STATUS_RESOURCE_EXHAUSTED,
                                "gRPC request buffer budget exhausted",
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
    prefix_permit: Option<GrpcBufferReservation>,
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
        if let Some(prefix) = self.prefix.take() {
            self.prefix_permit = None;
            if !prefix.is_empty() {
                return Poll::Ready(Some(Ok(Frame::data(prefix))));
            }
        }
        Pin::new(&mut self.rest).poll_frame(cx)
    }
}

/// Upstream HTTP/2 request body shared across streaming (`ReplayGrpcBody`) and unary
/// (`Full<Bytes>`) gRPC RPCs so both share one `h2c` handshake and dispatch path.
enum GrpcUpstreamBody {
    Streaming(ReplayGrpcBody),
    Unary(Full<Bytes>),
}

impl HttpBody for GrpcUpstreamBody {
    type Data = Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match self.get_mut() {
            Self::Streaming(body) => Pin::new(body).poll_frame(cx),
            Self::Unary(body) => Pin::new(body)
                .poll_frame(cx)
                .map_err(|never| match never {}),
        }
    }

    fn is_end_stream(&self) -> bool {
        match self {
            Self::Streaming(_) => false,
            Self::Unary(body) => body.is_end_stream(),
        }
    }

    fn size_hint(&self) -> http_body::SizeHint {
        match self {
            Self::Streaming(_) => http_body::SizeHint::default(),
            Self::Unary(body) => body.size_hint(),
        }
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
    /// Newly recorded continuation IDs from `CreateContinuation` / `Append` `DATA` frames that
    /// remain registered if the client disconnects before trailers, and roll back if trailers
    /// report a non-zero `grpc-status` or if the upstream stream fails / ends without trailers.
    optimistic_register_ids: Vec<String>,
    pending_delete_id: Option<String>,
    saw_trailers: bool,
    finished: bool,
    errors_total: Arc<AtomicU64>,
    _send_request: S,
    _conn_driver: AbortOnDrop,
    _guard: GrpcLifecycleGuard,
}

impl<S> GrpcResponseBody<S> {
    fn rollback_optimistic_ids(&mut self) {
        for id in self.optimistic_register_ids.drain(..) {
            self.registry.rollback_if_owned(
                &id,
                &self.group,
                &self.rank0_url,
                &self.instance_epoch,
            );
        }
    }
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
                    let optimistic_register_ids = &mut this.optimistic_register_ids;
                    this.tap.feed(data, |event| {
                        let TapFrameEvent::Uncompressed(msg) = event else {
                            return;
                        };
                        match rpc {
                            ContinuationRpc::CreateContinuation => {
                                if let Some(id) = peek_create_response_id(msg)
                                    && let Some(recorded) = registry.record_optimistic(
                                        id,
                                        group.clone(),
                                        rank0_url.clone(),
                                        instance_epoch.clone(),
                                    )
                                {
                                    optimistic_register_ids.push(recorded);
                                }
                            }
                            ContinuationRpc::Append => {
                                if let Some(id) = peek_append_response_id(msg)
                                    && let Some(recorded) = registry.record_optimistic(
                                        id,
                                        group.clone(),
                                        rank0_url.clone(),
                                        instance_epoch.clone(),
                                    )
                                {
                                    optimistic_register_ids.push(recorded);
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
                        }
                    });
                } else if let Some(trailers) = frame.trailers_ref() {
                    this.saw_trailers = true;
                    let status_str = trailers
                        .get("grpc-status")
                        .and_then(|v| v.to_str().ok())
                        .map(str::trim);
                    if status_str == Some("0") {
                        this.optimistic_register_ids.clear();
                    } else {
                        this.rollback_optimistic_ids();
                    }
                    if matches!(status_str, Some("0" | "5"))
                        && let Some(del_id) = this.pending_delete_id.take()
                    {
                        this.registry.remove(&del_id);
                    }
                    if status_str.is_none() {
                        this.errors_total.fetch_add(1, Ordering::Relaxed);
                        let mut patched = trailers.clone();
                        patched.insert("grpc-status", HeaderValue::from_static("14"));
                        let encoded = percent_encode_grpc_message(
                            "upstream gRPC trailers missing grpc-status",
                        );
                        if let Ok(hv) = HeaderValue::from_str(&encoded) {
                            patched.insert("grpc-message", hv);
                        }
                        return Poll::Ready(Some(Ok(Frame::trailers(patched))));
                    }
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(err))) => {
                this.finished = true;
                this.rollback_optimistic_ids();
                this.errors_total.fetch_add(1, Ordering::Relaxed);
                if !this.saw_trailers {
                    this.saw_trailers = true;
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
                if !this.saw_trailers {
                    this.saw_trailers = true;
                    this.rollback_optimistic_ids();
                    this.errors_total.fetch_add(1, Ordering::Relaxed);
                    let mut trailers = HeaderMap::new();
                    trailers.insert(
                        "grpc-status",
                        HeaderValue::from_static("14"), // UNAVAILABLE
                    );
                    let encoded =
                        percent_encode_grpc_message("upstream gRPC stream ended without trailers");
                    if let Ok(hv) = HeaderValue::from_str(&encoded) {
                        trailers.insert("grpc-message", hv);
                    }
                    return Poll::Ready(Some(Ok(Frame::trailers(trailers))));
                }
                Poll::Ready(None)
            }
        }
    }
}

// ---- Upstream HTTP/2 (h2c) connect & dispatch ----

async fn connect_first_h2c_target<'a>(
    app: &App,
    ranked: &'a [RouteTarget],
    initial_guard: InflightGuard,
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
    let connect_timeout = app.openai.effective_connect_timeout(app);
    let mut last_err: Option<(u8, String)> = None;
    let mut active_guard: Option<InflightGuard> = Some(initial_guard);

    for (idx, candidate) in ranked.iter().enumerate() {
        let candidate_guard = if idx == 0 {
            active_guard
                .take()
                .unwrap_or_else(|| app.openai.acquire_inflight(&candidate.group))
        } else {
            let next_guard = app.openai.acquire_inflight(&candidate.group);
            drop(active_guard.take());
            next_guard
        };
        let (logical_host, port, base_path) = match parse_upstream_http_url(&candidate.url) {
            Ok(parts) => parts,
            Err(msg) => {
                last_err = Some((GRPC_STATUS_UNAVAILABLE, msg));
                active_guard = Some(candidate_guard);
                continue;
            }
        };
        let connect_host = app.openai.resolve_orbit_host(app, &logical_host).await;
        match tokio::time::timeout(
            connect_timeout,
            TcpStream::connect((connect_host.as_str(), port)),
        )
        .await
        {
            Ok(Ok(stream)) => {
                let _ = stream.set_nodelay(true);
                return Ok((
                    candidate,
                    stream,
                    logical_host,
                    port,
                    base_path,
                    candidate_guard,
                ));
            }
            Ok(Err(err)) => {
                last_err = Some((
                    GRPC_STATUS_UNAVAILABLE,
                    format!(
                        "cannot connect to upstream {} ({connect_host}:{port}): {err}",
                        candidate.group
                    ),
                ));
                active_guard = Some(candidate_guard);
            }
            Err(_) => {
                last_err = Some((
                    GRPC_STATUS_DEADLINE_EXCEEDED,
                    format!(
                        "timed out connecting to upstream {} ({connect_host}:{port})",
                        candidate.group
                    ),
                ));
                active_guard = Some(candidate_guard);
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

    let mut cleaned = incoming_headers.clone();
    strip_hop_by_hop_headers(&mut cleaned);
    // Strip grpc-accept-encoding so upstream servers never negotiate compressed response frames.
    cleaned.remove(HEADER_GRPC_ACCEPT_ENCODING);
    let mut has_content_type = false;
    for (k, v) in &cleaned {
        let name = k.as_str();
        if is_hop_by_hop_or_stripped(name) {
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

async fn build_downstream_grpc_response<S: Unpin + Send + 'static>(
    app: &App,
    target: &RouteTarget,
    rpc: ContinuationRpc,
    pending_delete_id: Option<String>,
    upstream_resp: hyper::Response<hyper::body::Incoming>,
    session: UpstreamGrpcSession<S>,
) -> Response {
    let status = upstream_resp.status();
    if status != StatusCode::OK || !is_grpc_content_type(upstream_resp.headers()) {
        let body_bytes = drain_bounded_body(
            upstream_resp.into_body(),
            MAX_NON_GRPC_ERROR_BODY_BYTES,
            NON_GRPC_ERROR_DRAIN_TIMEOUT,
        )
        .await;
        drop(session);
        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
        let synthetic = Response::builder()
            .status(status)
            .body(Body::from(body_bytes))
            .unwrap_or_else(|_| status.into_response());
        return http_error_response_to_grpc(synthetic).await;
    }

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

    let mut resp_headers = upstream_resp.headers().clone();
    strip_hop_by_hop_headers(&mut resp_headers);
    resp_headers.remove(HEADER_CHALDEA_GROUP);

    let mut resp_builder = Response::builder().status(status);
    for (k, v) in &resp_headers {
        resp_builder = resp_builder.header(k.clone(), v.clone());
    }

    let body = GrpcResponseBody {
        upstream: upstream_resp.into_body(),
        rpc,
        registry: app.openai.continuations.clone(),
        group: target.group.clone(),
        rank0_url: target.url.clone(),
        instance_epoch: target.launch.clone(),
        tap: GrpcFrameTap::with_max_frame_bytes(MAX_GRPC_FRAME_BYTES),
        optimistic_register_ids: Vec::new(),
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
        resp.headers_mut().insert(HEADER_CHALDEA_GROUP, hv);
    }
    resp
}

enum InitialGrpcPayload {
    Streaming(FirstGrpcFrame),
    Unary(UnaryGrpcBody),
}

fn extract_pinned_continuation_id(
    rpc: ContinuationRpc,
    frame_bytes: &[u8],
) -> Result<Option<String>, Box<Response>> {
    let msg = match peek_grpc_frame(frame_bytes) {
        Some(GrpcFramePeek::Uncompressed(msg)) => msg,
        Some(GrpcFramePeek::Compressed) => {
            return Err(Box::new(grpc_compression_unimplemented_response(
                "compressed gRPC frames are not supported; use identity encoding",
            )));
        }
        None => {
            return Err(Box::new(grpc_error_response(
                GRPC_STATUS_INVALID_ARGUMENT,
                "malformed gRPC request frame",
            )));
        }
    };

    match classify_request_continuation_id(rpc, msg) {
        ContinuationIdPeek::Present(id) => Ok(Some(id)),
        ContinuationIdPeek::MalformedWire => Err(Box::new(grpc_error_response(
            GRPC_STATUS_INVALID_ARGUMENT,
            "malformed protobuf request payload",
        ))),
        ContinuationIdPeek::InvalidId => Err(Box::new(grpc_error_response(
            GRPC_STATUS_INVALID_ARGUMENT,
            "invalid continuation_id",
        ))),
        ContinuationIdPeek::AbsentOrEmpty => match rpc {
            ContinuationRpc::GetCapabilities
            | ContinuationRpc::CreateContinuation
            | ContinuationRpc::Append
            | ContinuationRpc::Session => Ok(None),
            ContinuationRpc::GetContinuation | ContinuationRpc::DeleteContinuation => {
                Err(Box::new(grpc_error_response(
                    GRPC_STATUS_NOT_FOUND,
                    "continuation not found",
                )))
            }
        },
    }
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

    if let Err(msg) = single_content_type(&headers) {
        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
        return grpc_error_response(GRPC_STATUS_INVALID_ARGUMENT, msg);
    }
    if !is_grpc_content_type(&headers) {
        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
        return grpc_error_response(
            GRPC_STATUS_INVALID_ARGUMENT,
            "Content-Type must be application/grpc",
        );
    }
    if let Err(msg) = validate_grpc_identity_encoding(&headers) {
        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
        return grpc_compression_unimplemented_response(msg);
    }

    let reading_guard = app.openai.acquire_grpc_reading();
    let max_grpc_bytes = app.config.openai.max_body_bytes.min(MAX_GRPC_FRAME_BYTES);
    let budget = app.openai.grpc_buffer_budget.clone();

    let payload = if rpc.is_streaming() {
        match read_first_grpc_frame(body, max_grpc_bytes, budget).await {
            Ok(first) => InitialGrpcPayload::Streaming(first),
            Err(err_resp) => {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return *err_resp;
            }
        }
    } else {
        match read_body_bounded(body, max_grpc_bytes, budget).await {
            Ok(unary) => InitialGrpcPayload::Unary(unary),
            Err(err_resp) => {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return *err_resp;
            }
        }
    };

    let peek_bytes = match &payload {
        InitialGrpcPayload::Streaming(first) => first.prefix.as_ref(),
        InitialGrpcPayload::Unary(unary) => unary.bytes.as_ref(),
    };
    let pinned_id = match extract_pinned_continuation_id(rpc, peek_bytes) {
        Ok(id) => id,
        Err(err_resp) => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return *err_resp;
        }
    };

    let (ranked, initial_guard) = if let Some(ref cid) = pinned_id {
        match resolve_pinned_target(&app, cid, &extensions, &headers, &uri).await {
            Ok(pair) => pair,
            Err(err_resp) => return *err_resp,
        }
    } else {
        match resolve_unpinned_targets(&app, &extensions, &headers, &uri).await {
            Ok(pair) => pair,
            Err(err_resp) => return *err_resp,
        }
    };
    // Per-group `initial_guard` now accounts for this request in `in_flight_activity()`.
    drop(reading_guard);

    let (target, tcp_stream, logical_host, port, base_path, inflight_guard) =
        match connect_first_h2c_target(&app, &ranked, initial_guard).await {
            Ok(conn) => conn,
            Err(err_resp) => {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return *err_resp;
            }
        };
    app.store.touch_group_activity(&target.group);

    let connect_timeout = app.openai.effective_connect_timeout(&app);
    let (mut send_request, conn) = match tokio::time::timeout(
        connect_timeout,
        hyper::client::conn::http2::Builder::new(TokioExecutor::new())
            .adaptive_window(true)
            .handshake(TokioIo::new(tcp_stream)),
    )
    .await
    {
        Ok(Ok(pair)) => pair,
        Ok(Err(err)) => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return grpc_error_response(
                GRPC_STATUS_UNAVAILABLE,
                &format!(
                    "HTTP/2 handshake with upstream {} failed: {err}",
                    target.group
                ),
            );
        }
        Err(_) => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return grpc_error_response(
                GRPC_STATUS_DEADLINE_EXCEEDED,
                &format!("HTTP/2 handshake with upstream {} timed out", target.group),
            );
        }
    };
    let conn_driver = AbortOnDrop(tokio::spawn(async move {
        let _ = conn.await;
    }));

    let (upstream_body, guard, unary_permit) = match payload {
        InitialGrpcPayload::Streaming(first) => {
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
                prefix_permit: Some(first.permit),
                rest: first.rest,
                _guard: active_guard.clone(),
            };
            (
                GrpcUpstreamBody::Streaming(replay_body),
                GrpcLifecycleGuard::Streaming(active_guard),
                None,
            )
        }
        InitialGrpcPayload::Unary(unary) => (
            GrpcUpstreamBody::Unary(Full::new(unary.bytes)),
            GrpcLifecycleGuard::Unary(inflight_guard),
            Some(unary.permit),
        ),
    };

    let upstream_req = match build_upstream_grpc_request(
        &logical_host,
        port,
        &base_path,
        &method,
        &headers,
        upstream_body,
    ) {
        Ok(req) => req,
        Err(err_resp) => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return *err_resp;
        }
    };

    let header_timeout = app.openai.effective_response_header_timeout(&app);
    let upstream_resp =
        match tokio::time::timeout(header_timeout, send_request.send_request(upstream_req)).await {
            Ok(Ok(resp)) => {
                drop(unary_permit);
                resp
            }
            Ok(Err(err)) => {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return grpc_error_response(
                    GRPC_STATUS_UNAVAILABLE,
                    &format!("upstream gRPC request to {} failed: {err}", target.group),
                );
            }
            Err(_) => {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return grpc_error_response(
                    GRPC_STATUS_DEADLINE_EXCEEDED,
                    &format!(
                        "timed out waiting for upstream gRPC response headers from {}",
                        target.group
                    ),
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
            guard,
        },
    )
    .await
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
