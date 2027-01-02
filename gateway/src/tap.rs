//! Two-body streaming tap (`PassthroughTapBody`, `GrpcTapBody`, `SseTransformBody`),
//! non-destructive `BufferedOrSpilled` JSON reader, usage extraction, and RAII `Drop`
//! finalization (`RequestLogFinalizer` + `ActiveStreamGuard`).

use std::borrow::Cow;
use std::collections::VecDeque;
use std::fmt;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use chaldea_prism::grpc::{ContinuationRpc, GRPC_STATUS_UNIMPLEMENTED};
use chaldea_prism::proto::{
    SessionServerEventKind, parse_append_response, parse_continuation_response,
    parse_session_server_event_kind,
};
use http::HeaderMap;
use http_body::{Body as HttpBody, Frame};
use http_body_util::BodyExt;
use serde::Deserialize;
use serde_json::{Map, Value};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::metrics::{AdmissionRejectionReason, GatewayMetrics, MalformedRequestReason};
use crate::prefix::apply_model_prefix;
use crate::store::logs::clamp_model_chars;
use crate::store::{LogHandle, RequestLogEvent, now_unix_ms};

/// Granularity of global buffered-body memory-budget semaphore permits (64 KiB per permit).
pub const BODY_BUDGET_PERMIT_BYTES: usize = 64 * 1024;
/// Maximum buffered size for non-streaming JSON responses before spilling zero-copy (2 MiB).
pub const MAX_JSON_BUFFER_BYTES: usize = 2 * 1024 * 1024;
/// Maximum buffered size for catalog JSON responses requiring prefix rewriting (16 MiB).
pub const MAX_CATALOG_JSON_BUFFER_BYTES: usize = 16 * 1024 * 1024;
/// Maximum line length buffered by `SseTransformBody` before spilling raw (256 KiB).
pub const MAX_SSE_LINE_BYTES: usize = 256 * 1024;
/// Maximum per-frame payload bytes accepted on streaming gRPC `Append` / `Session` requests (64 MiB).
pub const MAX_GRPC_FRAME_BYTES: usize = 64 * 1024 * 1024;
/// Per-frame idle read deadline when buffering upstream JSON/catalog responses.
pub const RESPONSE_BODY_FRAME_TIMEOUT: Duration = Duration::from_secs(60);
/// Aggregate read deadline when buffering upstream JSON/catalog responses.
pub const RESPONSE_BODY_TOTAL_TIMEOUT: Duration = Duration::from_secs(300);
/// Actionable gRPC error message returned when compressed gRPC frames are rejected.
pub const GRPC_COMPRESSED_NOT_SUPPORTED_MSG: &str =
    "compressed gRPC frames are not supported; use identity encoding";
/// Maximum valid protobuf field number (`2^29 - 1`).
const MAX_PROTO_FIELD_NUMBER: u32 = (1u32 << 29) - 1;
/// Maximum UTF-8 characters stored from a gRPC `SessionServerEvent::Error` detail.
const MAX_SESSION_ERROR_DETAIL_CHARS: usize = 256;

/// Compute the number of 64 KiB permits required to hold `bytes`.
#[inline]
pub fn permits_for_bytes(bytes: usize) -> u32 {
    if bytes == 0 {
        0
    } else {
        u32::try_from(bytes.div_ceil(BODY_BUDGET_PERMIT_BYTES)).unwrap_or(u32::MAX)
    }
}

/// Error returned when [`BodyBudget`] cannot satisfy a permit request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BudgetExhausted;

/// Unified process-wide memory budget for buffered HTTP/gRPC request bodies,
/// buffered JSON/catalog responses, and gRPC response frame taps.
///
/// Tracks quantized 64 KiB semaphore permits alongside exact live reserved bytes in
/// `GatewayMetrics` (`chaldea_gateway_body_budget_used_bytes` / `_limit_bytes`).
#[derive(Clone)]
pub struct BodyBudget {
    semaphore: Arc<Semaphore>,
    total_permits: u32,
    limit_bytes: usize,
    metrics: Arc<GatewayMetrics>,
}

impl BodyBudget {
    pub fn new(limit_bytes: usize, metrics: Arc<GatewayMetrics>) -> Self {
        let total_permits_usize = limit_bytes
            .div_ceil(BODY_BUDGET_PERMIT_BYTES)
            .clamp(1, Semaphore::MAX_PERMITS);
        let total_permits = u32::try_from(total_permits_usize).unwrap_or(u32::MAX);
        metrics.set_body_budget_limit_bytes(limit_bytes as u64);
        Self {
            semaphore: Arc::new(Semaphore::new(total_permits_usize)),
            total_permits,
            limit_bytes,
            metrics,
        }
    }

    pub fn limit_bytes(&self) -> usize {
        self.limit_bytes
    }

    pub fn total_permits(&self) -> u32 {
        self.total_permits
    }

    pub fn available_permits(&self) -> usize {
        self.semaphore.available_permits()
    }

    /// Non-blocking permit growth to cover `new_total_bytes`.
    pub fn try_grow_permit(
        &self,
        slot: &mut Option<BodyBudgetPermit>,
        new_total_bytes: usize,
    ) -> Result<(), BudgetExhausted> {
        if new_total_bytes == 0 {
            return Ok(());
        }
        if new_total_bytes > self.limit_bytes {
            return Err(BudgetExhausted);
        }
        let needed_permits = permits_for_bytes(new_total_bytes);
        if needed_permits > self.total_permits {
            return Err(BudgetExhausted);
        }
        let held_permits = slot.as_ref().map_or(0, BodyBudgetPermit::held_permits);
        if needed_permits > held_permits {
            let delta = needed_permits - held_permits;
            let acquired = Arc::clone(&self.semaphore)
                .try_acquire_many_owned(delta)
                .map_err(|_| BudgetExhausted)?;
            self.merge_acquired(slot, acquired, delta);
        }
        if let Some(permit) = slot.as_mut()
            && new_total_bytes > permit.reserved_bytes()
        {
            permit.set_reserved_bytes(new_total_bytes)?;
        }
        Ok(())
    }

    /// Async permit growth waiting up to `wait_timeout` for semaphore capacity.
    pub async fn acquire_grow_permit(
        &self,
        slot: &mut Option<BodyBudgetPermit>,
        new_total_bytes: usize,
        wait_timeout: Duration,
    ) -> Result<(), BudgetExhausted> {
        if new_total_bytes == 0 {
            return Ok(());
        }
        if new_total_bytes > self.limit_bytes {
            return Err(BudgetExhausted);
        }
        let needed_permits = permits_for_bytes(new_total_bytes);
        if needed_permits > self.total_permits {
            return Err(BudgetExhausted);
        }
        let held_permits = slot.as_ref().map_or(0, BodyBudgetPermit::held_permits);
        if needed_permits > held_permits {
            let delta = needed_permits - held_permits;
            let acquired = tokio::time::timeout(
                wait_timeout,
                Arc::clone(&self.semaphore).acquire_many_owned(delta),
            )
            .await
            .map_err(|_| BudgetExhausted)?
            .map_err(|_| BudgetExhausted)?;
            self.merge_acquired(slot, acquired, delta);
        }
        if let Some(permit) = slot.as_mut()
            && new_total_bytes > permit.reserved_bytes()
        {
            permit.set_reserved_bytes(new_total_bytes)?;
        }
        Ok(())
    }

    /// Adjust a held permit's reservation after an in-memory body rewrite (for example,
    /// catalog model-prefix rewriting or stream-usage injection).
    ///
    /// Fails closed with [`BudgetExhausted`] if the rewritten payload requires additional
    /// permits that are unavailable or exceeds `limit_bytes`, leaving existing reservations
    /// intact for RAII `Drop` cleanup.
    pub fn update_reserved_bytes(
        &self,
        slot: &mut Option<BodyBudgetPermit>,
        new_bytes: usize,
    ) -> Result<(), BudgetExhausted> {
        self.try_grow_permit(slot, new_bytes)?;
        if let Some(permit) = slot.as_mut() {
            permit.set_reserved_bytes(new_bytes)?;
        }
        Ok(())
    }

    fn merge_acquired(
        &self,
        slot: &mut Option<BodyBudgetPermit>,
        acquired: OwnedSemaphorePermit,
        delta_permits: u32,
    ) {
        match slot.as_mut() {
            Some(existing) => {
                existing.permit.merge(acquired);
                existing.held_permits = existing.held_permits.saturating_add(delta_permits);
            }
            None => {
                *slot = Some(BodyBudgetPermit {
                    permit: acquired,
                    held_permits: delta_permits,
                    reserved_bytes: 0,
                    limit_bytes: self.limit_bytes,
                    metrics: Arc::clone(&self.metrics),
                });
            }
        }
    }
}

/// RAII lease on [`BodyBudget`] permits and exact live reserved bytes.
pub struct BodyBudgetPermit {
    permit: OwnedSemaphorePermit,
    held_permits: u32,
    reserved_bytes: usize,
    limit_bytes: usize,
    metrics: Arc<GatewayMetrics>,
}

impl BodyBudgetPermit {
    pub fn held_permits(&self) -> u32 {
        self.held_permits
    }

    pub fn capacity_bytes(&self) -> usize {
        (self.held_permits as usize).saturating_mul(BODY_BUDGET_PERMIT_BYTES)
    }

    pub fn reserved_bytes(&self) -> usize {
        self.reserved_bytes
    }

    /// Update the live reserved byte gauge while holding this permit.
    ///
    /// Fails closed with [`BudgetExhausted`] when `new_bytes` exceeds the permit's
    /// granted capacity (`held_permits * BODY_BUDGET_PERMIT_BYTES`) or `limit_bytes`
    /// rather than silently clamping under-accounted memory.
    pub fn set_reserved_bytes(&mut self, new_bytes: usize) -> Result<(), BudgetExhausted> {
        if new_bytes > self.capacity_bytes() || new_bytes > self.limit_bytes {
            return Err(BudgetExhausted);
        }
        if new_bytes > self.reserved_bytes {
            self.metrics
                .add_body_budget_used_bytes((new_bytes - self.reserved_bytes) as u64);
            self.reserved_bytes = new_bytes;
        } else if new_bytes < self.reserved_bytes {
            self.metrics
                .sub_body_budget_used_bytes((self.reserved_bytes - new_bytes) as u64);
            self.reserved_bytes = new_bytes;
        }
        Ok(())
    }
}

impl Drop for BodyBudgetPermit {
    fn drop(&mut self) {
        if self.reserved_bytes > 0 {
            self.metrics
                .sub_body_budget_used_bytes(self.reserved_bytes as u64);
        }
    }
}

/// RAII guard tracking currently open streaming responses in `chaldea_gateway_active_streams`.
pub struct ActiveStreamGuard {
    metrics: Arc<GatewayMetrics>,
}

impl ActiveStreamGuard {
    pub fn new(metrics: Arc<GatewayMetrics>) -> Self {
        metrics.inc_active_streams();
        Self { metrics }
    }
}

impl Drop for ActiveStreamGuard {
    fn drop(&mut self) {
        self.metrics.dec_active_streams();
    }
}

/// Normalized token usage extracted from JSON, SSE, or gRPC frames.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExtractedUsage {
    pub prompt_tokens: Option<i64>,
    pub completion_tokens: Option<i64>,
    pub total_tokens: Option<i64>,
    pub cached_tokens: Option<i64>,
    pub reasoning_tokens: Option<i64>,
}

/// RAII finalizer that records Prometheus metrics and enqueues one `RequestLogEvent`
/// into `LogHandle` (at most once) when the request completes or the body is dropped.
pub struct RequestLogFinalizer {
    pub request_id: String,
    pub cluster_id: String,
    pub started_at_ms: i64,
    pub started_instant: Instant,
    pub key_id: String,
    pub key_name_snapshot: Option<String>,
    pub endpoint: &'static str,
    pub protocol: &'static str,
    pub requested_model: Option<String>,
    pub served_model: Option<String>,
    pub chaldea_group: Option<String>,
    pub streaming: bool,
    pub status: u16,
    pub error_code: Option<String>,
    pub ttft_ms: Option<i64>,
    pub usage: ExtractedUsage,
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub media_kind: Option<&'static str>,
    pub media_meta_json: Option<String>,
    pub logs: LogHandle,
    pub metrics: Arc<GatewayMetrics>,
    pub completed: bool,
    pub emitted: bool,
}

impl RequestLogFinalizer {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        request_id: String,
        started_at_ms: i64,
        started_instant: Instant,
        key_id: String,
        key_name: String,
        endpoint: &'static str,
        protocol: &'static str,
        media_kind: Option<&'static str>,
        logs: LogHandle,
        metrics: Arc<GatewayMetrics>,
    ) -> Self {
        Self {
            request_id,
            cluster_id: "default".to_owned(),
            started_at_ms,
            started_instant,
            key_id,
            key_name_snapshot: Some(key_name),
            endpoint,
            protocol,
            requested_model: None,
            served_model: None,
            chaldea_group: None,
            streaming: false,
            status: 200,
            error_code: None,
            ttft_ms: None,
            usage: ExtractedUsage::default(),
            bytes_in: 0,
            bytes_out: 0,
            media_kind,
            media_meta_json: None,
            logs,
            metrics,
            completed: false,
            emitted: false,
        }
    }

    pub fn fail(&mut self, status: u16, error_code: impl Into<String>) {
        self.status = status;
        self.error_code = Some(error_code.into());
        self.completed = true;
        self.emit();
    }

    pub fn suppress_drop_emit(&mut self) {
        self.completed = true;
        self.emitted = true;
    }

    pub fn mark_ttft_if_unset(&mut self) {
        if self.ttft_ms.is_none() {
            let ms = i64::try_from(self.started_instant.elapsed().as_millis()).unwrap_or(i64::MAX);
            self.ttft_ms = Some(ms);
        }
    }

    pub fn emit(&mut self) {
        if self.emitted {
            return;
        }
        self.completed = true;
        self.emitted = true;
        let ended_at_ms = now_unix_ms();
        let duration_ms =
            i64::try_from(self.started_instant.elapsed().as_millis()).unwrap_or(i64::MAX);
        emit_event_and_metrics(
            &self.logs,
            &self.metrics,
            self.endpoint,
            self.protocol,
            self.media_kind,
            RequestLogEvent {
                request_id: self.request_id.clone(),
                cluster_id: self.cluster_id.clone(),
                started_at_ms: self.started_at_ms,
                ended_at_ms,
                duration_ms,
                ttft_ms: self.ttft_ms,
                key_id: self.key_id.clone(),
                key_name_snapshot: self.key_name_snapshot.clone(),
                endpoint: self.endpoint.to_owned(),
                protocol: self.protocol.to_owned(),
                requested_model: self
                    .requested_model
                    .as_deref()
                    .map(|s| clamp_model_chars(s).to_owned()),
                served_model: self
                    .served_model
                    .as_deref()
                    .map(|s| clamp_model_chars(s).to_owned()),
                chaldea_group: self.chaldea_group.clone(),
                streaming: self.streaming,
                status: self.status,
                error_code: self.error_code.clone(),
                prompt_tokens: self.usage.prompt_tokens,
                completion_tokens: self.usage.completion_tokens,
                total_tokens: self.usage.total_tokens,
                cached_tokens: self.usage.cached_tokens,
                reasoning_tokens: self.usage.reasoning_tokens,
                bytes_in: self.bytes_in,
                bytes_out: self.bytes_out,
                media_kind: self.media_kind.map(str::to_owned),
                media_meta_json: self.media_meta_json.clone(),
            },
        );
    }
}

impl Drop for RequestLogFinalizer {
    fn drop(&mut self) {
        if !self.emitted && !self.completed {
            if (200..300).contains(&self.status) {
                self.status = 499;
            }
            self.error_code
                .get_or_insert_with(|| "client_disconnected".to_owned());
        }
        self.emit();
    }
}

fn emit_event_and_metrics(
    logs: &LogHandle,
    metrics: &GatewayMetrics,
    endpoint: &'static str,
    protocol: &'static str,
    media_kind: Option<&'static str>,
    ev: RequestLogEvent,
) {
    metrics.record_completed(
        endpoint,
        protocol,
        ev.status,
        ev.error_code.is_some(),
        ev.duration_ms,
        ev.ttft_ms,
        ev.prompt_tokens,
        ev.completion_tokens,
        ev.cached_tokens,
        ev.reasoning_tokens,
        media_kind,
    );
    let _ = logs.record(ev);
}

/// Reason `read_bounded_or_spill` spilled to passthrough streaming instead of buffering.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpillReason {
    /// Body exceeded the per-response `max_bytes` buffer cap.
    SizeLimit,
    /// Global [`BodyBudget`] permits were unavailable for the next chunk.
    BudgetExhausted,
}

/// Non-destructive bounded reader that buffers a response body up to `max_bytes`
/// (preserving any trailing HTTP trailers and holding [`BodyBudgetPermit`] until drop)
/// and spills into a zero-copy replay body if the stream exceeds `max_bytes` or the
/// global memory budget.
pub enum BufferedOrSpilled<B> {
    Buffered {
        body: Bytes,
        trailers: Option<HeaderMap>,
        permit: Option<BodyBudgetPermit>,
    },
    Spilled {
        body: SpilledBody<B>,
        reason: SpillReason,
    },
}

/// Replays already-read prefix frames verbatim (both data and trailers) before streaming
/// the remainder of `rest`, releasing any prefix budget permit once `prefix` drains.
pub struct SpilledBody<B> {
    prefix: VecDeque<Frame<Bytes>>,
    rest: B,
    prefix_permit: Option<BodyBudgetPermit>,
}

impl<B> HttpBody for SpilledBody<B>
where
    B: HttpBody<Data = Bytes> + Unpin,
{
    type Data = Bytes;
    type Error = B::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        if let Some(frame) = this.prefix.pop_front() {
            if this.prefix.is_empty() {
                this.prefix_permit.take();
            }
            return Poll::Ready(Some(Ok(frame)));
        }
        Pin::new(&mut this.rest).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.prefix.is_empty() && self.rest.is_end_stream()
    }
}

/// Error returned by [`read_bounded_or_spill`] and [`read_bounded_or_spill_with_timeouts`].
#[derive(Debug, PartialEq, Eq)]
pub enum ReadBoundedError<E> {
    /// Upstream response body stalled past the per-frame or total read deadline.
    Timeout,
    /// Underlying HTTP body stream returned an error.
    Body(E),
}

impl<E: fmt::Display> fmt::Display for ReadBoundedError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Timeout => f.write_str("upstream response body read timed out"),
            Self::Body(err) => err.fmt(f),
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for ReadBoundedError<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Timeout => None,
            Self::Body(err) => Some(err),
        }
    }
}

/// Read up to `max_bytes` from `body` using the default per-frame (`60s`) and total
/// (`300s`) deadlines, optionally charging buffered bytes against `budget`.
pub async fn read_bounded_or_spill<B>(
    body: B,
    max_bytes: usize,
    budget: Option<(&BodyBudget, Option<Duration>)>,
) -> Result<BufferedOrSpilled<B>, ReadBoundedError<B::Error>>
where
    B: HttpBody<Data = Bytes> + Unpin,
{
    read_bounded_or_spill_with_timeouts(
        body,
        max_bytes,
        budget,
        RESPONSE_BODY_FRAME_TIMEOUT,
        RESPONSE_BODY_TOTAL_TIMEOUT,
    )
    .await
}

/// Read up to `max_bytes` from `body` with explicit per-frame and total read deadlines,
/// optionally charging buffered bytes against `budget`.
///
/// - Returns [`ReadBoundedError::Timeout`] if waiting for the next frame exceeds
///   `frame_timeout` or total elapsed time exceeds `total_timeout`.
/// - When `budget` is `Some((b, Some(wait_timeout)))`, waits up to `wait_timeout` for permits
///   before spilling with [`SpillReason::BudgetExhausted`].
/// - When `budget` is `Some((b, None))`, acquires permits non-blockingly and spills immediately
///   on contention with [`SpillReason::BudgetExhausted`].
/// - When a frame would push the buffered total over `max_bytes`, spills with
///   [`SpillReason::SizeLimit`] without dropping or truncating a single byte or trailer frame.
pub async fn read_bounded_or_spill_with_timeouts<B>(
    mut body: B,
    max_bytes: usize,
    budget: Option<(&BodyBudget, Option<Duration>)>,
    frame_timeout: Duration,
    total_timeout: Duration,
) -> Result<BufferedOrSpilled<B>, ReadBoundedError<B::Error>>
where
    B: HttpBody<Data = Bytes> + Unpin,
{
    let mut chunks: VecDeque<Bytes> = VecDeque::new();
    let mut trailers: Option<HeaderMap> = None;
    let mut permit_slot: Option<BodyBudgetPermit> = None;
    let mut total: usize = 0;
    let total_deadline = tokio::time::Instant::now() + total_timeout;
    let wait_deadline = budget.and_then(|(_, w)| w.map(|d| tokio::time::Instant::now() + d));

    loop {
        let remaining = total_deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(ReadBoundedError::Timeout);
        }
        let step_timeout = frame_timeout.min(remaining);
        let frame_opt = tokio::time::timeout(step_timeout, body.frame())
            .await
            .map_err(|_| ReadBoundedError::Timeout)?;
        let Some(frame_res) = frame_opt else {
            break;
        };
        let frame = frame_res.map_err(ReadBoundedError::Body)?;
        match frame.into_data() {
            Ok(data) => {
                if data.is_empty() {
                    continue;
                }
                let new_total = total.saturating_add(data.len());
                if new_total > max_bytes {
                    let mut prefix: VecDeque<Frame<Bytes>> =
                        chunks.into_iter().map(Frame::data).collect();
                    if let Some(tr) = trailers.take() {
                        prefix.push_back(Frame::trailers(tr));
                    }
                    prefix.push_back(Frame::data(data));
                    return Ok(BufferedOrSpilled::Spilled {
                        body: SpilledBody {
                            prefix,
                            rest: body,
                            prefix_permit: permit_slot,
                        },
                        reason: SpillReason::SizeLimit,
                    });
                }
                if let Some((b, _)) = budget {
                    let remaining_wait = wait_deadline
                        .map(|dl| dl.saturating_duration_since(tokio::time::Instant::now()));
                    let acquired = match remaining_wait {
                        Some(wait_timeout) => {
                            b.acquire_grow_permit(&mut permit_slot, new_total, wait_timeout)
                                .await
                        }
                        None => b.try_grow_permit(&mut permit_slot, new_total),
                    };
                    if acquired.is_err() {
                        let mut prefix: VecDeque<Frame<Bytes>> =
                            chunks.into_iter().map(Frame::data).collect();
                        if let Some(tr) = trailers.take() {
                            prefix.push_back(Frame::trailers(tr));
                        }
                        prefix.push_back(Frame::data(data));
                        return Ok(BufferedOrSpilled::Spilled {
                            body: SpilledBody {
                                prefix,
                                rest: body,
                                prefix_permit: permit_slot,
                            },
                            reason: SpillReason::BudgetExhausted,
                        });
                    }
                }
                total = new_total;
                chunks.push_back(data);
            }
            Err(frame) => {
                if let Ok(tr) = frame.into_trailers() {
                    match trailers.as_mut() {
                        Some(existing) => {
                            for (k, v) in tr {
                                if let Some(name) = k {
                                    existing.append(name, v);
                                }
                            }
                        }
                        None => trailers = Some(tr),
                    }
                }
            }
        }
    }

    let body_bytes = if chunks.len() == 1 {
        chunks.pop_front().unwrap_or_default()
    } else {
        let mut merged = BytesMut::with_capacity(total);
        for c in chunks {
            merged.extend_from_slice(&c);
        }
        merged.freeze()
    };
    Ok(BufferedOrSpilled::Buffered {
        body: body_bytes,
        trailers,
        permit: permit_slot,
    })
}

/// Zero-copy passthrough response body wrapper with byte accounting and RAII finalization.
///
/// Hyper's HTTP/1.1 and HTTP/2 body encoders can complete and drop a response body without
/// polling `poll_frame()` to `Poll::Ready(None)`:
/// 1. After receiving the final data frame when `is_end_stream()` becomes `true` (for
///    example, fixed `Content-Length: N` bodies and spilled fixed-length JSON bodies).
/// 2. After receiving a `Frame::trailers` frame on a chunked HTTP/1.1 or HTTP/2 stream,
///    which terminates the HTTP message.
/// 3. Immediately, without ever calling `poll_frame()`, when `is_end_stream()` is already
///    `true` (`Content-Length: 0`, `204 No Content`, `304 Not Modified`).
///
/// To record the true upstream status in all three cases instead of falling through to
/// [`RequestLogFinalizer::drop`] (`499 client_disconnected`), `poll_frame()` finalizes on
/// `frame.is_trailers() || upstream.is_end_stream()` and `Drop` finalizes whenever
/// `upstream.is_end_stream()` is already `true`. Genuine mid-stream disconnects (dropped
/// while `!upstream.is_end_stream()`) still fall through to `499 client_disconnected`.
pub struct PassthroughTapBody<B: HttpBody> {
    upstream: B,
    finalizer: RequestLogFinalizer,
    track_ttft: bool,
    _stream_guard: Option<ActiveStreamGuard>,
}

impl<B: HttpBody> PassthroughTapBody<B> {
    pub fn new(
        upstream: B,
        finalizer: RequestLogFinalizer,
        track_ttft: bool,
        stream_guard: Option<ActiveStreamGuard>,
    ) -> Self {
        Self {
            upstream,
            finalizer,
            track_ttft,
            _stream_guard: stream_guard,
        }
    }
}

impl<B: HttpBody> Drop for PassthroughTapBody<B> {
    fn drop(&mut self) {
        if !self.finalizer.emitted && self.upstream.is_end_stream() {
            self.finalizer.emit();
            self._stream_guard.take();
        }
    }
}

impl<B> HttpBody for PassthroughTapBody<B>
where
    B: HttpBody<Data = Bytes> + Unpin,
{
    type Data = Bytes;
    type Error = B::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        match Pin::new(&mut this.upstream).poll_frame(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref()
                    && !data.is_empty()
                {
                    if this.track_ttft {
                        this.finalizer.mark_ttft_if_unset();
                    }
                    this.finalizer.bytes_out =
                        this.finalizer.bytes_out.saturating_add(data.len() as u64);
                }
                if frame.is_trailers() || this.upstream.is_end_stream() {
                    this.finalizer.emit();
                    this._stream_guard.take();
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(err))) => {
                this.finalizer
                    .error_code
                    .get_or_insert_with(|| "upstream_stream_error".to_owned());
                this.finalizer.emit();
                this._stream_guard.take();
                Poll::Ready(Some(Err(err)))
            }
            Poll::Ready(None) => {
                this.finalizer.emit();
                this._stream_guard.take();
                Poll::Ready(None)
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.upstream.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.upstream.size_hint()
    }
}

#[derive(Deserialize)]
struct TokenDetailsWire {
    #[serde(default)]
    cached_tokens: Option<i64>,
    #[serde(default)]
    reasoning_tokens: Option<i64>,
}

#[derive(Deserialize)]
struct OpenAiUsageWire {
    #[serde(default)]
    prompt_tokens: Option<i64>,
    #[serde(default)]
    completion_tokens: Option<i64>,
    #[serde(default)]
    total_tokens: Option<i64>,
    #[serde(default)]
    prompt_cache_hit_tokens: Option<i64>,
    #[serde(default)]
    prompt_tokens_details: Option<TokenDetailsWire>,
    #[serde(default)]
    completion_tokens_details: Option<TokenDetailsWire>,
}

fn clamp_non_neg_token(v: Option<i64>) -> Option<i64> {
    v.map(|n| n.max(0))
}

impl OpenAiUsageWire {
    fn into_extracted(self) -> ExtractedUsage {
        let prompt = clamp_non_neg_token(self.prompt_tokens);
        let completion = clamp_non_neg_token(self.completion_tokens);
        let total = clamp_non_neg_token(self.total_tokens).or_else(|| match (prompt, completion) {
            (Some(p), Some(c)) => Some(p.saturating_add(c)),
            (Some(p), None) => Some(p),
            _ => None,
        });
        let cached = clamp_non_neg_token(
            self.prompt_tokens_details
                .and_then(|d| d.cached_tokens)
                .or(self.prompt_cache_hit_tokens),
        );
        let reasoning = clamp_non_neg_token(
            self.completion_tokens_details
                .and_then(|d| d.reasoning_tokens),
        );
        ExtractedUsage {
            prompt_tokens: prompt,
            completion_tokens: completion,
            total_tokens: total,
            cached_tokens: cached,
            reasoning_tokens: reasoning,
        }
    }
}

#[derive(Deserialize)]
struct AnthropicUsageWire {
    #[serde(default)]
    input_tokens: Option<i64>,
    #[serde(default)]
    cache_read_input_tokens: Option<i64>,
    #[serde(default)]
    cache_creation_input_tokens: Option<i64>,
    #[serde(default)]
    output_tokens: Option<i64>,
}

#[derive(Deserialize)]
struct ResponsesUsageWire {
    #[serde(default)]
    input_tokens: Option<i64>,
    #[serde(default)]
    output_tokens: Option<i64>,
    #[serde(default)]
    total_tokens: Option<i64>,
    #[serde(default)]
    input_tokens_details: Option<TokenDetailsWire>,
    #[serde(default)]
    output_tokens_details: Option<TokenDetailsWire>,
}

impl ResponsesUsageWire {
    fn into_extracted(self) -> ExtractedUsage {
        let prompt = clamp_non_neg_token(self.input_tokens);
        let completion = clamp_non_neg_token(self.output_tokens);
        let total = clamp_non_neg_token(self.total_tokens).or_else(|| match (prompt, completion) {
            (Some(i), Some(o)) => Some(i.saturating_add(o)),
            _ => None,
        });
        ExtractedUsage {
            prompt_tokens: prompt,
            completion_tokens: completion,
            total_tokens: total,
            cached_tokens: clamp_non_neg_token(
                self.input_tokens_details.and_then(|d| d.cached_tokens),
            ),
            reasoning_tokens: clamp_non_neg_token(
                self.output_tokens_details.and_then(|d| d.reasoning_tokens),
            ),
        }
    }
}

/// Zero-allocation detector for `"choices": []` in SSE frames, skipping choice elements
/// via `IgnoredAny` without allocating a DOM.
#[derive(Default)]
struct ChoicesEmptyCheck {
    is_empty_array: bool,
}

impl<'de> Deserialize<'de> for ChoicesEmptyCheck {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = ChoicesEmptyCheck;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("optional choices array")
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Self::Value, A::Error> {
                let mut count = 0usize;
                while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {
                    count += 1;
                }
                Ok(ChoicesEmptyCheck {
                    is_empty_array: count == 0,
                })
            }
            fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
                Ok(ChoicesEmptyCheck::default())
            }
            fn visit_none<E: serde::de::Error>(self) -> Result<Self::Value, E> {
                Ok(ChoicesEmptyCheck::default())
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}

#[derive(Deserialize)]
struct OpenAiEnvelopeWire<'a> {
    #[serde(default, borrow)]
    model: Option<Cow<'a, str>>,
    #[serde(default)]
    usage: Option<OpenAiUsageWire>,
    #[serde(default)]
    choices: Option<ChoicesEmptyCheck>,
}

#[derive(Deserialize)]
struct AnthropicMessageWire<'a> {
    #[serde(default, borrow)]
    model: Option<Cow<'a, str>>,
    #[serde(default)]
    usage: Option<AnthropicUsageWire>,
}

#[derive(Deserialize)]
struct AnthropicSseWire<'a> {
    #[serde(default, borrow)]
    message: Option<AnthropicMessageWire<'a>>,
    #[serde(default)]
    usage: Option<AnthropicUsageWire>,
}

#[derive(Deserialize)]
struct ResponsesEnvelopeWire<'a> {
    #[serde(default, borrow)]
    model: Option<Cow<'a, str>>,
    #[serde(default)]
    usage: Option<ResponsesUsageWire>,
}

#[derive(Deserialize)]
struct ResponsesSseWire<'a> {
    #[serde(default, borrow)]
    response: Option<ResponsesEnvelopeWire<'a>>,
}

fn trim_non_empty_cow(raw: Option<Cow<'_, str>>) -> Option<String> {
    raw.and_then(|s| {
        let t = s.trim();
        (!t.is_empty()).then(|| t.to_owned())
    })
}

/// Zero-DOM non-streaming JSON usage and `served_model` extraction for responses that
/// do not require model-prefix rewriting, falling back to `Value` only on unexpected
/// non-standard field types (never on syntax/EOF errors).
pub fn extract_json_usage_and_model_bytes(
    bytes: &[u8],
    protocol: &str,
) -> Option<(Option<String>, ExtractedUsage)> {
    match protocol {
        "anthropic" => match serde_json::from_slice::<AnthropicMessageWire<'_>>(bytes) {
            Ok(env) => {
                let mut acc = AnthropicUsageAcc::default();
                if let Some(ref u) = env.usage {
                    acc.update_from_wire(u);
                }
                Some((trim_non_empty_cow(env.model), acc.to_extracted()))
            }
            Err(err) if err.is_data() => {
                let val: Value = serde_json::from_slice(bytes).ok()?;
                Some(extract_json_usage_and_model(&val, protocol))
            }
            Err(_) => None,
        },
        "responses" => match serde_json::from_slice::<ResponsesEnvelopeWire<'_>>(bytes) {
            Ok(env) => Some((
                trim_non_empty_cow(env.model),
                env.usage
                    .map(ResponsesUsageWire::into_extracted)
                    .unwrap_or_default(),
            )),
            Err(err) if err.is_data() => {
                let val: Value = serde_json::from_slice(bytes).ok()?;
                Some(extract_json_usage_and_model(&val, protocol))
            }
            Err(_) => None,
        },
        _ => match serde_json::from_slice::<OpenAiEnvelopeWire<'_>>(bytes) {
            Ok(env) => Some((
                trim_non_empty_cow(env.model),
                env.usage
                    .map(OpenAiUsageWire::into_extracted)
                    .unwrap_or_default(),
            )),
            Err(err) if err.is_data() => {
                let val: Value = serde_json::from_slice(bytes).ok()?;
                Some(extract_json_usage_and_model(&val, protocol))
            }
            Err(_) => None,
        },
    }
}

/// Extract non-streaming JSON usage and `served_model` across OpenAI, Anthropic, and Responses.
pub fn extract_json_usage_and_model(
    val: &Value,
    protocol: &str,
) -> (Option<String>, ExtractedUsage) {
    let served_model = val
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);

    let Some(usage_obj) = val.get("usage").and_then(Value::as_object) else {
        return (served_model, ExtractedUsage::default());
    };

    let usage = match protocol {
        "anthropic" => {
            let mut acc = AnthropicUsageAcc::default();
            acc.update_from_obj(usage_obj);
            acc.to_extracted()
        }
        "responses" => extract_responses_usage_obj(usage_obj),
        _ => extract_openai_usage_obj(usage_obj),
    };

    (served_model, usage)
}

fn extract_responses_usage_obj(usage_obj: &Map<String, Value>) -> ExtractedUsage {
    let input = clamp_non_neg_token(usage_obj.get("input_tokens").and_then(Value::as_i64));
    let output = clamp_non_neg_token(usage_obj.get("output_tokens").and_then(Value::as_i64));
    let total = clamp_non_neg_token(usage_obj.get("total_tokens").and_then(Value::as_i64)).or_else(
        || match (input, output) {
            (Some(i), Some(o)) => Some(i.saturating_add(o)),
            _ => None,
        },
    );
    let cached = clamp_non_neg_token(
        usage_obj
            .get("input_tokens_details")
            .and_then(|d| d.get("cached_tokens"))
            .and_then(Value::as_i64),
    );
    let reasoning = clamp_non_neg_token(
        usage_obj
            .get("output_tokens_details")
            .and_then(|d| d.get("reasoning_tokens"))
            .and_then(Value::as_i64),
    );
    ExtractedUsage {
        prompt_tokens: input,
        completion_tokens: output,
        total_tokens: total,
        cached_tokens: cached,
        reasoning_tokens: reasoning,
    }
}

fn extract_openai_usage_obj(usage_obj: &Map<String, Value>) -> ExtractedUsage {
    let prompt = clamp_non_neg_token(usage_obj.get("prompt_tokens").and_then(Value::as_i64));
    let completion =
        clamp_non_neg_token(usage_obj.get("completion_tokens").and_then(Value::as_i64));
    let total = clamp_non_neg_token(usage_obj.get("total_tokens").and_then(Value::as_i64)).or_else(
        || match (prompt, completion) {
            (Some(p), Some(c)) => Some(p.saturating_add(c)),
            (Some(p), None) => Some(p),
            _ => None,
        },
    );
    let cached = clamp_non_neg_token(
        usage_obj
            .get("prompt_tokens_details")
            .and_then(|d| d.get("cached_tokens"))
            .and_then(Value::as_i64)
            .or_else(|| {
                usage_obj
                    .get("prompt_cache_hit_tokens")
                    .and_then(Value::as_i64)
            }),
    );
    let reasoning = clamp_non_neg_token(
        usage_obj
            .get("completion_tokens_details")
            .and_then(|d| d.get("reasoning_tokens"))
            .and_then(Value::as_i64),
    );
    ExtractedUsage {
        prompt_tokens: prompt,
        completion_tokens: completion,
        total_tokens: total,
        cached_tokens: cached,
        reasoning_tokens: reasoning,
    }
}

/// SSE dialect handled by `SseTransformBody`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SseProtocol {
    OpenAiChat,
    OpenAiCompletions,
    AnthropicMessages,
    OpenAiResponses,
}

#[derive(Default)]
struct AnthropicUsageAcc {
    saw_any: bool,
    saw_prompt: bool,
    input_tokens: i64,
    cache_read_input_tokens: i64,
    cache_creation_input_tokens: i64,
    saw_cache_read: bool,
    output_tokens: Option<i64>,
}

impl AnthropicUsageAcc {
    fn update_fields(
        &mut self,
        input: Option<i64>,
        cache_read: Option<i64>,
        cache_creation: Option<i64>,
        output: Option<i64>,
    ) {
        if let Some(v) = input {
            self.input_tokens = v.max(0);
            self.saw_prompt = true;
            self.saw_any = true;
        }
        if let Some(v) = cache_read {
            self.cache_read_input_tokens = v.max(0);
            self.saw_cache_read = true;
            self.saw_prompt = true;
            self.saw_any = true;
        }
        if let Some(v) = cache_creation {
            self.cache_creation_input_tokens = v.max(0);
            self.saw_prompt = true;
            self.saw_any = true;
        }
        // Anthropic message_delta.usage.output_tokens is cumulative: always OVERWRITE, never sum!
        if let Some(v) = output {
            self.output_tokens = Some(v.max(0));
            self.saw_any = true;
        }
    }

    fn update_from_wire(&mut self, u: &AnthropicUsageWire) {
        self.update_fields(
            u.input_tokens,
            u.cache_read_input_tokens,
            u.cache_creation_input_tokens,
            u.output_tokens,
        );
    }

    fn update_from_obj(&mut self, obj: &Map<String, Value>) {
        self.update_fields(
            obj.get("input_tokens").and_then(Value::as_i64),
            obj.get("cache_read_input_tokens").and_then(Value::as_i64),
            obj.get("cache_creation_input_tokens")
                .and_then(Value::as_i64),
            obj.get("output_tokens").and_then(Value::as_i64),
        );
    }

    fn to_extracted(&self) -> ExtractedUsage {
        if !self.saw_any {
            return ExtractedUsage::default();
        }
        let prompt = self.saw_prompt.then_some(
            self.input_tokens
                .saturating_add(self.cache_read_input_tokens)
                .saturating_add(self.cache_creation_input_tokens),
        );
        let completion = self.output_tokens;
        let total = match (prompt, completion) {
            (Some(p), Some(c)) => Some(p.saturating_add(c)),
            (Some(p), None) => Some(p),
            (None, Some(c)) => Some(c),
            (None, None) => None,
        };
        ExtractedUsage {
            prompt_tokens: prompt,
            completion_tokens: completion,
            total_tokens: total,
            cached_tokens: self.saw_cache_read.then_some(self.cache_read_input_tokens),
            reasoning_tokens: None,
        }
    }
}

/// Inspect `"model"` inside `obj`, populating `served_model` on first sighting, and rewrite
/// `"model"` in place with `model_prefix` when `should_echo_prefix` is true.
fn inspect_and_echo_model(
    obj: &mut Map<String, Value>,
    served_model: &mut Option<String>,
    model_prefix: &str,
    should_echo_prefix: bool,
) -> bool {
    let Some(model) = obj
        .get("model")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return false;
    };
    if served_model.is_none() {
        *served_model = Some(model.to_owned());
    }
    if should_echo_prefix {
        let prefixed = apply_model_prefix(model, model_prefix);
        if prefixed != model {
            obj.insert("model".to_owned(), Value::String(prefixed));
            return true;
        }
    }
    false
}

/// Zero-delay line-framed SSE body transformer (`<= 256 KiB` per line, spills raw above limit).
/// Loops inside `poll_frame` whenever an upstream chunk produces 0 downstream bytes so the
/// async task waker is never lost on partial lines or suppressed synthetic usage frames.
pub struct SseTransformBody<B> {
    upstream: B,
    protocol: SseProtocol,
    model_prefix: String,
    client_sent_prefix: bool,
    client_requested_include_usage: bool,
    line_buf: Vec<u8>,
    out_buf: BytesMut,
    spilling_line: bool,
    pending_cr: bool,
    swallow_next_blank: bool,
    pending_trailers: Option<HeaderMap>,
    upstream_done: bool,
    anthropic_acc: AnthropicUsageAcc,
    finalizer: RequestLogFinalizer,
    _stream_guard: Option<ActiveStreamGuard>,
}

impl<B> SseTransformBody<B> {
    pub fn new(
        upstream: B,
        protocol: SseProtocol,
        model_prefix: String,
        client_sent_prefix: bool,
        client_requested_include_usage: bool,
        finalizer: RequestLogFinalizer,
        stream_guard: ActiveStreamGuard,
    ) -> Self {
        Self {
            upstream,
            protocol,
            model_prefix,
            client_sent_prefix,
            client_requested_include_usage,
            line_buf: Vec::with_capacity(4096),
            out_buf: BytesMut::with_capacity(4096),
            spilling_line: false,
            pending_cr: false,
            swallow_next_blank: false,
            pending_trailers: None,
            upstream_done: false,
            anthropic_acc: AnthropicUsageAcc::default(),
            finalizer,
            _stream_guard: Some(stream_guard),
        }
    }

    fn process_buffered_line(&mut self) {
        let mut line = std::mem::take(&mut self.line_buf);
        self.process_complete_line(&line);
        line.clear();
        if line.capacity() > 64 * 1024 {
            line.shrink_to(4096);
        }
        self.line_buf = line;
    }

    fn process_chunk(&mut self, mut data: &[u8]) {
        while !data.is_empty() {
            if self.pending_cr {
                self.pending_cr = false;
                if self.spilling_line {
                    self.spilling_line = false;
                    if data[0] == b'\n' {
                        self.out_buf.extend_from_slice(b"\n");
                        data = &data[1..];
                    }
                    continue;
                }
                if data[0] == b'\n' {
                    if self.line_buf.len().saturating_add(1) > MAX_SSE_LINE_BYTES {
                        self.out_buf.extend_from_slice(&self.line_buf);
                        self.out_buf.extend_from_slice(b"\n");
                        self.line_buf.clear();
                        self.swallow_next_blank = false;
                        self.finalizer.metrics.inc_parse_fallbacks();
                    } else {
                        self.line_buf.push(b'\n');
                        self.process_buffered_line();
                    }
                    data = &data[1..];
                    continue;
                }
                // Previous trailing `\r` was a lone CR line terminator.
                self.process_buffered_line();
                continue;
            }

            if self.spilling_line {
                if let Some(pos) = data.iter().position(|&b| b == b'\r' || b == b'\n') {
                    if data[pos] == b'\n' {
                        self.out_buf.extend_from_slice(&data[..=pos]);
                        self.spilling_line = false;
                        data = &data[pos + 1..];
                    } else if pos + 1 < data.len() {
                        let end = if data[pos + 1] == b'\n' {
                            pos + 2
                        } else {
                            pos + 1
                        };
                        self.out_buf.extend_from_slice(&data[..end]);
                        self.spilling_line = false;
                        data = &data[end..];
                    } else {
                        self.out_buf.extend_from_slice(&data[..=pos]);
                        self.pending_cr = true;
                        return;
                    }
                } else {
                    self.out_buf.extend_from_slice(data);
                    return;
                }
                continue;
            }

            if let Some(pos) = data.iter().position(|&b| b == b'\r' || b == b'\n') {
                if data[pos] == b'\r' && pos + 1 == data.len() {
                    // Trailing `\r` at chunk boundary: wait for next byte (or EOF) to
                    // distinguish `\r\n` from lone `\r` without altering original EOL bytes.
                    if self.line_buf.len().saturating_add(data.len()) > MAX_SSE_LINE_BYTES {
                        self.out_buf.extend_from_slice(&self.line_buf);
                        self.out_buf.extend_from_slice(data);
                        self.line_buf.clear();
                        self.spilling_line = true;
                        self.pending_cr = true;
                        self.swallow_next_blank = false;
                        self.finalizer.metrics.inc_parse_fallbacks();
                    } else {
                        self.line_buf.extend_from_slice(data);
                        self.pending_cr = true;
                    }
                    return;
                }

                let end = if data[pos] == b'\r' && data[pos + 1] == b'\n' {
                    pos + 2
                } else {
                    pos + 1
                };
                let seg = &data[..end];
                if self.line_buf.is_empty() {
                    if seg.len() > MAX_SSE_LINE_BYTES {
                        self.out_buf.extend_from_slice(seg);
                        self.swallow_next_blank = false;
                        self.finalizer.metrics.inc_parse_fallbacks();
                    } else {
                        self.process_complete_line(seg);
                    }
                } else if self.line_buf.len().saturating_add(seg.len()) > MAX_SSE_LINE_BYTES {
                    self.out_buf.extend_from_slice(&self.line_buf);
                    self.out_buf.extend_from_slice(seg);
                    self.line_buf.clear();
                    self.swallow_next_blank = false;
                    self.finalizer.metrics.inc_parse_fallbacks();
                } else {
                    self.line_buf.extend_from_slice(seg);
                    self.process_buffered_line();
                }
                data = &data[end..];
            } else {
                if self.line_buf.len().saturating_add(data.len()) > MAX_SSE_LINE_BYTES {
                    self.out_buf.extend_from_slice(&self.line_buf);
                    self.out_buf.extend_from_slice(data);
                    self.line_buf.clear();
                    self.spilling_line = true;
                    self.swallow_next_blank = false;
                    self.finalizer.metrics.inc_parse_fallbacks();
                } else {
                    self.line_buf.extend_from_slice(data);
                }
                return;
            }
        }
    }

    fn flush_trailing_line(&mut self) {
        self.pending_cr = false;
        if !self.line_buf.is_empty() {
            self.process_buffered_line();
        }
    }

    fn process_complete_line(&mut self, raw_line: &[u8]) {
        let (content, eol): (&[u8], &[u8]) = if let Some(s) = raw_line.strip_suffix(b"\r\n") {
            (s, b"\r\n")
        } else if let Some(s) = raw_line.strip_suffix(b"\n") {
            (s, b"\n")
        } else if let Some(s) = raw_line.strip_suffix(b"\r") {
            (s, b"\r")
        } else {
            (raw_line, b"")
        };

        if self.swallow_next_blank {
            self.swallow_next_blank = false;
            if content.is_empty() {
                return;
            }
        }

        // Ignore SSE comments (e.g. `: keep-alive`) and non-data lines (`event:`, `id:`, blank lines).
        let Some(after_colon) = content.strip_prefix(b"data:") else {
            self.out_buf.extend_from_slice(raw_line);
            return;
        };

        let (has_space, payload) = match after_colon.strip_prefix(b" ") {
            Some(rest) => (true, rest),
            None => (false, after_colon),
        };

        let trimmed = trim_ascii_whitespace(payload);
        if trimmed.is_empty() || trimmed == b"[DONE]" {
            self.out_buf.extend_from_slice(raw_line);
            return;
        }

        // Record TTFT on the first non-comment, non-[DONE] `data:` frame.
        self.finalizer.mark_ttft_if_unset();

        let should_echo_prefix = self.client_sent_prefix && !self.model_prefix.is_empty();

        // Hot path: when no prefix echo is needed, deserialize only the small borrowed
        // envelope struct and skip delta/content/choices payloads with zero DOM allocation.
        if !should_echo_prefix {
            match self.process_sse_borrowed(trimmed) {
                BorrowedSseOutcome::Emit => {
                    self.out_buf.extend_from_slice(raw_line);
                    return;
                }
                BorrowedSseOutcome::Suppress => {
                    self.swallow_next_blank = true;
                    return;
                }
                BorrowedSseOutcome::InvalidJson => {
                    self.finalizer.metrics.inc_parse_fallbacks();
                    self.out_buf.extend_from_slice(raw_line);
                    return;
                }
                BorrowedSseOutcome::FallbackToDom => {}
            }
        }

        let Ok(mut val) = serde_json::from_slice::<Value>(trimmed) else {
            self.finalizer.metrics.inc_parse_fallbacks();
            self.out_buf.extend_from_slice(raw_line);
            return;
        };

        let mut mutated = false;

        match self.protocol {
            SseProtocol::OpenAiChat | SseProtocol::OpenAiCompletions => {
                if let Some(obj) = val.as_object_mut() {
                    mutated |= inspect_and_echo_model(
                        obj,
                        &mut self.finalizer.served_model,
                        &self.model_prefix,
                        should_echo_prefix,
                    );

                    if let Some(usage_obj) = obj.get("usage").and_then(Value::as_object) {
                        self.finalizer.usage = extract_openai_usage_obj(usage_obj);
                    }

                    // Suppress synthetic usage-only frame iff client did NOT request include_usage.
                    if self.protocol == SseProtocol::OpenAiChat
                        && !self.client_requested_include_usage
                        && obj
                            .get("choices")
                            .and_then(Value::as_array)
                            .is_some_and(Vec::is_empty)
                        && obj.get("usage").is_some_and(Value::is_object)
                    {
                        self.swallow_next_blank = true;
                        return;
                    }
                }
            }
            SseProtocol::AnthropicMessages => {
                if let Some(obj) = val.as_object_mut() {
                    if let Some(msg_obj) = obj.get_mut("message").and_then(Value::as_object_mut) {
                        mutated |= inspect_and_echo_model(
                            msg_obj,
                            &mut self.finalizer.served_model,
                            &self.model_prefix,
                            should_echo_prefix,
                        );
                        if let Some(u) = msg_obj.get("usage").and_then(Value::as_object) {
                            self.anthropic_acc.update_from_obj(u);
                            self.finalizer.usage = self.anthropic_acc.to_extracted();
                        }
                    }
                    if let Some(u) = obj.get("usage").and_then(Value::as_object) {
                        self.anthropic_acc.update_from_obj(u);
                        self.finalizer.usage = self.anthropic_acc.to_extracted();
                    }
                }
            }
            SseProtocol::OpenAiResponses => {
                if let Some(resp_obj) = val.get_mut("response").and_then(Value::as_object_mut) {
                    mutated |= inspect_and_echo_model(
                        resp_obj,
                        &mut self.finalizer.served_model,
                        &self.model_prefix,
                        should_echo_prefix,
                    );
                    if let Some(u) = resp_obj.get("usage").and_then(Value::as_object) {
                        self.finalizer.usage = extract_responses_usage_obj(u);
                    }
                }
            }
        }

        if mutated && let Ok(encoded) = serde_json::to_vec(&val) {
            self.out_buf.extend_from_slice(b"data:");
            if has_space {
                self.out_buf.extend_from_slice(b" ");
            }
            self.out_buf.extend_from_slice(&encoded);
            self.out_buf.extend_from_slice(eol);
            return;
        }
        self.out_buf.extend_from_slice(raw_line);
    }

    fn process_sse_borrowed(&mut self, trimmed: &[u8]) -> BorrowedSseOutcome {
        match self.protocol {
            SseProtocol::OpenAiChat | SseProtocol::OpenAiCompletions => {
                match serde_json::from_slice::<OpenAiEnvelopeWire<'_>>(trimmed) {
                    Ok(env) => {
                        if self.finalizer.served_model.is_none()
                            && let Some(m) = trim_non_empty_cow(env.model)
                        {
                            self.finalizer.served_model = Some(m);
                        }
                        let has_usage = env.usage.is_some();
                        if let Some(u) = env.usage {
                            self.finalizer.usage = u.into_extracted();
                        }
                        if self.protocol == SseProtocol::OpenAiChat
                            && !self.client_requested_include_usage
                            && has_usage
                            && env.choices.is_some_and(|c| c.is_empty_array)
                        {
                            return BorrowedSseOutcome::Suppress;
                        }
                        BorrowedSseOutcome::Emit
                    }
                    Err(err) if err.is_data() => BorrowedSseOutcome::FallbackToDom,
                    Err(_) => BorrowedSseOutcome::InvalidJson,
                }
            }
            SseProtocol::AnthropicMessages => {
                match serde_json::from_slice::<AnthropicSseWire<'_>>(trimmed) {
                    Ok(env) => {
                        if let Some(msg) = env.message {
                            if self.finalizer.served_model.is_none()
                                && let Some(m) = trim_non_empty_cow(msg.model)
                            {
                                self.finalizer.served_model = Some(m);
                            }
                            if let Some(ref u) = msg.usage {
                                self.anthropic_acc.update_from_wire(u);
                                self.finalizer.usage = self.anthropic_acc.to_extracted();
                            }
                        }
                        if let Some(ref u) = env.usage {
                            self.anthropic_acc.update_from_wire(u);
                            self.finalizer.usage = self.anthropic_acc.to_extracted();
                        }
                        BorrowedSseOutcome::Emit
                    }
                    Err(err) if err.is_data() => BorrowedSseOutcome::FallbackToDom,
                    Err(_) => BorrowedSseOutcome::InvalidJson,
                }
            }
            SseProtocol::OpenAiResponses => {
                match serde_json::from_slice::<ResponsesSseWire<'_>>(trimmed) {
                    Ok(env) => {
                        if let Some(resp) = env.response {
                            if self.finalizer.served_model.is_none()
                                && let Some(m) = trim_non_empty_cow(resp.model)
                            {
                                self.finalizer.served_model = Some(m);
                            }
                            if let Some(u) = resp.usage {
                                self.finalizer.usage = u.into_extracted();
                            }
                        }
                        BorrowedSseOutcome::Emit
                    }
                    Err(err) if err.is_data() => BorrowedSseOutcome::FallbackToDom,
                    Err(_) => BorrowedSseOutcome::InvalidJson,
                }
            }
        }
    }
}

enum BorrowedSseOutcome {
    Emit,
    Suppress,
    InvalidJson,
    FallbackToDom,
}

fn trim_ascii_whitespace(mut slice: &[u8]) -> &[u8] {
    while let Some((&first, rest)) = slice.split_first() {
        if first.is_ascii_whitespace() {
            slice = rest;
        } else {
            break;
        }
    }
    while let Some((&last, rest)) = slice.split_last() {
        if last.is_ascii_whitespace() {
            slice = rest;
        } else {
            break;
        }
    }
    slice
}

impl<B> HttpBody for SseTransformBody<B>
where
    B: HttpBody<Data = Bytes> + Unpin,
{
    type Data = Bytes;
    type Error = B::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        loop {
            if !this.out_buf.is_empty() {
                let bytes = this.out_buf.split().freeze();
                this.finalizer.bytes_out =
                    this.finalizer.bytes_out.saturating_add(bytes.len() as u64);
                return Poll::Ready(Some(Ok(Frame::data(bytes))));
            }
            if let Some(trailers) = this.pending_trailers.take() {
                // Hyper treats `Frame::trailers` as terminal and drops the body without
                // polling for `None`; finalize before yielding so completed streams are
                // never misattributed as `499 client_disconnected`.
                this.upstream_done = true;
                this.finalizer.emit();
                this._stream_guard.take();
                return Poll::Ready(Some(Ok(Frame::trailers(trailers))));
            }
            if this.upstream_done {
                this.finalizer.emit();
                this._stream_guard.take();
                return Poll::Ready(None);
            }

            match Pin::new(&mut this.upstream).poll_frame(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Ok(frame))) => {
                    if let Some(data) = frame.data_ref() {
                        this.process_chunk(data);
                        continue;
                    }
                    if let Some(trailers) = frame.trailers_ref() {
                        this.flush_trailing_line();
                        if !this.out_buf.is_empty() {
                            this.pending_trailers = Some(trailers.clone());
                            let bytes = this.out_buf.split().freeze();
                            this.finalizer.bytes_out =
                                this.finalizer.bytes_out.saturating_add(bytes.len() as u64);
                            return Poll::Ready(Some(Ok(Frame::data(bytes))));
                        }
                        this.upstream_done = true;
                        this.finalizer.emit();
                        this._stream_guard.take();
                        return Poll::Ready(Some(Ok(frame)));
                    }
                    continue;
                }
                Poll::Ready(Some(Err(err))) => {
                    this.upstream_done = true;
                    this.line_buf.clear();
                    this.finalizer
                        .error_code
                        .get_or_insert_with(|| "upstream_stream_error".to_owned());
                    this.finalizer.emit();
                    this._stream_guard.take();
                    return Poll::Ready(Some(Err(err)));
                }
                Poll::Ready(None) => {
                    this.upstream_done = true;
                    this.flush_trailing_line();
                    if !this.out_buf.is_empty() {
                        let bytes = this.out_buf.split().freeze();
                        this.finalizer.bytes_out =
                            this.finalizer.bytes_out.saturating_add(bytes.len() as u64);
                        return Poll::Ready(Some(Ok(Frame::data(bytes))));
                    }
                    this.finalizer.emit();
                    this._stream_guard.take();
                    return Poll::Ready(None);
                }
            }
        }
    }
}

#[derive(Debug, Default)]
struct TurnState {
    active: bool,
    started: Option<(i64, Instant)>,
    generation: u64,
    turn_bytes_in: VecDeque<u64>,
}

/// Shared state between `GrpcRequestTapBody` and `GrpcTapBody` for streaming RPCs.
pub struct GrpcStreamShared {
    pub bytes_in: AtomicU64,
    pub rejected_compressed: AtomicBool,
    turn: Mutex<TurnState>,
}

impl GrpcStreamShared {
    pub fn new(initial_bytes_in: u64) -> Self {
        Self {
            bytes_in: AtomicU64::new(initial_bytes_in),
            rejected_compressed: AtomicBool::new(false),
            turn: Mutex::new(TurnState::default()),
        }
    }

    pub fn mark_turn_started(&self) -> u64 {
        let mut guard = self.turn.lock().unwrap_or_else(|e| e.into_inner());
        if !guard.active {
            guard.active = true;
            guard.generation = guard.generation.saturating_add(1);
            guard.started = Some((now_unix_ms(), Instant::now()));
        } else if guard.started.is_none() {
            guard.started = Some((now_unix_ms(), Instant::now()));
        }
        guard.generation
    }

    pub fn record_session_request_frame(&self, is_start_turn: bool, wire_bytes: u64) {
        let mut guard = self.turn.lock().unwrap_or_else(|e| e.into_inner());
        if is_start_turn {
            if !guard.active {
                guard.active = true;
                guard.generation = guard.generation.saturating_add(1);
                guard.started = Some((now_unix_ms(), Instant::now()));
            }
            guard.turn_bytes_in.push_back(wire_bytes);
        } else if let Some(last) = guard.turn_bytes_in.back_mut() {
            *last = last.saturating_add(wire_bytes);
        } else {
            guard.turn_bytes_in.push_back(wire_bytes);
        }
    }

    /// Atomically complete the active turn, returning its start timestamp and any
    /// per-turn request byte count attributed via `record_session_request_frame`.
    pub fn complete_turn(&self) -> (Option<(i64, Instant)>, Option<u64>) {
        let mut guard = self.turn.lock().unwrap_or_else(|e| e.into_inner());
        guard.active = false;
        let started = guard.started.take();
        let bytes_in = guard.turn_bytes_in.pop_front();
        (started, bytes_in)
    }

    pub fn is_turn_active(&self) -> bool {
        self.turn.lock().unwrap_or_else(|e| e.into_inner()).active
    }

    pub fn turn_started_instant(&self) -> Option<Instant> {
        self.turn
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .started
            .map(|(_, inst)| inst)
    }

    pub fn turn_started_ms(&self) -> Option<i64> {
        self.turn
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .started
            .map(|(ts, _)| ts)
    }

    pub fn turn_generation(&self) -> u64 {
        self.turn
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .generation
    }
}

/// Constant-memory gRPC request framing and streaming protobuf field-skipping state machine
/// (~24 bytes, zero heap allocation).
///
/// Validates each 5-byte gRPC frame header (`compressed <= 1`, `len <= MAX_GRPC_FRAME_BYTES`)
/// without buffering frame payloads. When `inspect_start_turn` is enabled (for `Session`),
/// iterates top-level proto3 fields across arbitrary chunk boundaries to detect
/// `SessionClientEvent::StartTurn` (field 1, wire type 2) even after unknown leading fields
/// or wrong-wire-type fields, then skips the rest of the gRPC frame.
#[derive(Debug)]
enum RequestTapPhase {
    Header {
        buf: [u8; 5],
        len: u8,
    },
    /// Reading a top-level protobuf field tag varint (at most 5 bytes, value <= u32::MAX).
    ScanTag {
        frame_len: u32,
        remaining: u32,
        val: u32,
        count: u8,
    },
    /// Skipping a top-level wire-type 0 varint value (at most 10 bytes, 10th byte <= 1).
    ScanSkipVarint {
        frame_len: u32,
        remaining: u32,
        count: u8,
    },
    /// Reading a top-level wire-type 2 length varint (at most 10 bytes, value <= remaining).
    ScanReadLen {
        frame_len: u32,
        remaining: u32,
        val: u32,
        count: u8,
        is_start_turn: bool,
    },
    /// Skipping `left` payload bytes of a fixed32 (4), fixed64 (8), or length-delimited field.
    ScanSkipBytes {
        frame_len: u32,
        remaining: u32,
        left: u32,
    },
    Skip {
        remaining: u32,
    },
}

#[derive(Debug)]
struct RequestHeaderTap {
    phase: RequestTapPhase,
    max_frame_bytes: u32,
    inspect_start_turn: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub enum RequestTapError {
    Oversized { len: usize },
    CompressedNotSupported,
    MalformedCompressionFlag(u8),
}

/// Validate all 5-byte gRPC frame headers in a buffered unary request payload,
/// rejecting compressed frames (`compressed == 1`), invalid compression flags (`> 1`),
/// and frames exceeding [`MAX_GRPC_FRAME_BYTES`].
pub fn validate_unary_grpc_frames(body: &[u8]) -> Result<(), RequestTapError> {
    let mut tap = RequestHeaderTap::new(MAX_GRPC_FRAME_BYTES, false);
    tap.feed(body, |_, _| {}, || {})
}

impl RequestHeaderTap {
    fn new(max_frame_bytes: usize, inspect_start_turn: bool) -> Self {
        Self {
            phase: RequestTapPhase::Header {
                buf: [0u8; 5],
                len: 0,
            },
            max_frame_bytes: u32::try_from(max_frame_bytes).unwrap_or(u32::MAX),
            inspect_start_turn,
        }
    }

    #[inline]
    fn finish_or_skip(remaining: u32) -> RequestTapPhase {
        if remaining == 0 {
            RequestTapPhase::Header {
                buf: [0u8; 5],
                len: 0,
            }
        } else {
            RequestTapPhase::Skip { remaining }
        }
    }

    fn feed<F, P>(
        &mut self,
        mut chunk: &[u8],
        mut on_session_frame: F,
        mut on_proto_invalid: P,
    ) -> Result<(), RequestTapError>
    where
        F: FnMut(bool, u64),
        P: FnMut(),
    {
        while !chunk.is_empty() {
            match &mut self.phase {
                RequestTapPhase::Header { buf, len } => {
                    let take = (5 - usize::from(*len)).min(chunk.len());
                    buf[usize::from(*len)..usize::from(*len) + take]
                        .copy_from_slice(&chunk[..take]);
                    *len += take as u8;
                    chunk = &chunk[take..];
                    if *len == 5 {
                        let compressed = buf[0];
                        let msg_len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]);
                        if compressed == 1 {
                            return Err(RequestTapError::CompressedNotSupported);
                        }
                        if compressed > 1 {
                            return Err(RequestTapError::MalformedCompressionFlag(compressed));
                        }
                        if msg_len > self.max_frame_bytes {
                            return Err(RequestTapError::Oversized {
                                len: msg_len as usize,
                            });
                        }
                        let wire_bytes = 5u64.saturating_add(u64::from(msg_len));
                        if !self.inspect_start_turn {
                            self.phase = Self::finish_or_skip(msg_len);
                        } else if msg_len == 0 {
                            on_session_frame(false, wire_bytes);
                            self.phase = Self::finish_or_skip(0);
                        } else {
                            self.phase = RequestTapPhase::ScanTag {
                                frame_len: msg_len,
                                remaining: msg_len,
                                val: 0,
                                count: 0,
                            };
                        }
                    }
                }
                RequestTapPhase::ScanTag {
                    frame_len,
                    remaining,
                    val,
                    count,
                } => {
                    let b = chunk[0];
                    chunk = &chunk[1..];
                    *remaining -= 1;
                    let fl = *frame_len;
                    let rem = *remaining;
                    let wire_bytes = 5u64.saturating_add(u64::from(fl));

                    if *count == 4 && b > 0x0f {
                        // Tag varint exceeds 5 bytes or overflows u32::MAX.
                        on_proto_invalid();
                        on_session_frame(false, wire_bytes);
                        self.phase = Self::finish_or_skip(rem);
                        continue;
                    }
                    *val |= u32::from(b & 0x7f) << (u32::from(*count) * 7);
                    *count += 1;

                    if (b & 0x80) != 0 {
                        if rem == 0 {
                            on_proto_invalid();
                            on_session_frame(false, wire_bytes);
                            self.phase = Self::finish_or_skip(0);
                        }
                        continue;
                    }

                    let key = *val;
                    let field_num = key >> 3;
                    let wire_type = (key & 0x07) as u8;
                    if !(1..=MAX_PROTO_FIELD_NUMBER).contains(&field_num) {
                        on_proto_invalid();
                        on_session_frame(false, wire_bytes);
                        self.phase = Self::finish_or_skip(rem);
                        continue;
                    }

                    match wire_type {
                        0 => {
                            if rem == 0 {
                                on_proto_invalid();
                                on_session_frame(false, wire_bytes);
                                self.phase = Self::finish_or_skip(0);
                            } else {
                                self.phase = RequestTapPhase::ScanSkipVarint {
                                    frame_len: fl,
                                    remaining: rem,
                                    count: 0,
                                };
                            }
                        }
                        1 => {
                            if rem < 8 {
                                on_proto_invalid();
                                on_session_frame(false, wire_bytes);
                                self.phase = Self::finish_or_skip(rem);
                            } else {
                                self.phase = RequestTapPhase::ScanSkipBytes {
                                    frame_len: fl,
                                    remaining: rem,
                                    left: 8,
                                };
                            }
                        }
                        2 => {
                            if rem == 0 {
                                on_proto_invalid();
                                on_session_frame(false, wire_bytes);
                                self.phase = Self::finish_or_skip(0);
                            } else {
                                self.phase = RequestTapPhase::ScanReadLen {
                                    frame_len: fl,
                                    remaining: rem,
                                    val: 0,
                                    count: 0,
                                    is_start_turn: field_num == 1,
                                };
                            }
                        }
                        5 => {
                            if rem < 4 {
                                on_proto_invalid();
                                on_session_frame(false, wire_bytes);
                                self.phase = Self::finish_or_skip(rem);
                            } else {
                                self.phase = RequestTapPhase::ScanSkipBytes {
                                    frame_len: fl,
                                    remaining: rem,
                                    left: 4,
                                };
                            }
                        }
                        _ => {
                            // Invalid/deprecated wire type (3, 4, 6, 7): stop scanning this frame.
                            on_proto_invalid();
                            on_session_frame(false, wire_bytes);
                            self.phase = Self::finish_or_skip(rem);
                        }
                    }
                }
                RequestTapPhase::ScanSkipVarint {
                    frame_len,
                    remaining,
                    count,
                } => {
                    let b = chunk[0];
                    chunk = &chunk[1..];
                    *remaining -= 1;
                    let fl = *frame_len;
                    let rem = *remaining;
                    let wire_bytes = 5u64.saturating_add(u64::from(fl));

                    if *count == 9 && b > 1 {
                        on_proto_invalid();
                        on_session_frame(false, wire_bytes);
                        self.phase = Self::finish_or_skip(rem);
                        continue;
                    }
                    *count += 1;

                    if (b & 0x80) == 0 {
                        if rem == 0 {
                            on_session_frame(false, wire_bytes);
                            self.phase = Self::finish_or_skip(0);
                        } else {
                            self.phase = RequestTapPhase::ScanTag {
                                frame_len: fl,
                                remaining: rem,
                                val: 0,
                                count: 0,
                            };
                        }
                    } else if rem == 0 {
                        on_proto_invalid();
                        on_session_frame(false, wire_bytes);
                        self.phase = Self::finish_or_skip(0);
                    }
                }
                RequestTapPhase::ScanReadLen {
                    frame_len,
                    remaining,
                    val,
                    count,
                    is_start_turn,
                } => {
                    let b = chunk[0];
                    chunk = &chunk[1..];
                    *remaining -= 1;
                    let fl = *frame_len;
                    let rem = *remaining;
                    let start_turn = *is_start_turn;
                    let wire_bytes = 5u64.saturating_add(u64::from(fl));

                    let exceeds_u32 = match *count {
                        0..=3 => {
                            *val |= u32::from(b & 0x7f) << (u32::from(*count) * 7);
                            false
                        }
                        4 => {
                            if (b & 0x7f) > 0x0f {
                                true
                            } else {
                                *val |= u32::from(b & 0x0f) << 28;
                                false
                            }
                        }
                        5..=8 => (b & 0x7f) != 0,
                        _ => b != 0,
                    };
                    if exceeds_u32 {
                        on_proto_invalid();
                        on_session_frame(false, wire_bytes);
                        self.phase = Self::finish_or_skip(rem);
                        continue;
                    }
                    *count += 1;

                    if (b & 0x80) != 0 {
                        if rem == 0 {
                            on_proto_invalid();
                            on_session_frame(false, wire_bytes);
                            self.phase = Self::finish_or_skip(0);
                        }
                        continue;
                    }

                    let field_len = *val;
                    if field_len > rem {
                        on_proto_invalid();
                        on_session_frame(false, wire_bytes);
                        self.phase = Self::finish_or_skip(rem);
                    } else if start_turn {
                        on_session_frame(true, wire_bytes);
                        self.phase = Self::finish_or_skip(rem);
                    } else if field_len == 0 {
                        if rem == 0 {
                            on_session_frame(false, wire_bytes);
                            self.phase = Self::finish_or_skip(0);
                        } else {
                            self.phase = RequestTapPhase::ScanTag {
                                frame_len: fl,
                                remaining: rem,
                                val: 0,
                                count: 0,
                            };
                        }
                    } else {
                        self.phase = RequestTapPhase::ScanSkipBytes {
                            frame_len: fl,
                            remaining: rem,
                            left: field_len,
                        };
                    }
                }
                RequestTapPhase::ScanSkipBytes {
                    frame_len,
                    remaining,
                    left,
                } => {
                    let take = (*left as usize).min(chunk.len());
                    *left -= take as u32;
                    *remaining -= take as u32;
                    chunk = &chunk[take..];
                    if *left == 0 {
                        let fl = *frame_len;
                        let rem = *remaining;
                        if rem == 0 {
                            let wire_bytes = 5u64.saturating_add(u64::from(fl));
                            on_session_frame(false, wire_bytes);
                            self.phase = Self::finish_or_skip(0);
                        } else {
                            self.phase = RequestTapPhase::ScanTag {
                                frame_len: fl,
                                remaining: rem,
                                val: 0,
                                count: 0,
                            };
                        }
                    }
                }
                RequestTapPhase::Skip { remaining } => {
                    let take = (*remaining as usize).min(chunk.len());
                    *remaining -= take as u32;
                    chunk = &chunk[take..];
                    if *remaining == 0 {
                        self.phase = Self::finish_or_skip(0);
                    }
                }
            }
        }
        Ok(())
    }
}

/// Request body tap for streaming gRPC `Append` and `Session` RPCs:
/// counts `bytes_in` and validates 5-byte gRPC frame headers in constant memory
/// (zero payload buffering). For `Session`, streams top-level protobuf fields across
/// chunk boundaries in constant memory to detect `SessionClientEvent::StartTurn`
/// (field 1, wire type 2).
pub struct GrpcRequestTapBody<B> {
    inner: B,
    shared: Arc<GrpcStreamShared>,
    metrics: Arc<GatewayMetrics>,
    tap: RequestHeaderTap,
}

impl<B> GrpcRequestTapBody<B> {
    pub fn new(
        inner: B,
        rpc: ContinuationRpc,
        shared: Arc<GrpcStreamShared>,
        metrics: Arc<GatewayMetrics>,
    ) -> Self {
        Self {
            inner,
            shared,
            metrics,
            tap: RequestHeaderTap::new(MAX_GRPC_FRAME_BYTES, rpc == ContinuationRpc::Session),
        }
    }
}

impl<B> HttpBody for GrpcRequestTapBody<B>
where
    B: HttpBody<Data = Bytes> + Unpin,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        match Pin::new(&mut this.inner).poll_frame(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    let shared = &this.shared;
                    let metrics = &this.metrics;
                    if let Err(err) = this.tap.feed(
                        data,
                        |is_start_turn, wire_bytes| {
                            shared.record_session_request_frame(is_start_turn, wire_bytes);
                        },
                        || {
                            metrics.inc_malformed_requests(MalformedRequestReason::ProtoInvalid);
                        },
                    ) {
                        let io_err = match err {
                            RequestTapError::Oversized { len } => std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                format!(
                                    "gRPC request frame exceeds limit ({len} > {MAX_GRPC_FRAME_BYTES} bytes)"
                                ),
                            ),
                            RequestTapError::CompressedNotSupported => {
                                shared.rejected_compressed.store(true, Ordering::Release);
                                std::io::Error::new(
                                    std::io::ErrorKind::Unsupported,
                                    GRPC_COMPRESSED_NOT_SUPPORTED_MSG,
                                )
                            }
                            RequestTapError::MalformedCompressionFlag(flag) => {
                                metrics
                                    .inc_malformed_requests(MalformedRequestReason::ProtoInvalid);
                                std::io::Error::new(
                                    std::io::ErrorKind::InvalidData,
                                    format!("malformed gRPC compression flag ({flag})"),
                                )
                            }
                        };
                        return Poll::Ready(Some(Err(io_err)));
                    }
                    this.shared
                        .bytes_in
                        .fetch_add(data.len() as u64, Ordering::Relaxed);
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(err))) => {
                Poll::Ready(Some(Err(std::io::Error::other(err.into()))))
            }
            Poll::Ready(None) => Poll::Ready(None),
        }
    }
}

/// Extract `model_id` from a direct `ContinuationInfo` response using `chaldea-prism`.
fn extract_continuation_model_id(msg: &[u8]) -> Option<String> {
    parse_continuation_response(msg).and_then(|meta| meta.model_id)
}

enum SessionFrameItem {
    Event(SessionServerEventKind, u64),
    Unparsed(u64),
}

enum BudgetedTapFrameEvent<'a> {
    Uncompressed(&'a [u8]),
    SkippedCompressed { len: usize },
    SkippedOversized { len: usize },
    SkippedBudget { len: usize },
    MalformedCompressionFlag,
}

enum BudgetedTapState {
    Header {
        buf: [u8; 5],
        len: usize,
    },
    Payload {
        buf: Vec<u8>,
        permit: Option<BodyBudgetPermit>,
        frame_len: usize,
        remaining: usize,
    },
    Skip {
        remaining: usize,
    },
    Poisoned,
}

/// Incremental gRPC 5-byte response frame tap budgeted against [`BodyBudget`].
///
/// Acquires permits non-blockingly as each uncompressed frame buffer grows and releases
/// them immediately when the frame completes or the tap drops. When permits are exhausted,
/// skips the frame cleanly without allocating further or interrupting the client stream.
struct BudgetedGrpcFrameTap {
    state: BudgetedTapState,
    max_frame_bytes: usize,
    budget: BodyBudget,
}

impl BudgetedGrpcFrameTap {
    fn new(max_frame_bytes: usize, budget: BodyBudget) -> Self {
        Self {
            state: BudgetedTapState::Header {
                buf: [0u8; 5],
                len: 0,
            },
            max_frame_bytes,
            budget,
        }
    }

    fn feed<F>(&mut self, mut chunk: &[u8], mut on_event: F)
    where
        F: FnMut(BudgetedTapFrameEvent<'_>),
    {
        while !chunk.is_empty() {
            match &mut self.state {
                BudgetedTapState::Poisoned => return,
                BudgetedTapState::Header { buf, len } => {
                    let take = (5 - *len).min(chunk.len());
                    buf[*len..*len + take].copy_from_slice(&chunk[..take]);
                    *len += take;
                    chunk = &chunk[take..];
                    if *len == 5 {
                        let compressed = buf[0];
                        let msg_len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
                        match compressed {
                            0 => {
                                if msg_len == 0 {
                                    on_event(BudgetedTapFrameEvent::Uncompressed(&[]));
                                    self.state = BudgetedTapState::Header {
                                        buf: [0u8; 5],
                                        len: 0,
                                    };
                                } else if msg_len > self.max_frame_bytes {
                                    on_event(BudgetedTapFrameEvent::SkippedOversized {
                                        len: msg_len,
                                    });
                                    self.state = BudgetedTapState::Skip { remaining: msg_len };
                                } else if msg_len > self.budget.limit_bytes() {
                                    on_event(BudgetedTapFrameEvent::SkippedBudget { len: msg_len });
                                    self.state = BudgetedTapState::Skip { remaining: msg_len };
                                } else {
                                    self.state = BudgetedTapState::Payload {
                                        buf: Vec::new(),
                                        permit: None,
                                        frame_len: msg_len,
                                        remaining: msg_len,
                                    };
                                }
                            }
                            1 => {
                                on_event(BudgetedTapFrameEvent::SkippedCompressed { len: msg_len });
                                self.state = if msg_len == 0 {
                                    BudgetedTapState::Header {
                                        buf: [0u8; 5],
                                        len: 0,
                                    }
                                } else {
                                    BudgetedTapState::Skip { remaining: msg_len }
                                };
                            }
                            _ => {
                                self.state = BudgetedTapState::Poisoned;
                                on_event(BudgetedTapFrameEvent::MalformedCompressionFlag);
                                return;
                            }
                        }
                    }
                }
                BudgetedTapState::Payload {
                    buf,
                    permit,
                    frame_len,
                    remaining,
                } => {
                    let take = (*remaining).min(chunk.len());
                    let new_len = buf.len().saturating_add(take);
                    if self.budget.try_grow_permit(permit, new_len).is_ok() {
                        buf.extend_from_slice(&chunk[..take]);
                        *remaining -= take;
                        chunk = &chunk[take..];
                        if *remaining == 0 {
                            on_event(BudgetedTapFrameEvent::Uncompressed(buf));
                            self.state = BudgetedTapState::Header {
                                buf: [0u8; 5],
                                len: 0,
                            };
                        }
                    } else {
                        let skipped_len = *frame_len;
                        let rem_after = *remaining - take;
                        chunk = &chunk[take..];
                        // Transitioning state immediately drops `buf` and `permit`.
                        self.state = if rem_after == 0 {
                            BudgetedTapState::Header {
                                buf: [0u8; 5],
                                len: 0,
                            }
                        } else {
                            BudgetedTapState::Skip {
                                remaining: rem_after,
                            }
                        };
                        on_event(BudgetedTapFrameEvent::SkippedBudget { len: skipped_len });
                    }
                }
                BudgetedTapState::Skip { remaining } => {
                    let take = (*remaining).min(chunk.len());
                    *remaining -= take;
                    chunk = &chunk[take..];
                    if *remaining == 0 {
                        self.state = BudgetedTapState::Header {
                            buf: [0u8; 5],
                            len: 0,
                        };
                    }
                }
            }
        }
    }
}

/// Zero-copy gRPC response body tap for `flare.continuations.v1.ContinuationService`.
///
/// Inspects `grpc-status` in both initial response headers (Trailers-Only) and `Frame::trailers`,
/// extracts `AppendResponse` KV-reuse tokens, budgets frame buffering against [`BodyBudget`],
/// and emits live per-turn `{stream_id}:t{turn_idx}` rows on bidirectional `Session` streams
/// without emitting spurious errors on clean between-turn closes.
pub struct GrpcTapBody<B> {
    upstream: B,
    rpc: ContinuationRpc,
    tap: BudgetedGrpcFrameTap,
    shared: Arc<GrpcStreamShared>,
    saw_grpc_status: Option<String>,
    turn_idx: u64,
    emitted_turns: u64,
    turn_saw_unparsed: bool,
    turn_bytes_out: u64,
    attributed_bytes_out: u64,
    turn_ttft_ms: Option<i64>,
    finalizer: RequestLogFinalizer,
    finalized: bool,
    _stream_guard: ActiveStreamGuard,
}

impl<B> GrpcTapBody<B> {
    pub fn new(
        upstream: B,
        rpc: ContinuationRpc,
        initial_grpc_status: Option<String>,
        shared: Arc<GrpcStreamShared>,
        finalizer: RequestLogFinalizer,
        stream_guard: ActiveStreamGuard,
        body_budget: BodyBudget,
    ) -> Self {
        Self {
            upstream,
            rpc,
            tap: BudgetedGrpcFrameTap::new(MAX_GRPC_FRAME_BYTES, body_budget),
            shared,
            saw_grpc_status: initial_grpc_status,
            turn_idx: 0,
            emitted_turns: 0,
            turn_saw_unparsed: false,
            turn_bytes_out: 0,
            attributed_bytes_out: 0,
            turn_ttft_ms: None,
            finalizer,
            finalized: false,
            _stream_guard: stream_guard,
        }
    }

    fn emit_session_turn_row(
        &mut self,
        status: u16,
        error_code: Option<String>,
        served_model: Option<String>,
        usage: ExtractedUsage,
        proto_ttft_ms: Option<i64>,
        proto_elapsed_ms: Option<i64>,
    ) {
        let ended_at_ms = now_unix_ms();
        let (started_opt, turn_bytes_in_opt) = self.shared.complete_turn();
        let (started_at_ms, elapsed_local) = match started_opt {
            Some((ts, inst)) => (
                ts,
                i64::try_from(inst.elapsed().as_millis()).unwrap_or(i64::MAX),
            ),
            None => (
                self.finalizer.started_at_ms,
                i64::try_from(self.finalizer.started_instant.elapsed().as_millis())
                    .unwrap_or(i64::MAX),
            ),
        };
        let duration_ms = proto_elapsed_ms.filter(|&v| v > 0).unwrap_or(elapsed_local);
        let ttft_ms = proto_ttft_ms.filter(|&v| v > 0).or(self.turn_ttft_ms);
        let req_id = format!("{}:t{}", self.finalizer.request_id, self.turn_idx);
        self.turn_idx += 1;
        self.emitted_turns += 1;

        let bytes_in = match turn_bytes_in_opt {
            Some(n) => {
                // Keep shared.bytes_in drained in lockstep if no other counter consumes it.
                let mut cur = self.shared.bytes_in.load(Ordering::Acquire);
                while let Err(next) = self.shared.bytes_in.compare_exchange_weak(
                    cur,
                    cur.saturating_sub(n),
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    cur = next;
                }
                self.finalizer.bytes_in = self.finalizer.bytes_in.saturating_sub(n);
                n
            }
            None => {
                let shared_rem = self.shared.bytes_in.swap(0, Ordering::AcqRel);
                if shared_rem > 0 {
                    self.finalizer.bytes_in = 0;
                    shared_rem
                } else {
                    std::mem::take(&mut self.finalizer.bytes_in)
                }
            }
        };

        let ev = RequestLogEvent {
            request_id: req_id,
            cluster_id: self.finalizer.cluster_id.clone(),
            started_at_ms,
            ended_at_ms,
            duration_ms,
            ttft_ms,
            key_id: self.finalizer.key_id.clone(),
            key_name_snapshot: self.finalizer.key_name_snapshot.clone(),
            endpoint: self.finalizer.endpoint.to_owned(),
            protocol: self.finalizer.protocol.to_owned(),
            requested_model: self
                .finalizer
                .requested_model
                .as_deref()
                .map(|s| clamp_model_chars(s).to_owned()),
            served_model: served_model
                .as_deref()
                .or(self.finalizer.served_model.as_deref())
                .map(|s| clamp_model_chars(s).to_owned()),
            chaldea_group: self.finalizer.chaldea_group.clone(),
            streaming: true,
            status,
            error_code,
            prompt_tokens: usage.prompt_tokens,
            completion_tokens: usage.completion_tokens,
            total_tokens: usage.total_tokens,
            cached_tokens: usage.cached_tokens,
            reasoning_tokens: usage.reasoning_tokens,
            bytes_in,
            bytes_out: self.turn_bytes_out,
            media_kind: None,
            media_meta_json: None,
        };
        self.turn_bytes_out = 0;
        self.turn_ttft_ms = None;
        self.turn_saw_unparsed = false;
        emit_event_and_metrics(
            &self.finalizer.logs,
            &self.finalizer.metrics,
            self.finalizer.endpoint,
            self.finalizer.protocol,
            None,
            ev,
        );
    }

    fn handle_response_chunk(&mut self, data: &[u8]) {
        self.finalizer.bytes_out = self.finalizer.bytes_out.saturating_add(data.len() as u64);

        let mut session_events: Vec<SessionFrameItem> = Vec::new();
        let mut parse_fallback = false;
        let mut tap_budget_skipped = false;
        let mut append_update: Option<(Option<String>, ExtractedUsage)> = None;
        let mut cont_model: Option<String> = None;

        let rpc = self.rpc;
        self.tap.feed(data, |ev| match ev {
            BudgetedTapFrameEvent::Uncompressed(msg) => {
                let wire_bytes = 5u64.saturating_add(msg.len() as u64);
                match rpc {
                    ContinuationRpc::Append => {
                        if let Some(resp) = parse_append_response(msg) {
                            let model = resp
                                .continuation
                                .map(|c| c.model_id)
                                .filter(|m| !m.is_empty());
                            let prompt = i64::try_from(resp.prompt_tokens).unwrap_or(i64::MAX);
                            let reused = i64::try_from(resp.reused_tokens).unwrap_or(i64::MAX);
                            append_update = Some((
                                model,
                                ExtractedUsage {
                                    prompt_tokens: Some(prompt),
                                    completion_tokens: Some(0),
                                    total_tokens: Some(prompt),
                                    cached_tokens: Some(reused),
                                    reasoning_tokens: None,
                                },
                            ));
                        } else {
                            parse_fallback = true;
                        }
                    }
                    ContinuationRpc::CreateContinuation | ContinuationRpc::GetContinuation => {
                        if let Some(model) = extract_continuation_model_id(msg) {
                            cont_model = Some(model);
                        }
                    }
                    ContinuationRpc::Session => match parse_session_server_event_kind(msg) {
                        Some(kind) => {
                            session_events.push(SessionFrameItem::Event(kind, wire_bytes));
                        }
                        None => {
                            parse_fallback = true;
                            session_events.push(SessionFrameItem::Unparsed(wire_bytes));
                        }
                    },
                    ContinuationRpc::GetCapabilities | ContinuationRpc::DeleteContinuation => {}
                }
            }
            BudgetedTapFrameEvent::SkippedBudget { len } => {
                tap_budget_skipped = true;
                parse_fallback = true;
                if rpc == ContinuationRpc::Session {
                    session_events
                        .push(SessionFrameItem::Unparsed(5u64.saturating_add(len as u64)));
                }
            }
            BudgetedTapFrameEvent::SkippedCompressed { len }
            | BudgetedTapFrameEvent::SkippedOversized { len } => {
                parse_fallback = true;
                if rpc == ContinuationRpc::Session {
                    session_events
                        .push(SessionFrameItem::Unparsed(5u64.saturating_add(len as u64)));
                }
            }
            BudgetedTapFrameEvent::MalformedCompressionFlag => {
                parse_fallback = true;
            }
        });

        if tap_budget_skipped {
            self.finalizer
                .metrics
                .inc_admission_rejected(AdmissionRejectionReason::TapBudget);
        }
        if parse_fallback {
            self.finalizer.metrics.inc_parse_fallbacks();
        }
        if let Some((model, usage)) = append_update {
            if let Some(m) = model {
                self.finalizer.served_model = Some(m);
            }
            self.finalizer.usage = usage;
        }
        if let Some(m) = cont_model {
            self.finalizer.served_model = Some(m);
        }

        // Apply SessionServerEvent transitions strictly in wire order so coalesced HTTP/2
        // DATA frames (e.g. [Turn 1 Completed, Turn 2 Started]) attribute bytes accurately
        // per decoded frame and never reorder state resets.
        for item in session_events {
            match item {
                SessionFrameItem::Unparsed(wire_bytes) => {
                    self.turn_saw_unparsed = true;
                    self.turn_bytes_out = self.turn_bytes_out.saturating_add(wire_bytes);
                    self.attributed_bytes_out =
                        self.attributed_bytes_out.saturating_add(wire_bytes);
                }
                SessionFrameItem::Event(kind, wire_bytes) => {
                    self.turn_bytes_out = self.turn_bytes_out.saturating_add(wire_bytes);
                    self.attributed_bytes_out =
                        self.attributed_bytes_out.saturating_add(wire_bytes);
                    match kind {
                        SessionServerEventKind::Started => {
                            self.shared.mark_turn_started();
                        }
                        SessionServerEventKind::TextDelta
                        | SessionServerEventKind::ReasoningDelta
                        | SessionServerEventKind::ToolCallDelta => {
                            if self.turn_ttft_ms.is_none() {
                                let started = self
                                    .shared
                                    .turn_started_instant()
                                    .unwrap_or(self.finalizer.started_instant);
                                self.turn_ttft_ms = Some(
                                    i64::try_from(started.elapsed().as_millis())
                                        .unwrap_or(i64::MAX),
                                );
                            }
                        }
                        SessionServerEventKind::Completed(tc) => {
                            let model = tc
                                .continuation
                                .map(|c| c.model_id)
                                .filter(|m| !m.is_empty());
                            if let Some(ref m) = model {
                                self.finalizer.served_model = Some(m.clone());
                            }
                            let prompt = i64::try_from(tc.prompt_tokens).unwrap_or(i64::MAX);
                            let reused = i64::try_from(tc.reused_tokens).unwrap_or(i64::MAX);
                            let output = i64::try_from(tc.output_tokens).unwrap_or(i64::MAX);
                            let usage = ExtractedUsage {
                                prompt_tokens: Some(prompt),
                                completion_tokens: Some(output),
                                total_tokens: Some(prompt.saturating_add(output)),
                                cached_tokens: Some(reused),
                                reasoning_tokens: None,
                            };
                            self.emit_session_turn_row(
                                200,
                                None,
                                model,
                                usage,
                                Some(i64::try_from(tc.ttft_ms).unwrap_or(i64::MAX)),
                                Some(i64::try_from(tc.elapsed_ms).unwrap_or(i64::MAX)),
                            );
                        }
                        SessionServerEventKind::Error(detail) => {
                            let code = detail
                                .map(|d| {
                                    d.chars()
                                        .take(MAX_SESSION_ERROR_DETAIL_CHARS)
                                        .collect::<String>()
                                })
                                .filter(|s| !s.is_empty())
                                .unwrap_or_else(|| "session_turn_error".to_owned());
                            self.emit_session_turn_row(
                                self.finalizer.status,
                                Some(code),
                                None,
                                ExtractedUsage::default(),
                                None,
                                None,
                            );
                        }
                        SessionServerEventKind::Unknown => {}
                    }
                }
            }
        }
    }

    fn finalize_grpc(&mut self) {
        if self.finalized {
            return;
        }
        self.finalized = true;

        let grpc_ok = self.saw_grpc_status.as_deref() == Some("0");
        let grpc_error_code = match self.saw_grpc_status.as_deref() {
            Some("0") => None,
            Some(code) => Some(format!("grpc_{code}")),
            None if self.shared.rejected_compressed.load(Ordering::Acquire) => {
                Some(format!("grpc_{GRPC_STATUS_UNIMPLEMENTED}"))
            }
            None => Some("grpc_missing_status".to_owned()),
        };
        let total_bytes_in = self
            .finalizer
            .bytes_in
            .max(self.shared.bytes_in.load(Ordering::Relaxed));
        self.finalizer.bytes_in = total_bytes_in;

        if self.rpc == ContinuationRpc::Session {
            let in_progress = self.shared.is_turn_active();
            if in_progress
                || !grpc_ok
                || (self.emitted_turns == 0 && (total_bytes_in > 0 || self.finalizer.bytes_out > 0))
            {
                let leftover = self
                    .finalizer
                    .bytes_out
                    .saturating_sub(self.attributed_bytes_out);
                self.turn_bytes_out = self.turn_bytes_out.saturating_add(leftover);
                self.attributed_bytes_out = self.finalizer.bytes_out;
                let error_code = if grpc_ok
                    && self.finalizer.error_code.is_none()
                    && ((!in_progress && self.emitted_turns == 0) || self.turn_saw_unparsed)
                {
                    None
                } else {
                    Some(
                        self.finalizer
                            .error_code
                            .clone()
                            .or(grpc_error_code)
                            .unwrap_or_else(|| "session_aborted".to_owned()),
                    )
                };
                self.emit_session_turn_row(
                    self.finalizer.status,
                    error_code,
                    None,
                    ExtractedUsage::default(),
                    None,
                    None,
                );
            }
            // Prevent RequestLogFinalizer::drop from emitting a duplicate session-level row.
            self.finalizer.suppress_drop_emit();
            return;
        }

        if let Some(code) = grpc_error_code {
            self.finalizer.error_code.get_or_insert(code);
        }
        self.finalizer.emit();
    }
}

impl<B> Drop for GrpcTapBody<B> {
    fn drop(&mut self) {
        self.finalize_grpc();
    }
}

impl<B> HttpBody for GrpcTapBody<B>
where
    B: HttpBody<Data = Bytes> + Unpin,
{
    type Data = Bytes;
    type Error = B::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        match Pin::new(&mut this.upstream).poll_frame(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    this.handle_response_chunk(data);
                } else if let Some(trailers) = frame.trailers_ref()
                    && let Some(code) = extract_grpc_status(trailers)
                {
                    this.saw_grpc_status = Some(code);
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(err))) => {
                this.finalizer
                    .error_code
                    .get_or_insert_with(|| "upstream_stream_error".to_owned());
                this.finalize_grpc();
                Poll::Ready(Some(Err(err)))
            }
            Poll::Ready(None) => {
                this.finalize_grpc();
                Poll::Ready(None)
            }
        }
    }
}

pub fn extract_grpc_status(headers: &HeaderMap) -> Option<String> {
    headers
        .get("grpc-status")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{CreateKeyInput, GatewayStore, RequestLogFilter};
    use http_body_util::StreamBody;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::AtomicU64;

    struct TempDir(PathBuf);
    impl TempDir {
        fn new(name: &str) -> Self {
            static N: AtomicU64 = AtomicU64::new(0);
            let p = std::env::temp_dir().join(format!(
                "chaldea-gw-tap-{name}-{}-{}",
                std::process::id(),
                N.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = fs::remove_dir_all(&p);
            Self(p)
        }
    }
    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn make_finalizer(
        store: &GatewayStore,
        key_id: &str,
        metrics: Arc<GatewayMetrics>,
        endpoint: &'static str,
        protocol: &'static str,
    ) -> RequestLogFinalizer {
        let mut fin = RequestLogFinalizer::new(
            "req_test_1".to_owned(),
            now_unix_ms(),
            Instant::now(),
            key_id.to_owned(),
            "k".to_owned(),
            endpoint,
            protocol,
            None,
            store.logs().clone(),
            metrics,
        );
        fin.requested_model = Some("qwen3-32b".to_owned());
        fin.streaming = true;
        fin.bytes_in = 10;
        fin
    }

    #[tokio::test]
    async fn sse_one_byte_splits_suppresses_synthetic_usage_without_lost_waker() {
        let dir = TempDir::new("sse-1byte");
        let store = GatewayStore::open(&dir.0).unwrap();
        let key = store
            .admin()
            .create_key(CreateKeyInput {
                name: "sse".to_owned(),
                notes: None,
            })
            .await
            .unwrap();
        let metrics = Arc::new(GatewayMetrics::new());

        let raw_sse = concat!(
            ": keep-alive\r\n",
            "\r\n",
            "data:{\"id\":\"c1\",\"model\":\"qwen3-32b\",\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\r\n",
            "\r\n",
            "data: {\"id\":\"c1\",\"model\":\"qwen3-32b\",\"choices\":[],\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":4,\"total_tokens\":16,\"prompt_cache_hit_tokens\":8}}\r\n",
            "\r\n",
            "data: [DONE]\r\n\r\n"
        );

        // Emit 1 byte per frame via an async mpsc stream (yields Poll::Pending between bytes!)
        // so any lost-waker bug on partial lines or suppressed usage frames immediately hangs!
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
        let bytes_owned = raw_sse.as_bytes().to_vec();
        tokio::spawn(async move {
            for b in bytes_owned {
                tx.send(Ok(Frame::data(Bytes::copy_from_slice(&[b]))))
                    .await
                    .unwrap();
            }
        });
        let stream = futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        let upstream = StreamBody::new(Box::pin(stream));

        let fin = make_finalizer(
            &store,
            &key.key.id,
            Arc::clone(&metrics),
            "/v1/chat/completions",
            "openai",
        );
        let body = SseTransformBody::new(
            upstream,
            SseProtocol::OpenAiChat,
            "spark/".to_owned(),
            true,
            false,
            fin,
            ActiveStreamGuard::new(Arc::clone(&metrics)),
        );

        let collected = tokio::time::timeout(std::time::Duration::from_secs(5), body.collect())
            .await
            .expect("must not deadlock waker")
            .unwrap()
            .to_bytes();
        let text = String::from_utf8(collected.to_vec()).unwrap();

        assert!(text.contains(": keep-alive\r\n"));
        assert!(text.contains("\"model\":\"spark/qwen3-32b\""));
        assert!(!text.contains("\"choices\":[]"));
        assert!(text.contains("data: [DONE]\r\n\r\n"));
        assert_eq!(metrics.active_streams(), 0);

        store.logs().flush().await.unwrap();
        let page = store
            .read_pool()
            .query_requests(RequestLogFilter::default())
            .await
            .unwrap();
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].served_model.as_deref(), Some("qwen3-32b"));
        assert_eq!(page.items[0].prompt_tokens, Some(12));
        assert_eq!(page.items[0].completion_tokens, Some(4));
        assert_eq!(page.items[0].cached_tokens, Some(8));
        assert!(page.items[0].ttft_ms.is_some());

        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn anthropic_sse_overwrites_cumulative_output_tokens_and_normalizes_prompt() {
        let dir = TempDir::new("anthropic-sse");
        let store = GatewayStore::open(&dir.0).unwrap();
        let key = store
            .admin()
            .create_key(CreateKeyInput {
                name: "anth".to_owned(),
                notes: None,
            })
            .await
            .unwrap();
        let metrics = Arc::new(GatewayMetrics::new());

        let raw = concat!(
            "event: message_start\n",
            "data: {\"type\":\"message_start\",\"message\":{\"id\":\"m1\",\"model\":\"claude-local\",\"usage\":{\"input_tokens\":100,\"cache_read_input_tokens\":400,\"cache_creation_input_tokens\":50,\"output_tokens\":1}}}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":25}}\n\n",
            "event: message_delta\n",
            "data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":42}}\n\n",
        );

        let upstream = http_body_util::Full::new(Bytes::from(raw));
        let fin = make_finalizer(
            &store,
            &key.key.id,
            Arc::clone(&metrics),
            "/v1/messages",
            "anthropic",
        );
        let body = SseTransformBody::new(
            upstream,
            SseProtocol::AnthropicMessages,
            "spark/".to_owned(),
            true,
            false,
            fin,
            ActiveStreamGuard::new(Arc::clone(&metrics)),
        );

        let out = String::from_utf8(body.collect().await.unwrap().to_bytes().to_vec()).unwrap();
        assert!(out.contains("\"model\":\"spark/claude-local\""));

        store.logs().flush().await.unwrap();
        let page = store
            .read_pool()
            .query_requests(RequestLogFilter::default())
            .await
            .unwrap();
        assert_eq!(page.items.len(), 1);
        // prompt_tokens = 100 + 400 + 50 = 550
        assert_eq!(page.items[0].prompt_tokens, Some(550));
        assert_eq!(page.items[0].cached_tokens, Some(400));
        // output_tokens overwritten to 42 (NOT 1 + 25 + 42 = 68!)
        assert_eq!(page.items[0].completion_tokens, Some(42));
        assert_eq!(page.items[0].total_tokens, Some(592));

        store.shutdown().await.unwrap();
    }

    fn encode_varint(mut v: u64, out: &mut Vec<u8>) {
        loop {
            let mut b = (v & 0x7f) as u8;
            v >>= 7;
            if v != 0 {
                b |= 0x80;
            }
            out.push(b);
            if v == 0 {
                break;
            }
        }
    }

    fn encode_varint_field(field_num: u32, val: u64, out: &mut Vec<u8>) {
        encode_varint(u64::from(field_num) << 3, out);
        encode_varint(val, out);
    }

    fn encode_len_field(field_num: u32, payload: &[u8], out: &mut Vec<u8>) {
        encode_varint((u64::from(field_num) << 3) | 2, out);
        encode_varint(payload.len() as u64, out);
        out.extend_from_slice(payload);
    }

    fn grpc_frame_bytes(payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(5 + payload.len());
        out.push(0);
        out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        out.extend_from_slice(payload);
        out
    }

    #[tokio::test]
    async fn coalesced_h2_session_chunk_preserves_in_order_turn_transitions_and_abort_on_drop() {
        let dir = TempDir::new("coalesced-session");
        let store = GatewayStore::open(&dir.0).unwrap();
        let key = store
            .admin()
            .create_key(CreateKeyInput {
                name: "sess".to_owned(),
                notes: None,
            })
            .await
            .unwrap();
        let metrics = Arc::new(GatewayMetrics::new());

        // Build Turn 1 Completed + Turn 2 Started coalesced in a SINGLE HTTP/2 DATA chunk.
        let mut info = Vec::new();
        encode_len_field(1, b"cont_1", &mut info);
        encode_len_field(6, b"qwen3-coder-30b", &mut info);

        let mut tc = Vec::new();
        encode_len_field(1, &info, &mut tc);
        encode_len_field(2, b"stop", &mut tc);
        encode_varint_field(3, 500, &mut tc);
        encode_varint_field(4, 300, &mut tc);
        encode_varint_field(5, 40, &mut tc);
        encode_varint_field(6, 12, &mut tc);
        encode_varint_field(7, 55, &mut tc);

        let mut ev_completed = Vec::new();
        encode_varint_field(1, 1, &mut ev_completed);
        encode_len_field(6, &tc, &mut ev_completed);

        let mut ev_started = Vec::new();
        encode_varint_field(1, 2, &mut ev_started);
        encode_len_field(2, b"", &mut ev_started);

        let t1_frame = grpc_frame_bytes(&ev_completed);
        let t2_frame = grpc_frame_bytes(&ev_started);
        let mut coalesced = t1_frame.clone();
        coalesced.extend_from_slice(&t2_frame);

        let shared = Arc::new(GrpcStreamShared::new(64));
        shared.mark_turn_started();
        let t1_start_ms = shared.turn_started_ms().unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;

        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
        tx.send(Ok(Frame::data(Bytes::from(coalesced))))
            .await
            .unwrap();
        // Keep sender alive so we can inspect live state before abruptly dropping the body.
        let stream = futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        let upstream = StreamBody::new(Box::pin(stream));

        let fin = make_finalizer(
            &store,
            &key.key.id,
            Arc::clone(&metrics),
            ContinuationRpc::Session.full_path(),
            "continuations",
        );
        let mut body = GrpcTapBody::new(
            upstream,
            ContinuationRpc::Session,
            None,
            Arc::clone(&shared),
            fin,
            ActiveStreamGuard::new(Arc::clone(&metrics)),
            BodyBudget::new(MAX_GRPC_FRAME_BYTES, Arc::clone(&metrics)),
        );

        // Read the single coalesced chunk.
        let frame = body.frame().await.unwrap().unwrap();
        assert!(frame.is_data());

        // Turn 2 must still be in progress with a fresh start timestamp!
        assert!(shared.is_turn_active());
        let t2_start_ms = shared
            .turn_started_ms()
            .expect("Turn 2 must have a fresh start timestamp");
        assert!(t2_start_ms >= t1_start_ms);

        // Abruptly disconnect (drop body without Completed or trailers).
        drop(body);
        drop(tx);

        store.logs().flush().await.unwrap();
        let page = store
            .read_pool()
            .query_requests(RequestLogFilter::default())
            .await
            .unwrap();
        assert_eq!(page.items.len(), 2);

        let t0 = page
            .items
            .iter()
            .find(|r| r.request_id == "req_test_1:t0")
            .expect("Turn 1 logged cleanly");
        assert_eq!(t0.status, 200);
        assert_eq!(t0.error_code, None);
        assert_eq!(t0.prompt_tokens, Some(500));
        assert_eq!(t0.cached_tokens, Some(300));
        assert_eq!(t0.completion_tokens, Some(40));
        assert_eq!(t0.served_model.as_deref(), Some("qwen3-coder-30b"));
        assert_eq!(
            t0.bytes_out,
            t1_frame.len() as u64,
            "Turn 1 bytes_out must reflect only Turn 1's frame bytes, not coalesced Turn 2 bytes"
        );

        let t1 = page
            .items
            .iter()
            .find(|r| r.request_id == "req_test_1:t1")
            .expect("Turn 2 logged abort error on Drop");
        assert_eq!(t1.status, 200);
        assert!(t1.error_code.is_some());
        assert_eq!(t1.started_at_ms, t2_start_ms);
        assert_eq!(
            t1.bytes_out,
            t2_frame.len() as u64,
            "Turn 2 bytes_out must reflect Turn 2's frame bytes from the coalesced chunk"
        );

        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn session_error_event_uses_http_200_caps_utf8_detail_and_get_continuation_extracts_model()
     {
        let dir = TempDir::new("session-err-and-get");
        let store = GatewayStore::open(&dir.0).unwrap();
        let key = store
            .admin()
            .create_key(CreateKeyInput {
                name: "err".to_owned(),
                notes: None,
            })
            .await
            .unwrap();
        let metrics = Arc::new(GatewayMetrics::new());

        // Multibyte UTF-8 error detail > 256 chars.
        let long_detail: String = "é".repeat(300);
        let mut err_sub = Vec::new();
        encode_len_field(1, long_detail.as_bytes(), &mut err_sub);
        let mut ev_err = Vec::new();
        encode_varint_field(1, 1, &mut ev_err);
        encode_len_field(7, &err_sub, &mut ev_err);

        let shared = Arc::new(GrpcStreamShared::new(0));
        let upstream = http_body_util::Full::new(Bytes::from(grpc_frame_bytes(&ev_err)));
        let fin = make_finalizer(
            &store,
            &key.key.id,
            Arc::clone(&metrics),
            ContinuationRpc::Session.full_path(),
            "continuations",
        );
        let body = GrpcTapBody::new(
            upstream,
            ContinuationRpc::Session,
            Some("0".to_owned()),
            shared,
            fin,
            ActiveStreamGuard::new(Arc::clone(&metrics)),
            BodyBudget::new(MAX_GRPC_FRAME_BYTES, Arc::clone(&metrics)),
        );
        let _ = body.collect().await.unwrap();

        // Direct GetContinuation response (`ContinuationInfo` with field 1 continuation_id and field 6 model_id).
        let mut direct_info = Vec::new();
        encode_len_field(1, b"cont_42", &mut direct_info);
        encode_len_field(6, b"qwen3-coder-next", &mut direct_info);

        let mut get_fin = make_finalizer(
            &store,
            &key.key.id,
            Arc::clone(&metrics),
            ContinuationRpc::GetContinuation.full_path(),
            "continuations",
        );
        get_fin.request_id = "req_get_1".to_owned();
        let get_body = GrpcTapBody::new(
            http_body_util::Full::new(Bytes::from(grpc_frame_bytes(&direct_info))),
            ContinuationRpc::GetContinuation,
            Some("0".to_owned()),
            Arc::new(GrpcStreamShared::new(0)),
            get_fin,
            ActiveStreamGuard::new(Arc::clone(&metrics)),
            BodyBudget::new(MAX_GRPC_FRAME_BYTES, Arc::clone(&metrics)),
        );
        let _ = get_body.collect().await.unwrap();

        store.logs().flush().await.unwrap();
        let page = store
            .read_pool()
            .query_requests(RequestLogFilter::default())
            .await
            .unwrap();
        let err_row = page
            .items
            .iter()
            .find(|r| r.request_id == "req_test_1:t0")
            .unwrap();
        assert_eq!(err_row.status, 200);
        assert_eq!(
            err_row.error_code.as_deref().map(|s| s.chars().count()),
            Some(MAX_SESSION_ERROR_DETAIL_CHARS)
        );

        let get_row = page
            .items
            .iter()
            .find(|r| r.request_id == "req_get_1")
            .unwrap();
        assert_eq!(get_row.served_model.as_deref(), Some("qwen3-coder-next"));

        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn errored_sse_stream_does_not_bump_parse_fallbacks_on_truncated_line() {
        let dir = TempDir::new("sse-err");
        let store = GatewayStore::open(&dir.0).unwrap();
        let key = store
            .admin()
            .create_key(CreateKeyInput {
                name: "sse-err".to_owned(),
                notes: None,
            })
            .await
            .unwrap();
        let metrics = Arc::new(GatewayMetrics::new());

        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
        tx.send(Ok(Frame::data(Bytes::from_static(
            b"data: {\"id\":\"c1\",\"model\":\"qwen3-32b\",\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: {\"truncated_json\":",
        ))))
        .await
        .unwrap();
        tx.send(Err(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "upstream reset",
        )))
        .await
        .unwrap();
        drop(tx);

        let stream = futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        let upstream = StreamBody::new(Box::pin(stream));

        let fin = make_finalizer(
            &store,
            &key.key.id,
            Arc::clone(&metrics),
            "/v1/chat/completions",
            "openai",
        );
        let body = SseTransformBody::new(
            upstream,
            SseProtocol::OpenAiChat,
            String::new(),
            false,
            false,
            fin,
            ActiveStreamGuard::new(Arc::clone(&metrics)),
        );

        assert!(body.collect().await.is_err());
        assert_eq!(
            metrics.parse_fallbacks_total(),
            0,
            "errored SSE stream must not flush truncated trailing line into parse_fallbacks_total"
        );

        store.logs().flush().await.unwrap();
        let page = store
            .read_pool()
            .query_requests(RequestLogFilter::default())
            .await
            .unwrap();
        assert_eq!(page.items.len(), 1);
        assert_eq!(
            page.items[0].error_code.as_deref(),
            Some("upstream_stream_error")
        );
        assert_eq!(page.items[0].served_model.as_deref(), Some("qwen3-32b"));

        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn grpc_request_tap_enforces_frame_limit_and_compression_flag_in_constant_memory() {
        assert!(
            std::mem::size_of::<RequestHeaderTap>() <= 32,
            "RequestHeaderTap must stay tiny and constant-memory (got {} bytes)",
            std::mem::size_of::<RequestHeaderTap>()
        );

        let metrics = Arc::new(GatewayMetrics::new());

        // 1. Oversized uncompressed frame (> 64 MiB) is rejected on Append without buffering.
        let mut oversized_hdr = [0u8; 5];
        oversized_hdr[0] = 0;
        oversized_hdr[1..5].copy_from_slice(&((MAX_GRPC_FRAME_BYTES + 1) as u32).to_be_bytes());
        let tap_oversized = GrpcRequestTapBody::new(
            http_body_util::Full::new(Bytes::copy_from_slice(&oversized_hdr)),
            ContinuationRpc::Append,
            Arc::new(GrpcStreamShared::new(0)),
            Arc::clone(&metrics),
        );
        assert!(tap_oversized.collect().await.is_err());

        // 2. Oversized compressed frame (> 64 MiB) is rejected on Session.
        oversized_hdr[0] = 1;
        let tap_comp = GrpcRequestTapBody::new(
            http_body_util::Full::new(Bytes::copy_from_slice(&oversized_hdr)),
            ContinuationRpc::Session,
            Arc::new(GrpcStreamShared::new(0)),
            Arc::clone(&metrics),
        );
        assert!(tap_comp.collect().await.is_err());

        // 3. Invalid compression flag (> 1) is rejected and increments proto_invalid.
        let bad_flag = [2u8, 0, 0, 0, 0];
        let tap_bad = GrpcRequestTapBody::new(
            http_body_util::Full::new(Bytes::copy_from_slice(&bad_flag)),
            ContinuationRpc::Session,
            Arc::new(GrpcStreamShared::new(0)),
            Arc::clone(&metrics),
        );
        assert!(tap_bad.collect().await.is_err());
        assert_eq!(
            metrics.malformed_requests(MalformedRequestReason::ProtoInvalid),
            1
        );

        // 4. A 17 MiB uncompressed StartTurn frame is detected from its leading tag byte
        //    without buffering the payload and marks the turn active.
        let mut big_start = Vec::with_capacity(17 * 1024 * 1024 + 64);
        let mut inner_start = Vec::new();
        encode_len_field(1, b"cont_parent_17m", &mut inner_start);
        encode_len_field(99, &vec![b'z'; 17 * 1024 * 1024], &mut inner_start);
        encode_len_field(1, &inner_start, &mut big_start);
        let framed_17m = grpc_frame_bytes(&big_start);
        let shared = Arc::new(GrpcStreamShared::new(0));
        let tap_17m = GrpcRequestTapBody::new(
            http_body_util::Full::new(Bytes::from(framed_17m)),
            ContinuationRpc::Session,
            Arc::clone(&shared),
            Arc::clone(&metrics),
        );
        let _ = tap_17m
            .collect()
            .await
            .expect("17 MiB frame within 64 MiB cap");
        assert!(
            shared.is_turn_active(),
            "17 MiB StartTurn frame must be detected from leading protobuf tag"
        );
    }

    #[tokio::test]
    async fn grpc_response_tap_skips_oversized_frame_on_budget_exhaustion_without_killing_stream() {
        let dir = TempDir::new("grpc-tap-budget");
        let store = GatewayStore::open(&dir.0).unwrap();
        let key = store
            .admin()
            .create_key(CreateKeyInput {
                name: "tap-budget".to_owned(),
                notes: None,
            })
            .await
            .unwrap();
        let metrics = Arc::new(GatewayMetrics::new());
        // Tight 64 KiB budget; send a 128 KiB frame followed by a normal small frame.
        let budget = BodyBudget::new(64 * 1024, Arc::clone(&metrics));

        let big_payload = vec![0x0a; 128 * 1024];
        let mut small_info = Vec::new();
        encode_len_field(1, b"cont_after_big", &mut small_info);
        encode_len_field(6, b"qwen3-small", &mut small_info);

        let mut wire = grpc_frame_bytes(&big_payload);
        let small_frame = grpc_frame_bytes(&small_info);
        wire.extend_from_slice(&small_frame);
        let expected_wire = wire.clone();

        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(16);
        for chunk in wire.chunks(32 * 1024) {
            tx.send(Ok(Frame::data(Bytes::copy_from_slice(chunk))))
                .await
                .unwrap();
        }
        let mut trailers = HeaderMap::new();
        trailers.insert("grpc-status", http::HeaderValue::from_static("0"));
        tx.send(Ok(Frame::trailers(trailers))).await.unwrap();
        drop(tx);
        let stream = futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });

        let fin = make_finalizer(
            &store,
            &key.key.id,
            Arc::clone(&metrics),
            ContinuationRpc::GetContinuation.full_path(),
            "continuations",
        );
        let body = GrpcTapBody::new(
            StreamBody::new(Box::pin(stream)),
            ContinuationRpc::GetContinuation,
            None,
            Arc::new(GrpcStreamShared::new(0)),
            fin,
            ActiveStreamGuard::new(Arc::clone(&metrics)),
            budget.clone(),
        );

        let collected = body.collect().await.expect("stream must stay intact");
        assert_eq!(collected.to_bytes(), expected_wire);
        assert_eq!(
            metrics.admission_rejected(AdmissionRejectionReason::TapBudget),
            1
        );
        assert_eq!(metrics.body_budget_used_bytes(), 0);
        assert_eq!(budget.available_permits(), 1);

        store.logs().flush().await.unwrap();
        let page = store
            .read_pool()
            .query_requests(RequestLogFilter::default())
            .await
            .unwrap();
        assert_eq!(page.items[0].served_model.as_deref(), Some("qwen3-small"));

        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn sse_and_passthrough_client_disconnect_logs_499_client_disconnected() {
        let dir = TempDir::new("client-disc");
        let store = GatewayStore::open(&dir.0).unwrap();
        let key = store
            .admin()
            .create_key(CreateKeyInput {
                name: "disc".to_owned(),
                notes: None,
            })
            .await
            .unwrap();
        let metrics = Arc::new(GatewayMetrics::new());

        // 1. Mid-flight SSE drop before EOF records status=499 + error_code="client_disconnected".
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
        tx.send(Ok(Frame::data(Bytes::from_static(
            b"data: {\"id\":\"c1\",\"model\":\"qwen3-32b\",\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n",
        ))))
        .await
        .unwrap();
        let stream = futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        let fin = make_finalizer(
            &store,
            &key.key.id,
            Arc::clone(&metrics),
            "/v1/chat/completions",
            "openai",
        );
        let mut sse_body = SseTransformBody::new(
            StreamBody::new(Box::pin(stream)),
            SseProtocol::OpenAiChat,
            String::new(),
            false,
            false,
            fin,
            ActiveStreamGuard::new(Arc::clone(&metrics)),
        );
        let first = sse_body.frame().await.unwrap().unwrap();
        assert!(first.is_data());
        // Simulate client disconnecting while stream is still open!
        drop(sse_body);
        drop(tx);

        // 2. Mid-flight PassthroughTapBody drop before EOF also logs 499 client_disconnected.
        let (ptx, prx) = tokio::sync::mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
        ptx.send(Ok(Frame::data(Bytes::from_static(b"chunk-1"))))
            .await
            .unwrap();
        let pstream = futures_util::stream::unfold(prx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        let mut pfin = make_finalizer(
            &store,
            &key.key.id,
            Arc::clone(&metrics),
            "/v1/videos/{id}/content",
            "media",
        );
        pfin.request_id = "req_pass_drop".to_owned();
        let mut pass_body = PassthroughTapBody::new(
            StreamBody::new(Box::pin(pstream)),
            pfin,
            false,
            Some(ActiveStreamGuard::new(Arc::clone(&metrics))),
        );
        let _ = pass_body.frame().await.unwrap().unwrap();
        drop(pass_body);
        drop(ptx);

        store.logs().flush().await.unwrap();
        let page = store
            .read_pool()
            .query_requests(RequestLogFilter::default())
            .await
            .unwrap();
        assert_eq!(page.items.len(), 2);
        for row in &page.items {
            assert_eq!(
                row.status, 499,
                "disconnect row must have status 499: {row:?}"
            );
            assert_eq!(row.error_code.as_deref(), Some("client_disconnected"));
        }
        let prom = metrics.render_prometheus(0, 0);
        assert!(prom.contains("outcome=\"error\""));

        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn session_post_turn_grpc_error_emits_final_error_row() {
        let dir = TempDir::new("session-post-err");
        let store = GatewayStore::open(&dir.0).unwrap();
        let key = store
            .admin()
            .create_key(CreateKeyInput {
                name: "post-err".to_owned(),
                notes: None,
            })
            .await
            .unwrap();
        let metrics = Arc::new(GatewayMetrics::new());

        let mut info = Vec::new();
        encode_len_field(1, b"cont_1", &mut info);
        encode_len_field(6, b"qwen3-coder-30b", &mut info);
        let mut tc = Vec::new();
        encode_len_field(1, &info, &mut tc);
        encode_len_field(2, b"stop", &mut tc);
        encode_varint_field(3, 100, &mut tc);
        encode_varint_field(4, 50, &mut tc);
        encode_varint_field(5, 20, &mut tc);
        let mut ev_completed = Vec::new();
        encode_varint_field(1, 1, &mut ev_completed);
        encode_len_field(6, &tc, &mut ev_completed);

        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
        tx.send(Ok(Frame::data(Bytes::from(grpc_frame_bytes(
            &ev_completed,
        )))))
        .await
        .unwrap();
        let mut trailers = HeaderMap::new();
        trailers.insert("grpc-status", http::HeaderValue::from_static("13"));
        tx.send(Ok(Frame::trailers(trailers))).await.unwrap();
        drop(tx);

        let stream = futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        let shared = Arc::new(GrpcStreamShared::new(32));
        shared.mark_turn_started();
        let fin = make_finalizer(
            &store,
            &key.key.id,
            Arc::clone(&metrics),
            ContinuationRpc::Session.full_path(),
            "continuations",
        );
        let body = GrpcTapBody::new(
            StreamBody::new(Box::pin(stream)),
            ContinuationRpc::Session,
            None,
            shared,
            fin,
            ActiveStreamGuard::new(Arc::clone(&metrics)),
            BodyBudget::new(MAX_GRPC_FRAME_BYTES, Arc::clone(&metrics)),
        );
        let _ = body.collect().await.unwrap();

        store.logs().flush().await.unwrap();
        let page = store
            .read_pool()
            .query_requests(RequestLogFilter::default())
            .await
            .unwrap();
        assert_eq!(page.items.len(), 2);
        let t0 = page
            .items
            .iter()
            .find(|r| r.request_id == "req_test_1:t0")
            .unwrap();
        assert_eq!(t0.error_code, None);
        assert_eq!(t0.prompt_tokens, Some(100));

        let t1 = page
            .items
            .iter()
            .find(|r| r.request_id == "req_test_1:t1")
            .expect("post-turn grpc-status: 13 must emit final error row");
        assert_eq!(t1.error_code.as_deref(), Some("grpc_13"));
        assert_eq!(t1.prompt_tokens, None);
        assert_eq!(t1.completion_tokens, None);

        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn sse_supports_lone_cr_line_endings_and_reuses_line_buffer() {
        let dir = TempDir::new("sse-cr");
        let store = GatewayStore::open(&dir.0).unwrap();
        let key = store
            .admin()
            .create_key(CreateKeyInput {
                name: "cr".to_owned(),
                notes: None,
            })
            .await
            .unwrap();
        let metrics = Arc::new(GatewayMetrics::new());

        let raw_sse = concat!(
            ": ping\r",
            "\r",
            "data: {\"id\":\"c1\",\"model\":\"qwen3-32b\",\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\r",
            "\r",
            "data: {\"id\":\"c1\",\"model\":\"qwen3-32b\",\"choices\":[],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":5,\"total_tokens\":15}}\r",
            "\r",
            "data: [DONE]\r\r"
        );

        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
        let bytes_owned = raw_sse.as_bytes().to_vec();
        tokio::spawn(async move {
            for b in bytes_owned {
                tx.send(Ok(Frame::data(Bytes::copy_from_slice(&[b]))))
                    .await
                    .unwrap();
            }
        });
        let stream = futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });

        let fin = make_finalizer(
            &store,
            &key.key.id,
            Arc::clone(&metrics),
            "/v1/chat/completions",
            "openai",
        );
        let mut body = SseTransformBody::new(
            StreamBody::new(Box::pin(stream)),
            SseProtocol::OpenAiChat,
            "spark/".to_owned(),
            true,
            false,
            fin,
            ActiveStreamGuard::new(Arc::clone(&metrics)),
        );
        let initial_cap = body.line_buf.capacity();
        assert!(initial_cap >= 4096);

        let mut out = Vec::new();
        while let Some(frame) = body.frame().await {
            if let Some(d) = frame.unwrap().data_ref() {
                out.extend_from_slice(d);
            }
        }
        assert!(
            body.line_buf.capacity() >= 4096,
            "line_buf capacity must be retained across lines without per-line reallocation"
        );
        let text = String::from_utf8(out).unwrap();
        assert!(text.contains("\"model\":\"spark/qwen3-32b\""));
        assert!(!text.contains("\"choices\":[]"));
        assert!(text.contains("data: [DONE]\r"));
        assert_eq!(metrics.parse_fallbacks_total(), 0);

        store.logs().flush().await.unwrap();
        let page = store
            .read_pool()
            .query_requests(RequestLogFilter::default())
            .await
            .unwrap();
        assert_eq!(page.items[0].prompt_tokens, Some(10));
        assert_eq!(page.items[0].completion_tokens, Some(5));
        assert_eq!(page.items[0].total_tokens, Some(15));

        store.shutdown().await.unwrap();
    }

    #[test]
    fn token_extraction_clamps_negatives_and_saturates_overflow() {
        let neg_openai = br#"{"model":"m","usage":{"prompt_tokens":-5,"completion_tokens":-3,"prompt_cache_hit_tokens":-1}}"#;
        let (_, u_neg) = extract_json_usage_and_model_bytes(neg_openai, "openai").unwrap();
        assert_eq!(u_neg.prompt_tokens, Some(0));
        assert_eq!(u_neg.completion_tokens, Some(0));
        assert_eq!(u_neg.total_tokens, Some(0));
        assert_eq!(u_neg.cached_tokens, Some(0));

        let max_val = i64::MAX;
        let max_openai = format!(
            r#"{{"model":"m","usage":{{"prompt_tokens":{max_val},"completion_tokens":100}}}}"#
        );
        let (_, u_max) =
            extract_json_usage_and_model_bytes(max_openai.as_bytes(), "openai").unwrap();
        assert_eq!(u_max.total_tokens, Some(i64::MAX));

        let max_anth = format!(
            r#"{{"model":"m","usage":{{"input_tokens":{max_val},"cache_read_input_tokens":50,"cache_creation_input_tokens":20,"output_tokens":10}}}}"#
        );
        let (_, u_anth) =
            extract_json_usage_and_model_bytes(max_anth.as_bytes(), "anthropic").unwrap();
        assert_eq!(u_anth.prompt_tokens, Some(i64::MAX));
        assert_eq!(u_anth.total_tokens, Some(i64::MAX));

        let max_resp = format!(
            r#"{{"model":"m","usage":{{"input_tokens":{max_val},"output_tokens":50,"input_tokens_details":{{"cached_tokens":-10}}}}}}"#
        );
        let (_, u_resp) =
            extract_json_usage_and_model_bytes(max_resp.as_bytes(), "responses").unwrap();
        assert_eq!(u_resp.total_tokens, Some(i64::MAX));
        assert_eq!(u_resp.cached_tokens, Some(0));
    }

    #[tokio::test]
    async fn read_bounded_or_spill_preserves_trailers_on_buffered_and_spilled() {
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
        tx.send(Ok(Frame::data(Bytes::from_static(b"{\"ok\":true}"))))
            .await
            .unwrap();
        let mut tr = HeaderMap::new();
        tr.insert(
            "x-trailer-digest",
            http::HeaderValue::from_static("sha256=abc"),
        );
        tx.send(Ok(Frame::trailers(tr))).await.unwrap();
        drop(tx);
        let stream = futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });

        match read_bounded_or_spill(StreamBody::new(Box::pin(stream)), 1024, None)
            .await
            .unwrap()
        {
            BufferedOrSpilled::Buffered {
                body,
                trailers,
                permit,
            } => {
                assert!(permit.is_none());
                assert_eq!(&body[..], b"{\"ok\":true}");
                assert_eq!(
                    trailers
                        .as_ref()
                        .and_then(|t| t.get("x-trailer-digest"))
                        .and_then(|v| v.to_str().ok()),
                    Some("sha256=abc")
                );
            }
            BufferedOrSpilled::Spilled { .. } => panic!("expected Buffered"),
        }
    }

    #[tokio::test]
    async fn read_bounded_or_spill_enforces_single_aggregate_budget_wait_deadline() {
        let metrics = Arc::new(GatewayMetrics::new());
        // 1 permit = 64 KiB budget; hold it so every chunk after the first 64 KiB must wait.
        let budget = BodyBudget::new(BODY_BUDGET_PERMIT_BYTES, Arc::clone(&metrics));
        let mut holder = None;
        budget
            .try_grow_permit(&mut holder, BODY_BUDGET_PERMIT_BYTES)
            .unwrap();

        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(8);
        // Send 3 chunks of 1 KiB each; first chunk waits for the single 60ms deadline and
        // spills without ever resetting the wait on subsequent chunks.
        for _ in 0..3 {
            tx.send(Ok(Frame::data(Bytes::from(vec![b'x'; 1024]))))
                .await
                .unwrap();
        }
        drop(tx);
        let stream = futures_util::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });

        let start = Instant::now();
        let res = read_bounded_or_spill(
            StreamBody::new(Box::pin(stream)),
            MAX_JSON_BUFFER_BYTES,
            Some((&budget, Some(Duration::from_millis(60)))),
        )
        .await
        .unwrap();
        let elapsed = start.elapsed();

        assert!(
            matches!(
                res,
                BufferedOrSpilled::Spilled {
                    reason: SpillReason::BudgetExhausted,
                    ..
                }
            ),
            "contended body must spill with BudgetExhausted"
        );
        assert!(
            elapsed < Duration::from_millis(300),
            "aggregate deadline must not reset per chunk (elapsed={elapsed:?})"
        );

        // Now verify multi-chunk spill where chunk 1 acquires 1 free permit immediately,
        // chunk 2 waits ~50ms until holder_temp releases, and chunk 3 hits the remaining
        // ~30ms of the SAME 80ms aggregate deadline instead of getting a fresh 80ms.
        let budget3 = BodyBudget::new(3 * BODY_BUDGET_PERMIT_BYTES, Arc::clone(&metrics));
        let mut holder_temp = None;
        let mut holder_perm = None;
        budget3
            .try_grow_permit(&mut holder_temp, BODY_BUDGET_PERMIT_BYTES)
            .unwrap();
        budget3
            .try_grow_permit(&mut holder_perm, BODY_BUDGET_PERMIT_BYTES)
            .unwrap();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            drop(holder_temp);
        });
        let (tx3, rx3) = tokio::sync::mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(8);
        // Chunk 1: 64 KiB (uses the 1 free permit).
        tx3.send(Ok(Frame::data(Bytes::from(vec![
            b'1';
            BODY_BUDGET_PERMIT_BYTES
        ]))))
        .await
        .unwrap();
        // Chunk 2: 64 KiB (waits ~50ms for holder_temp to release).
        tx3.send(Ok(Frame::data(Bytes::from(vec![
            b'2';
            BODY_BUDGET_PERMIT_BYTES
        ]))))
        .await
        .unwrap();
        // Chunk 3: 64 KiB (blocked on holder_perm; only ~30ms left of the 80ms aggregate wait).
        tx3.send(Ok(Frame::data(Bytes::from(vec![
            b'3';
            BODY_BUDGET_PERMIT_BYTES
        ]))))
        .await
        .unwrap();
        drop(tx3);
        let stream3 = futures_util::stream::unfold(rx3, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });

        let start3 = Instant::now();
        let res3 = read_bounded_or_spill(
            StreamBody::new(Box::pin(stream3)),
            MAX_JSON_BUFFER_BYTES,
            Some((&budget3, Some(Duration::from_millis(80)))),
        )
        .await
        .unwrap();
        let elapsed3 = start3.elapsed();
        assert!(matches!(
            res3,
            BufferedOrSpilled::Spilled {
                reason: SpillReason::BudgetExhausted,
                ..
            }
        ));
        // If chunk 3 reset the 80ms timer after chunk 2 waited 50ms, elapsed3 would be >= 130ms.
        assert!(
            elapsed3 < Duration::from_millis(125),
            "chunk 3 must share aggregate 80ms deadline with chunk 2 (elapsed={elapsed3:?})"
        );
        drop(res3);
        drop(holder_perm);
        drop(holder);
        assert_eq!(metrics.body_budget_used_bytes(), 0);
    }

    #[test]
    fn request_header_tap_detects_start_turn_after_unknown_and_wrong_wire_type_fields() {
        fn encode_fixed64_field(field_num: u32, val: u64, out: &mut Vec<u8>) {
            encode_varint((u64::from(field_num) << 3) | 1, out);
            out.extend_from_slice(&val.to_le_bytes());
        }
        fn encode_fixed32_field(field_num: u32, val: u32, out: &mut Vec<u8>) {
            encode_varint((u64::from(field_num) << 3) | 5, out);
            out.extend_from_slice(&val.to_le_bytes());
        }

        // 1. StartTurn (field 1, wire type 2) appearing after unknown leading fields of all
        //    supported wire types (varint, fixed64, length-delimited, fixed32), fed 1 byte
        //    at a time to exercise every chunk boundary transition.
        let mut msg1 = Vec::new();
        encode_varint_field(99, 0x1_0000_0001, &mut msg1);
        encode_fixed64_field(98, 0x0102_0304_0506_0708, &mut msg1);
        encode_len_field(97, b"unknown-leading-bytes", &mut msg1);
        encode_fixed32_field(96, 0xdead_beef, &mut msg1);
        let mut start_turn = Vec::new();
        encode_len_field(1, b"cont_parent", &mut start_turn);
        encode_len_field(1, &start_turn, &mut msg1);
        let wire1 = grpc_frame_bytes(&msg1);

        let mut tap = RequestHeaderTap::new(MAX_GRPC_FRAME_BYTES, true);
        let mut frames = Vec::new();
        let mut invalid_count = 0usize;
        for byte in &wire1 {
            tap.feed(
                std::slice::from_ref(byte),
                |is_start, wire_bytes| frames.push((is_start, wire_bytes)),
                || invalid_count += 1,
            )
            .unwrap();
        }
        assert_eq!(invalid_count, 0);
        assert_eq!(frames, vec![(true, wire1.len() as u64)]);

        // 2. StartTurn appearing after a wrong-wire-type field 1 (field 1 wire type 0 varint
        //    and field 1 wire type 5 fixed32), also fed 1 byte at a time.
        let mut msg2 = Vec::new();
        encode_varint_field(1, 42, &mut msg2);
        encode_fixed32_field(1, 7, &mut msg2);
        encode_len_field(1, &start_turn, &mut msg2);
        let wire2 = grpc_frame_bytes(&msg2);

        frames.clear();
        for byte in &wire2 {
            tap.feed(
                std::slice::from_ref(byte),
                |is_start, wire_bytes| frames.push((is_start, wire_bytes)),
                || invalid_count += 1,
            )
            .unwrap();
        }
        assert_eq!(invalid_count, 0);
        assert_eq!(frames, vec![(true, wire2.len() as u64)]);

        // 3. Message with only wrong-wire-type field 1 does NOT trigger StartTurn.
        let mut msg3 = Vec::new();
        encode_varint_field(1, 123, &mut msg3);
        let wire3 = grpc_frame_bytes(&msg3);
        frames.clear();
        tap.feed(
            &wire3,
            |is_start, wire_bytes| frames.push((is_start, wire_bytes)),
            || invalid_count += 1,
        )
        .unwrap();
        assert_eq!(invalid_count, 0);
        assert_eq!(frames, vec![(false, wire3.len() as u64)]);

        // 4. Invalid wire type (wire type 3 = start group) aborts scanning without false-positive
        //    StartTurn, increments proto_invalid, and still parses the next valid gRPC frame.
        let mut bad_msg = Vec::new();
        encode_varint((2u64 << 3) | 3, &mut bad_msg); // illegal wire type 3
        encode_len_field(1, &start_turn, &mut bad_msg); // must NOT be scanned after illegal tag
        let mut combined = grpc_frame_bytes(&bad_msg);
        combined.extend_from_slice(&wire1);

        frames.clear();
        tap.feed(
            &combined,
            |is_start, wire_bytes| frames.push((is_start, wire_bytes)),
            || invalid_count += 1,
        )
        .unwrap();
        assert_eq!(invalid_count, 1);
        assert_eq!(
            frames,
            vec![
                (false, (5 + bad_msg.len()) as u64),
                (true, wire1.len() as u64)
            ]
        );
    }

    #[test]
    fn body_budget_update_and_set_reserved_bytes_fail_closed_and_drop_exact() {
        let metrics = Arc::new(GatewayMetrics::new());
        let budget = BodyBudget::new(2 * BODY_BUDGET_PERMIT_BYTES, Arc::clone(&metrics));

        let mut p1 = None;
        budget.try_grow_permit(&mut p1, 60 * 1024).unwrap();
        assert_eq!(metrics.body_budget_used_bytes(), 60 * 1024);

        // Hold the second permit so p1 cannot grow beyond 1 permit (64 KiB).
        let mut p2 = None;
        budget
            .try_grow_permit(&mut p2, BODY_BUDGET_PERMIT_BYTES)
            .unwrap();
        assert_eq!(
            metrics.body_budget_used_bytes(),
            (60 * 1024 + BODY_BUDGET_PERMIT_BYTES) as u64
        );

        // Post-rewrite growth of p1 to 90 KiB fails closed with BudgetExhausted instead of
        // silently clamping under-accounted bytes.
        assert_eq!(
            budget.update_reserved_bytes(&mut p1, 90 * 1024),
            Err(BudgetExhausted)
        );
        assert_eq!(p1.as_ref().unwrap().reserved_bytes(), 60 * 1024);
        assert_eq!(
            metrics.body_budget_used_bytes(),
            (60 * 1024 + BODY_BUDGET_PERMIT_BYTES) as u64
        );

        // Direct set_reserved_bytes above granted capacity also fails closed without clamping.
        assert_eq!(
            p1.as_mut().unwrap().set_reserved_bytes(usize::MAX),
            Err(BudgetExhausted)
        );
        assert_eq!(p1.as_ref().unwrap().reserved_bytes(), 60 * 1024);

        // Shrinking within granted capacity succeeds and decrements the live gauge.
        budget.update_reserved_bytes(&mut p1, 32 * 1024).unwrap();
        assert_eq!(p1.as_ref().unwrap().reserved_bytes(), 32 * 1024);
        assert_eq!(
            metrics.body_budget_used_bytes(),
            (32 * 1024 + BODY_BUDGET_PERMIT_BYTES) as u64
        );

        // Dropping p2 frees 1 permit; updating p1 to 90 KiB can now grow p1 to 2 permits.
        drop(p2);
        budget.update_reserved_bytes(&mut p1, 90 * 1024).unwrap();
        assert_eq!(p1.as_ref().unwrap().held_permits(), 2);
        assert_eq!(p1.as_ref().unwrap().reserved_bytes(), 90 * 1024);
        assert_eq!(metrics.body_budget_used_bytes(), 90 * 1024);

        // Dropping p1 returns the gauge to exact 0.
        drop(p1);
        assert_eq!(metrics.body_budget_used_bytes(), 0);
        assert_eq!(budget.available_permits(), 2);
    }

    struct FixedLengthBody {
        chunks: VecDeque<Bytes>,
    }

    impl FixedLengthBody {
        fn new(chunks: impl IntoIterator<Item = Bytes>) -> Self {
            Self {
                chunks: chunks.into_iter().collect(),
            }
        }
    }

    impl HttpBody for FixedLengthBody {
        type Data = Bytes;
        type Error = std::convert::Infallible;

        fn poll_frame(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
            let this = self.get_mut();
            match this.chunks.pop_front() {
                Some(data) => Poll::Ready(Some(Ok(Frame::data(data)))),
                None => Poll::Ready(None),
            }
        }

        fn is_end_stream(&self) -> bool {
            self.chunks.is_empty()
        }

        fn size_hint(&self) -> http_body::SizeHint {
            let remaining: u64 = self.chunks.iter().map(|c| c.len() as u64).sum();
            http_body::SizeHint::with_exact(remaining)
        }
    }

    #[tokio::test]
    async fn passthrough_and_spilled_body_finalize_without_none_poll_and_preserve_499_on_disconnect()
     {
        let dir = TempDir::new("passthrough-eos");
        let store = GatewayStore::open(&dir.0).unwrap();
        let key = store
            .admin()
            .create_key(CreateKeyInput {
                name: "eos".to_owned(),
                notes: None,
            })
            .await
            .unwrap();
        let metrics = Arc::new(GatewayMetrics::new());

        // 1. Content-Length: N final frame EOS dropped without polling None.
        let mut fin_cl = make_finalizer(
            &store,
            &key.key.id,
            Arc::clone(&metrics),
            "/v1/audio/translations",
            "media",
        );
        fin_cl.request_id = "req_cl_n".to_owned();
        let mut tap_cl = PassthroughTapBody::new(
            FixedLengthBody::new([Bytes::from_static(b"hello "), Bytes::from_static(b"world")]),
            fin_cl,
            true,
            Some(ActiveStreamGuard::new(Arc::clone(&metrics))),
        );
        assert!(!tap_cl.is_end_stream());
        let f1 = tap_cl.frame().await.unwrap().unwrap();
        assert_eq!(f1.into_data().unwrap(), Bytes::from_static(b"hello "));
        assert!(!tap_cl.is_end_stream());
        assert_eq!(metrics.active_streams(), 1);
        let f2 = tap_cl.frame().await.unwrap().unwrap();
        assert_eq!(f2.into_data().unwrap(), Bytes::from_static(b"world"));
        assert!(tap_cl.is_end_stream());
        assert_eq!(metrics.active_streams(), 0);
        drop(tap_cl);

        // 2. Content-Length: 0 (200 OK) and 204 No Content dropped without ever polling poll_frame().
        for (req_id, status) in [("req_cl_0", 200u16), ("req_204", 204u16)] {
            let mut fin_empty = make_finalizer(
                &store,
                &key.key.id,
                Arc::clone(&metrics),
                "/v1/audio/translations",
                "media",
            );
            fin_empty.request_id = req_id.to_owned();
            fin_empty.status = status;
            let tap_empty = PassthroughTapBody::new(
                FixedLengthBody::new([]),
                fin_empty,
                false,
                Some(ActiveStreamGuard::new(Arc::clone(&metrics))),
            );
            assert!(tap_empty.is_end_stream());
            assert_eq!(metrics.active_streams(), 1);
            drop(tap_empty);
            assert_eq!(metrics.active_streams(), 0);
        }

        // 3. Chunked trailers dropped right after Frame::trailers without polling None.
        let (tr_tx, tr_rx) = tokio::sync::mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
        tr_tx
            .send(Ok(Frame::data(Bytes::from_static(b"chunked-body"))))
            .await
            .unwrap();
        let mut trailers = HeaderMap::new();
        trailers.insert("x-digest", http::HeaderValue::from_static("ok"));
        tr_tx.send(Ok(Frame::trailers(trailers))).await.unwrap();
        let tr_stream = futures_util::stream::unfold(tr_rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        let mut fin_tr =
            make_finalizer(&store, &key.key.id, Arc::clone(&metrics), "/v1/*", "openai");
        fin_tr.request_id = "req_trailers".to_owned();
        let mut tap_tr = PassthroughTapBody::new(
            StreamBody::new(Box::pin(tr_stream)),
            fin_tr,
            false,
            Some(ActiveStreamGuard::new(Arc::clone(&metrics))),
        );
        let td = tap_tr.frame().await.unwrap().unwrap();
        assert_eq!(td.into_data().unwrap(), Bytes::from_static(b"chunked-body"));
        assert_eq!(metrics.active_streams(), 1);
        let tf = tap_tr.frame().await.unwrap().unwrap();
        assert!(tf.is_trailers());
        assert_eq!(metrics.active_streams(), 0);
        drop(tap_tr);
        drop(tr_tx);

        // 4a. Spilled Content-Length body with remaining frames in `rest`, dropped at EOS without None poll.
        let spilled_multi = match read_bounded_or_spill(
            FixedLengthBody::new([
                Bytes::from_static(b"aaaa"),
                Bytes::from_static(b"bbbb"),
                Bytes::from_static(b"cccc"),
            ]),
            6,
            None,
        )
        .await
        .unwrap()
        {
            BufferedOrSpilled::Spilled { body, .. } => body,
            BufferedOrSpilled::Buffered { .. } => panic!("expected spilled body"),
        };
        let mut fin_sp1 =
            make_finalizer(&store, &key.key.id, Arc::clone(&metrics), "/v1/*", "openai");
        fin_sp1.request_id = "req_spilled_multi".to_owned();
        let mut tap_sp1 = PassthroughTapBody::new(
            spilled_multi,
            fin_sp1,
            false,
            Some(ActiveStreamGuard::new(Arc::clone(&metrics))),
        );
        assert!(!tap_sp1.is_end_stream());
        assert_eq!(
            tap_sp1.frame().await.unwrap().unwrap().into_data().unwrap(),
            Bytes::from_static(b"aaaa")
        );
        assert!(!tap_sp1.is_end_stream());
        assert_eq!(
            tap_sp1.frame().await.unwrap().unwrap().into_data().unwrap(),
            Bytes::from_static(b"bbbb")
        );
        assert!(!tap_sp1.is_end_stream());
        assert_eq!(
            tap_sp1.frame().await.unwrap().unwrap().into_data().unwrap(),
            Bytes::from_static(b"cccc")
        );
        assert!(tap_sp1.is_end_stream());
        assert_eq!(metrics.active_streams(), 0);
        drop(tap_sp1);

        // 4b. Spilled Content-Length body where the spill-triggering frame was the final chunk of `rest`.
        let spilled_last = match read_bounded_or_spill(
            FixedLengthBody::new([Bytes::from_static(b"1234"), Bytes::from_static(b"5678")]),
            6,
            None,
        )
        .await
        .unwrap()
        {
            BufferedOrSpilled::Spilled { body, .. } => body,
            BufferedOrSpilled::Buffered { .. } => panic!("expected spilled body"),
        };
        let mut fin_sp2 =
            make_finalizer(&store, &key.key.id, Arc::clone(&metrics), "/v1/*", "openai");
        fin_sp2.request_id = "req_spilled_last".to_owned();
        let mut tap_sp2 = PassthroughTapBody::new(
            spilled_last,
            fin_sp2,
            false,
            Some(ActiveStreamGuard::new(Arc::clone(&metrics))),
        );
        assert!(!tap_sp2.is_end_stream());
        assert_eq!(
            tap_sp2.frame().await.unwrap().unwrap().into_data().unwrap(),
            Bytes::from_static(b"1234")
        );
        assert!(!tap_sp2.is_end_stream());
        assert_eq!(
            tap_sp2.frame().await.unwrap().unwrap().into_data().unwrap(),
            Bytes::from_static(b"5678")
        );
        assert!(tap_sp2.is_end_stream());
        assert_eq!(metrics.active_streams(), 0);
        drop(tap_sp2);

        // 5. Genuine mid-stream disconnect (dropped while !upstream.is_end_stream()) logs 499.
        let mut fin_disc =
            make_finalizer(&store, &key.key.id, Arc::clone(&metrics), "/v1/*", "openai");
        fin_disc.request_id = "req_mid_disc".to_owned();
        let mut tap_disc = PassthroughTapBody::new(
            FixedLengthBody::new([Bytes::from_static(b"part1"), Bytes::from_static(b"part2")]),
            fin_disc,
            false,
            Some(ActiveStreamGuard::new(Arc::clone(&metrics))),
        );
        let _ = tap_disc.frame().await.unwrap().unwrap();
        assert!(!tap_disc.is_end_stream());
        drop(tap_disc);
        assert_eq!(metrics.active_streams(), 0);

        store.logs().flush().await.unwrap();
        let page = store
            .read_pool()
            .query_requests(RequestLogFilter::default())
            .await
            .unwrap();
        assert_eq!(page.items.len(), 7);

        let by_id = |id: &str| {
            page.items
                .iter()
                .find(|r| r.request_id == id)
                .unwrap_or_else(|| panic!("missing request_log row {id}"))
        };

        let r_cl = by_id("req_cl_n");
        assert_eq!(r_cl.status, 200);
        assert_eq!(r_cl.error_code, None);
        assert_eq!(r_cl.bytes_out, 11);
        assert!(r_cl.ttft_ms.is_some());

        let r_cl0 = by_id("req_cl_0");
        assert_eq!(r_cl0.status, 200);
        assert_eq!(r_cl0.error_code, None);
        assert_eq!(r_cl0.bytes_out, 0);

        let r_204 = by_id("req_204");
        assert_eq!(r_204.status, 204);
        assert_eq!(r_204.error_code, None);
        assert_eq!(r_204.bytes_out, 0);

        let r_tr = by_id("req_trailers");
        assert_eq!(r_tr.status, 200);
        assert_eq!(r_tr.error_code, None);
        assert_eq!(r_tr.bytes_out, 12);

        let r_sp1 = by_id("req_spilled_multi");
        assert_eq!(r_sp1.status, 200);
        assert_eq!(r_sp1.error_code, None);
        assert_eq!(r_sp1.bytes_out, 12);

        let r_sp2 = by_id("req_spilled_last");
        assert_eq!(r_sp2.status, 200);
        assert_eq!(r_sp2.error_code, None);
        assert_eq!(r_sp2.bytes_out, 8);

        let r_disc = by_id("req_mid_disc");
        assert_eq!(r_disc.status, 499);
        assert_eq!(r_disc.error_code.as_deref(), Some("client_disconnected"));
        assert_eq!(r_disc.bytes_out, 5);

        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn sse_transform_body_finalizes_on_trailers_without_none_poll() {
        let dir = TempDir::new("sse-trailer-eos");
        let store = GatewayStore::open(&dir.0).unwrap();
        let key = store
            .admin()
            .create_key(CreateKeyInput {
                name: "sse-trailer-key".to_owned(),
                notes: None,
            })
            .await
            .unwrap();
        let metrics = Arc::new(GatewayMetrics::new());

        let mut trailers = HeaderMap::new();
        trailers.insert("x-stream-trailer", http::HeaderValue::from_static("done"));

        // 1. Direct trailer frame (previous SSE line already ended with `\n`, so `out_buf` is empty).
        let (tx1, rx1) = tokio::sync::mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
        tx1.send(Ok(Frame::data(Bytes::from_static(
            b"data: {\"id\":\"1\",\"model\":\"m\",\"choices\":[]}\n\n",
        ))))
        .await
        .unwrap();
        tx1.send(Ok(Frame::trailers(trailers.clone())))
            .await
            .unwrap();
        let stream1 = futures_util::stream::unfold(rx1, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        let mut fin_direct = make_finalizer(
            &store,
            &key.key.id,
            Arc::clone(&metrics),
            "/v1/chat/completions",
            "openai",
        );
        fin_direct.request_id = "req_sse_tr_direct".to_owned();
        fin_direct.streaming = true;
        let mut body_direct = SseTransformBody::new(
            StreamBody::new(Box::pin(stream1)),
            SseProtocol::OpenAiChat,
            String::new(),
            false,
            false,
            fin_direct,
            ActiveStreamGuard::new(Arc::clone(&metrics)),
        );
        let f1 = body_direct.frame().await.unwrap().unwrap();
        assert!(f1.is_data());
        let f2 = body_direct.frame().await.unwrap().unwrap();
        assert!(f2.is_trailers());
        assert_eq!(metrics.active_streams(), 0);
        // Drop immediately without polling `None`, matching Hyper's trailer termination.
        drop(body_direct);
        drop(tx1);

        // 2. Buffered trailing line without trailing `\n` flushed before `pending_trailers`.
        let (tx2, rx2) = tokio::sync::mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
        tx2.send(Ok(Frame::data(Bytes::from_static(
            b"data: {\"id\":\"2\",\"model\":\"m\",\"choices\":[]}",
        ))))
        .await
        .unwrap();
        tx2.send(Ok(Frame::trailers(trailers))).await.unwrap();
        let stream2 = futures_util::stream::unfold(rx2, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        let mut fin_pending = make_finalizer(
            &store,
            &key.key.id,
            Arc::clone(&metrics),
            "/v1/chat/completions",
            "openai",
        );
        fin_pending.request_id = "req_sse_tr_pending".to_owned();
        fin_pending.streaming = true;
        let mut body_pending = SseTransformBody::new(
            StreamBody::new(Box::pin(stream2)),
            SseProtocol::OpenAiChat,
            String::new(),
            false,
            false,
            fin_pending,
            ActiveStreamGuard::new(Arc::clone(&metrics)),
        );
        let p1 = body_pending.frame().await.unwrap().unwrap();
        assert!(p1.is_data());
        let p2 = body_pending.frame().await.unwrap().unwrap();
        assert!(p2.is_trailers());
        assert_eq!(metrics.active_streams(), 0);
        drop(body_pending);
        drop(tx2);

        store.logs().flush().await.unwrap();
        let page = store
            .read_pool()
            .query_requests(RequestLogFilter::default())
            .await
            .unwrap();
        assert_eq!(page.items.len(), 2);
        for id in ["req_sse_tr_direct", "req_sse_tr_pending"] {
            let row = page
                .items
                .iter()
                .find(|r| r.request_id == id)
                .unwrap_or_else(|| panic!("missing row {id}"));
            assert_eq!(row.status, 200);
            assert_eq!(row.error_code, None);
            assert!(row.bytes_out > 0);
        }

        store.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn read_bounded_or_spill_enforces_frame_and_total_deadlines() {
        // 1. Per-frame idle timeout returns ReadBoundedError::Timeout.
        let (tx_idle, rx_idle) =
            tokio::sync::mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
        tx_idle
            .send(Ok(Frame::data(Bytes::from_static(b"{\"partial\":"))))
            .await
            .unwrap();
        let stream_idle = futures_util::stream::unfold(rx_idle, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        let idle_res = read_bounded_or_spill_with_timeouts(
            StreamBody::new(Box::pin(stream_idle)),
            MAX_JSON_BUFFER_BYTES,
            None,
            Duration::from_millis(30),
            Duration::from_secs(5),
        )
        .await;
        drop(tx_idle);
        assert!(matches!(idle_res, Err(ReadBoundedError::Timeout)));

        // 2. Total timeout triggers even when frames keep trickling faster than frame_timeout.
        let (tx_trickle, rx_trickle) =
            tokio::sync::mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
        let trickle_task = tokio::spawn(async move {
            loop {
                if tx_trickle
                    .send(Ok(Frame::data(Bytes::from_static(b"x"))))
                    .await
                    .is_err()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        });
        let stream_trickle = futures_util::stream::unfold(rx_trickle, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        let total_res = read_bounded_or_spill_with_timeouts(
            StreamBody::new(Box::pin(stream_trickle)),
            MAX_JSON_BUFFER_BYTES,
            None,
            Duration::from_millis(200),
            Duration::from_millis(60),
        )
        .await;
        trickle_task.abort();
        assert!(matches!(total_res, Err(ReadBoundedError::Timeout)));
    }

    #[tokio::test]
    async fn request_header_tap_rejects_compressed_frames_on_unary_and_streaming() {
        let mut comp_frame = vec![1u8, 0, 0, 0, 4];
        comp_frame.extend_from_slice(b"gzip");

        assert_eq!(
            validate_unary_grpc_frames(&comp_frame),
            Err(RequestTapError::CompressedNotSupported)
        );
        assert_eq!(validate_unary_grpc_frames(&grpc_frame_bytes(b"ok")), Ok(()));

        let metrics = Arc::new(GatewayMetrics::new());
        let shared = Arc::new(GrpcStreamShared::new(0));
        let tap = GrpcRequestTapBody::new(
            http_body_util::Full::new(Bytes::from(comp_frame)),
            ContinuationRpc::Session,
            Arc::clone(&shared),
            Arc::clone(&metrics),
        );
        let err = tap
            .collect()
            .await
            .expect_err("compressed frame must error");
        assert_eq!(err.kind(), std::io::ErrorKind::Unsupported);
        assert!(shared.rejected_compressed.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn session_tap_budget_skipped_turn_emits_fallback_ok_row_and_metrics() {
        let dir = TempDir::new("session-tap-budget-fallback");
        let store = GatewayStore::open(&dir.0).unwrap();
        let key = store
            .admin()
            .create_key(CreateKeyInput {
                name: "sess-fallback".to_owned(),
                notes: None,
            })
            .await
            .unwrap();
        let metrics = Arc::new(GatewayMetrics::new());
        // Tight 64 KiB budget so a 96 KiB SessionServerEvent frame is skipped by TapBudget.
        let budget = BodyBudget::new(64 * 1024, Arc::clone(&metrics));

        let big_response_frame = grpc_frame_bytes(&vec![0x0a; 96 * 1024]);
        let expected_out_len = big_response_frame.len() as u64;

        // Case 1: TapBudget-skipped frame on an idle/non-active turn with grpc-status: 0.
        let (tx1, rx1) = tokio::sync::mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
        tx1.send(Ok(Frame::data(Bytes::from(big_response_frame.clone()))))
            .await
            .unwrap();
        let mut trailers = HeaderMap::new();
        trailers.insert("grpc-status", http::HeaderValue::from_static("0"));
        tx1.send(Ok(Frame::trailers(trailers.clone())))
            .await
            .unwrap();
        drop(tx1);
        let stream1 = futures_util::stream::unfold(rx1, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });

        let mut fin1 = make_finalizer(
            &store,
            &key.key.id,
            Arc::clone(&metrics),
            ContinuationRpc::Session.full_path(),
            "continuations",
        );
        fin1.request_id = "req_sess_tb_1".to_owned();
        fin1.bytes_in = 0;
        let shared1 = Arc::new(GrpcStreamShared::new(48));
        let body1 = GrpcTapBody::new(
            StreamBody::new(Box::pin(stream1)),
            ContinuationRpc::Session,
            None,
            shared1,
            fin1,
            ActiveStreamGuard::new(Arc::clone(&metrics)),
            budget.clone(),
        );
        let _ = body1.collect().await.unwrap();

        // Case 2: StartTurn started (`in_progress = true`), TurnCompleted frame skipped by
        // TapBudget, and stream closed cleanly with `grpc-status: 0`.
        let (tx2, rx2) = tokio::sync::mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
        tx2.send(Ok(Frame::data(Bytes::from(big_response_frame))))
            .await
            .unwrap();
        tx2.send(Ok(Frame::trailers(trailers))).await.unwrap();
        drop(tx2);
        let stream2 = futures_util::stream::unfold(rx2, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });

        let mut fin2 = make_finalizer(
            &store,
            &key.key.id,
            Arc::clone(&metrics),
            ContinuationRpc::Session.full_path(),
            "continuations",
        );
        fin2.request_id = "req_sess_tb_2".to_owned();
        fin2.bytes_in = 0;
        let shared2 = Arc::new(GrpcStreamShared::new(72));
        shared2.record_session_request_frame(true, 72);
        let body2 = GrpcTapBody::new(
            StreamBody::new(Box::pin(stream2)),
            ContinuationRpc::Session,
            None,
            shared2,
            fin2,
            ActiveStreamGuard::new(Arc::clone(&metrics)),
            budget,
        );
        let _ = body2.collect().await.unwrap();

        store.logs().flush().await.unwrap();
        let page = store
            .read_pool()
            .query_requests(RequestLogFilter::default())
            .await
            .unwrap();
        assert_eq!(page.items.len(), 2);

        let r1 = page
            .items
            .iter()
            .find(|r| r.request_id == "req_sess_tb_1:t0")
            .expect("fallback row 1");
        assert_eq!(r1.status, 200);
        assert_eq!(r1.error_code, None);
        assert_eq!(r1.bytes_in, 48);
        assert_eq!(r1.bytes_out, expected_out_len);

        let r2 = page
            .items
            .iter()
            .find(|r| r.request_id == "req_sess_tb_2:t0")
            .expect("fallback row 2");
        assert_eq!(r2.status, 200);
        assert_eq!(r2.error_code, None);
        assert_eq!(r2.bytes_in, 72);
        assert_eq!(r2.bytes_out, expected_out_len);

        let prom = metrics.render_prometheus(0, 0);
        assert!(
            prom.contains(
                "chaldea_gateway_requests_total{endpoint=\"/flare.continuations.v1.ContinuationService/Session\",protocol=\"continuations\",status_class=\"grpc_ok\",outcome=\"ok\"} 2"
            ),
            "expected 2 ok Session requests in metrics:\n{prom}"
        );

        store.shutdown().await.unwrap();
    }
}
