//! Two-body streaming tap (`PassthroughTapBody`, `GrpcTapBody`, `SseTransformBody`),
//! non-destructive `BufferedOrSpilled` JSON reader, usage extraction, and RAII `Drop`
//! finalization (`RequestLogFinalizer` + `ActiveStreamGuard`).

use std::borrow::Cow;
use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Instant;

use bytes::{Bytes, BytesMut};
use chaldea_prism::grpc::{ContinuationRpc, GrpcFrameTap, TapFrameEvent};
use chaldea_prism::proto::{
    SessionServerEventKind, is_session_start_turn, parse_append_response,
    parse_continuation_response, parse_session_server_event_kind,
};
use http::HeaderMap;
use http_body::{Body as HttpBody, Frame};
use http_body_util::BodyExt;
use serde::Deserialize;
use serde_json::{Map, Value};

use crate::metrics::GatewayMetrics;
use crate::prefix::apply_model_prefix;
use crate::store::logs::clamp_model_chars;
use crate::store::{LogHandle, RequestLogEvent, now_unix_ms};

/// Maximum buffered size for non-streaming JSON responses before spilling zero-copy (2 MiB).
pub const MAX_JSON_BUFFER_BYTES: usize = 2 * 1024 * 1024;
/// Maximum buffered size for catalog JSON responses requiring prefix rewriting (16 MiB).
pub const MAX_CATALOG_JSON_BUFFER_BYTES: usize = 16 * 1024 * 1024;
/// Maximum line length buffered by `SseTransformBody` before spilling raw (256 KiB).
pub const MAX_SSE_LINE_BYTES: usize = 256 * 1024;
/// Maximum per-frame payload bytes accepted on streaming gRPC `Append` / `Session` requests (64 MiB).
pub const MAX_GRPC_FRAME_BYTES: usize = 64 * 1024 * 1024;
/// Maximum UTF-8 characters stored from a gRPC `SessionServerEvent::Error` detail.
const MAX_SESSION_ERROR_DETAIL_CHARS: usize = 256;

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

/// Non-destructive bounded reader that buffers a response body up to `max_bytes`
/// (preserving any trailing HTTP trailers) and spills into a zero-copy replay body if
/// the stream exceeds `max_bytes`.
pub enum BufferedOrSpilled<B> {
    Buffered {
        body: Bytes,
        trailers: Option<HeaderMap>,
    },
    Spilled(SpilledBody<B>),
}

/// Replays already-read prefix frames verbatim (both data and trailers) before streaming
/// the remainder of `rest`.
pub struct SpilledBody<B> {
    prefix: VecDeque<Frame<Bytes>>,
    rest: B,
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
            return Poll::Ready(Some(Ok(frame)));
        }
        Pin::new(&mut this.rest).poll_frame(cx)
    }
}

/// Read up to `max_bytes` from `body`. If the body ends within `max_bytes`, returns
/// `Buffered { body, trailers }` preserving any HTTP trailers. If a frame would push
/// the buffered total over `max_bytes`, returns `Spilled(SpilledBody)` without dropping
/// or truncating a single byte or trailer frame.
pub async fn read_bounded_or_spill<B>(
    mut body: B,
    max_bytes: usize,
) -> Result<BufferedOrSpilled<B>, B::Error>
where
    B: HttpBody<Data = Bytes> + Unpin,
{
    let mut chunks: VecDeque<Bytes> = VecDeque::new();
    let mut trailers: Option<HeaderMap> = None;
    let mut total: usize = 0;

    while let Some(frame_res) = body.frame().await {
        let frame = frame_res?;
        match frame.into_data() {
            Ok(data) => {
                if data.is_empty() {
                    continue;
                }
                if total.saturating_add(data.len()) > max_bytes {
                    let mut prefix: VecDeque<Frame<Bytes>> =
                        chunks.into_iter().map(Frame::data).collect();
                    if let Some(tr) = trailers.take() {
                        prefix.push_back(Frame::trailers(tr));
                    }
                    prefix.push_back(Frame::data(data));
                    return Ok(BufferedOrSpilled::Spilled(SpilledBody {
                        prefix,
                        rest: body,
                    }));
                }
                total += data.len();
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
    })
}

/// Zero-copy passthrough response body wrapper with byte accounting and RAII finalization.
pub struct PassthroughTapBody<B> {
    upstream: B,
    finalizer: RequestLogFinalizer,
    track_ttft: bool,
    _stream_guard: Option<ActiveStreamGuard>,
}

impl<B> PassthroughTapBody<B> {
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
    Generic,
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
    _stream_guard: ActiveStreamGuard,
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
            _stream_guard: stream_guard,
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
            SseProtocol::Generic => {}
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
            SseProtocol::Generic => {
                match serde_json::from_slice::<serde::de::IgnoredAny>(trimmed) {
                    Ok(_) => BorrowedSseOutcome::Emit,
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
                return Poll::Ready(Some(Ok(Frame::trailers(trailers))));
            }
            if this.upstream_done {
                this.finalizer.emit();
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
    turn: Mutex<TurnState>,
}

impl GrpcStreamShared {
    pub fn new(initial_bytes_in: u64) -> Self {
        Self {
            bytes_in: AtomicU64::new(initial_bytes_in),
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

/// Request body tap for streaming gRPC `Append` and `Session` RPCs:
/// counts `bytes_in`, enforces per-frame `MAX_GRPC_FRAME_BYTES` via `GrpcFrameTap`,
/// and tracks `SessionClientEvent::StartTurn` (`#1`) so `GrpcTapBody` knows whether
/// a drop occurred mid-turn vs cleanly between turns.
pub struct GrpcRequestTapBody<B> {
    inner: B,
    rpc: ContinuationRpc,
    shared: Arc<GrpcStreamShared>,
    tap: GrpcFrameTap,
}

impl<B> GrpcRequestTapBody<B> {
    pub fn new(inner: B, rpc: ContinuationRpc, shared: Arc<GrpcStreamShared>) -> Self {
        Self {
            inner,
            rpc,
            shared,
            tap: GrpcFrameTap::with_max_frame_bytes(MAX_GRPC_FRAME_BYTES),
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
                    let mut frame_err: Option<std::io::Error> = None;
                    let rpc = this.rpc;
                    let shared = &this.shared;
                    this.tap.feed(data, |ev| {
                        if frame_err.is_some() {
                            return;
                        }
                        match ev {
                            TapFrameEvent::Uncompressed(msg) => {
                                if rpc == ContinuationRpc::Session {
                                    let wire_bytes = 5u64.saturating_add(msg.len() as u64);
                                    shared.record_session_request_frame(
                                        is_session_start_turn(msg),
                                        wire_bytes,
                                    );
                                }
                            }
                            TapFrameEvent::SkippedOversized { len } => {
                                frame_err = Some(std::io::Error::new(
                                    std::io::ErrorKind::InvalidData,
                                    format!(
                                        "gRPC request frame exceeds limit ({len} > {MAX_GRPC_FRAME_BYTES} bytes)"
                                    ),
                                ));
                            }
                            TapFrameEvent::SkippedCompressed { len } => {
                                if len > MAX_GRPC_FRAME_BYTES {
                                    frame_err = Some(std::io::Error::new(
                                        std::io::ErrorKind::InvalidData,
                                        format!(
                                            "gRPC request frame exceeds limit ({len} > {MAX_GRPC_FRAME_BYTES} bytes)"
                                        ),
                                    ));
                                } else if rpc == ContinuationRpc::Session {
                                    shared.record_session_request_frame(
                                        false,
                                        5u64.saturating_add(len as u64),
                                    );
                                }
                            }
                            TapFrameEvent::MalformedCompressionFlag(flag) => {
                                frame_err = Some(std::io::Error::new(
                                    std::io::ErrorKind::InvalidData,
                                    format!("malformed gRPC compression flag ({flag})"),
                                ));
                            }
                        }
                    });
                    if let Some(err) = frame_err {
                        return Poll::Ready(Some(Err(err)));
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

/// Extract `model_id` from a direct `ContinuationInfo` payload or a wrapped
/// response carrying `ContinuationInfo` in field 1 using `chaldea-prism`.
fn extract_continuation_model_id(msg: &[u8]) -> Option<String> {
    parse_continuation_response(msg).and_then(|meta| meta.model_id)
}

enum SessionFrameItem {
    Event(SessionServerEventKind, u64),
    Unparsed(u64),
}

/// Zero-copy gRPC response body tap for `flare.continuations.v1.ContinuationService`.
///
/// Inspects `grpc-status` in both initial response headers (Trailers-Only) and `Frame::trailers`,
/// extracts `AppendResponse` KV-reuse tokens, and emits live per-turn `{stream_id}:t{turn_idx}`
/// rows on bidirectional `Session` streams without emitting spurious errors on clean between-turn closes.
pub struct GrpcTapBody<B> {
    upstream: B,
    rpc: ContinuationRpc,
    tap: GrpcFrameTap,
    shared: Arc<GrpcStreamShared>,
    saw_grpc_status: Option<String>,
    turn_idx: u64,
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
    ) -> Self {
        Self {
            upstream,
            rpc,
            tap: GrpcFrameTap::with_max_frame_bytes(MAX_GRPC_FRAME_BYTES),
            shared,
            saw_grpc_status: initial_grpc_status,
            turn_idx: 0,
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
                n
            }
            None => self.shared.bytes_in.swap(0, Ordering::AcqRel),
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
        let mut append_update: Option<(Option<String>, ExtractedUsage)> = None;
        let mut cont_model: Option<String> = None;

        let rpc = self.rpc;
        self.tap.feed(data, |ev| match ev {
            TapFrameEvent::Uncompressed(msg) => {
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
            TapFrameEvent::SkippedCompressed { .. }
            | TapFrameEvent::SkippedOversized { .. }
            | TapFrameEvent::MalformedCompressionFlag(_) => {
                parse_fallback = true;
            }
        });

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
            None => Some("grpc_missing_status".to_owned()),
        };

        if self.rpc == ContinuationRpc::Session {
            let in_progress = self.shared.is_turn_active();
            if in_progress || !grpc_ok {
                let leftover = self
                    .finalizer
                    .bytes_out
                    .saturating_sub(self.attributed_bytes_out);
                self.turn_bytes_out = self.turn_bytes_out.saturating_add(leftover);
                self.attributed_bytes_out = self.finalizer.bytes_out;
                let code = self
                    .finalizer
                    .error_code
                    .clone()
                    .or(grpc_error_code)
                    .unwrap_or_else(|| "session_aborted".to_owned());
                self.emit_session_turn_row(
                    self.finalizer.status,
                    Some(code),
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

        self.finalizer.bytes_in = self
            .finalizer
            .bytes_in
            .max(self.shared.bytes_in.load(Ordering::Relaxed));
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
        );
        let _ = body.collect().await.unwrap();

        // Wrapped GetContinuation response (field 1 -> ContinuationInfo -> field 6 model_id).
        let mut inner_info = Vec::new();
        encode_len_field(1, b"cont_42", &mut inner_info);
        encode_len_field(6, b"qwen3-coder-next", &mut inner_info);
        let mut wrapped_get = Vec::new();
        encode_len_field(1, &inner_info, &mut wrapped_get);

        let mut get_fin = make_finalizer(
            &store,
            &key.key.id,
            Arc::clone(&metrics),
            ContinuationRpc::GetContinuation.full_path(),
            "continuations",
        );
        get_fin.request_id = "req_get_1".to_owned();
        let get_body = GrpcTapBody::new(
            http_body_util::Full::new(Bytes::from(grpc_frame_bytes(&wrapped_get))),
            ContinuationRpc::GetContinuation,
            Some("0".to_owned()),
            Arc::new(GrpcStreamShared::new(0)),
            get_fin,
            ActiveStreamGuard::new(Arc::clone(&metrics)),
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
    async fn grpc_request_tap_enforces_frame_limit_and_compression_flag_via_frame_tap() {
        // 1. Oversized uncompressed frame (> 64 MiB) is rejected via SkippedOversized.
        let mut oversized_hdr = [0u8; 5];
        oversized_hdr[0] = 0;
        oversized_hdr[1..5].copy_from_slice(&((MAX_GRPC_FRAME_BYTES + 1) as u32).to_be_bytes());
        let tap_oversized = GrpcRequestTapBody::new(
            http_body_util::Full::new(Bytes::copy_from_slice(&oversized_hdr)),
            ContinuationRpc::Append,
            Arc::new(GrpcStreamShared::new(0)),
        );
        assert!(tap_oversized.collect().await.is_err());

        // 2. Oversized compressed frame (> 64 MiB) is rejected via SkippedCompressed.
        oversized_hdr[0] = 1;
        let tap_comp = GrpcRequestTapBody::new(
            http_body_util::Full::new(Bytes::copy_from_slice(&oversized_hdr)),
            ContinuationRpc::Session,
            Arc::new(GrpcStreamShared::new(0)),
        );
        assert!(tap_comp.collect().await.is_err());

        // 3. Invalid compression flag (> 1) is rejected via MalformedCompressionFlag.
        let bad_flag = [2u8, 0, 0, 0, 0];
        let tap_bad = GrpcRequestTapBody::new(
            http_body_util::Full::new(Bytes::copy_from_slice(&bad_flag)),
            ContinuationRpc::Session,
            Arc::new(GrpcStreamShared::new(0)),
        );
        assert!(tap_bad.collect().await.is_err());

        // 4. A 17 MiB uncompressed StartTurn frame (in (16 MiB, 64 MiB]) is inspected by the
        //    64 MiB tap and marks the turn active instead of being skipped as oversized.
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
        );
        let _ = tap_17m
            .collect()
            .await
            .expect("17 MiB frame within 64 MiB cap");
        assert!(
            shared.is_turn_active(),
            "17 MiB StartTurn frame must be inspected and mark turn active"
        );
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

        match read_bounded_or_spill(StreamBody::new(Box::pin(stream)), 1024)
            .await
            .unwrap()
        {
            BufferedOrSpilled::Buffered { body, trailers } => {
                assert_eq!(&body[..], b"{\"ok\":true}");
                assert_eq!(
                    trailers
                        .as_ref()
                        .and_then(|t| t.get("x-trailer-digest"))
                        .and_then(|v| v.to_str().ok()),
                    Some("sha256=abc")
                );
            }
            BufferedOrSpilled::Spilled(_) => panic!("expected Buffered"),
        }
    }
}
