//! Two-body streaming tap (`PassthroughTapBody`, `GrpcTapBody`, `SseTransformBody`),
//! non-destructive `BufferedOrSpilled` JSON reader, usage extraction, and RAII `Drop`
//! finalization (`RequestLogFinalizer` + `ActiveStreamGuard`).

use std::borrow::Cow;
use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Instant;

use bytes::{Bytes, BytesMut};
use chaldea_prism::grpc::{ContinuationRpc, GrpcFrameTap, TapFrameEvent};
use chaldea_prism::proto::{
    SessionServerEventKind, WireField, is_session_start_turn, parse_append_response,
    parse_continuation_info, parse_session_server_event_kind, visit_wire_fields,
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
            emitted: false,
        }
    }

    pub fn fail(&mut self, status: u16, error_code: impl Into<String>) {
        self.status = status;
        self.error_code = Some(error_code.into());
        self.emit();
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
/// and spills into a zero-copy replay body if the stream exceeds `max_bytes`.
pub enum BufferedOrSpilled<B> {
    Buffered(Bytes),
    Spilled(SpilledBody<B>),
}

/// Replays already-read prefix chunks verbatim before streaming the remainder of `rest`.
pub struct SpilledBody<B> {
    prefix: VecDeque<Bytes>,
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
        if let Some(chunk) = this.prefix.pop_front() {
            return Poll::Ready(Some(Ok(Frame::data(chunk))));
        }
        Pin::new(&mut this.rest).poll_frame(cx)
    }
}

/// Read up to `max_bytes` from `body`. If the body ends within `max_bytes`, returns
/// `Buffered(Bytes)`. If a frame would push the buffered total over `max_bytes`,
/// returns `Spilled(SpilledBody)` without dropping or truncating a single byte.
pub async fn read_bounded_or_spill<B>(
    mut body: B,
    max_bytes: usize,
) -> Result<BufferedOrSpilled<B>, B::Error>
where
    B: HttpBody<Data = Bytes> + Unpin,
{
    let mut chunks: VecDeque<Bytes> = VecDeque::new();
    let mut total: usize = 0;

    while let Some(frame_res) = body.frame().await {
        let frame = frame_res?;
        if let Ok(data) = frame.into_data() {
            if data.is_empty() {
                continue;
            }
            if total.saturating_add(data.len()) > max_bytes {
                chunks.push_back(data);
                return Ok(BufferedOrSpilled::Spilled(SpilledBody {
                    prefix: chunks,
                    rest: body,
                }));
            }
            total += data.len();
            chunks.push_back(data);
        }
    }

    if chunks.len() == 1 {
        return Ok(BufferedOrSpilled::Buffered(
            chunks.pop_front().unwrap_or_default(),
        ));
    }
    let mut merged = BytesMut::with_capacity(total);
    for c in chunks {
        merged.extend_from_slice(&c);
    }
    Ok(BufferedOrSpilled::Buffered(merged.freeze()))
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

impl OpenAiUsageWire {
    fn into_extracted(self) -> ExtractedUsage {
        let total =
            self.total_tokens
                .or_else(|| match (self.prompt_tokens, self.completion_tokens) {
                    (Some(p), Some(c)) => Some(p + c),
                    (Some(p), None) => Some(p),
                    _ => None,
                });
        let cached = self
            .prompt_tokens_details
            .and_then(|d| d.cached_tokens)
            .or(self.prompt_cache_hit_tokens);
        let reasoning = self
            .completion_tokens_details
            .and_then(|d| d.reasoning_tokens);
        ExtractedUsage {
            prompt_tokens: self.prompt_tokens,
            completion_tokens: self.completion_tokens,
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
        let total = self
            .total_tokens
            .or_else(|| match (self.input_tokens, self.output_tokens) {
                (Some(i), Some(o)) => Some(i + o),
                _ => None,
            });
        ExtractedUsage {
            prompt_tokens: self.input_tokens,
            completion_tokens: self.output_tokens,
            total_tokens: total,
            cached_tokens: self.input_tokens_details.and_then(|d| d.cached_tokens),
            reasoning_tokens: self.output_tokens_details.and_then(|d| d.reasoning_tokens),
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
    let input = usage_obj.get("input_tokens").and_then(Value::as_i64);
    let output = usage_obj.get("output_tokens").and_then(Value::as_i64);
    let total = usage_obj
        .get("total_tokens")
        .and_then(Value::as_i64)
        .or_else(|| match (input, output) {
            (Some(i), Some(o)) => Some(i + o),
            _ => None,
        });
    let cached = usage_obj
        .get("input_tokens_details")
        .and_then(|d| d.get("cached_tokens"))
        .and_then(Value::as_i64);
    let reasoning = usage_obj
        .get("output_tokens_details")
        .and_then(|d| d.get("reasoning_tokens"))
        .and_then(Value::as_i64);
    ExtractedUsage {
        prompt_tokens: input,
        completion_tokens: output,
        total_tokens: total,
        cached_tokens: cached,
        reasoning_tokens: reasoning,
    }
}

fn extract_openai_usage_obj(usage_obj: &Map<String, Value>) -> ExtractedUsage {
    let prompt = usage_obj.get("prompt_tokens").and_then(Value::as_i64);
    let completion = usage_obj.get("completion_tokens").and_then(Value::as_i64);
    let total = usage_obj
        .get("total_tokens")
        .and_then(Value::as_i64)
        .or_else(|| match (prompt, completion) {
            (Some(p), Some(c)) => Some(p + c),
            (Some(p), None) => Some(p),
            _ => None,
        });
    let cached = usage_obj
        .get("prompt_tokens_details")
        .and_then(|d| d.get("cached_tokens"))
        .and_then(Value::as_i64)
        .or_else(|| {
            usage_obj
                .get("prompt_cache_hit_tokens")
                .and_then(Value::as_i64)
        });
    let reasoning = usage_obj
        .get("completion_tokens_details")
        .and_then(|d| d.get("reasoning_tokens"))
        .and_then(Value::as_i64);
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
            self.input_tokens = v;
            self.saw_prompt = true;
            self.saw_any = true;
        }
        if let Some(v) = cache_read {
            self.cache_read_input_tokens = v;
            self.saw_cache_read = true;
            self.saw_prompt = true;
            self.saw_any = true;
        }
        if let Some(v) = cache_creation {
            self.cache_creation_input_tokens = v;
            self.saw_prompt = true;
            self.saw_any = true;
        }
        // Anthropic message_delta.usage.output_tokens is cumulative: always OVERWRITE, never sum!
        if let Some(v) = output {
            self.output_tokens = Some(v);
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
            self.input_tokens + self.cache_read_input_tokens + self.cache_creation_input_tokens,
        );
        let completion = self.output_tokens;
        let total = match (prompt, completion) {
            (Some(p), Some(c)) => Some(p + c),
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
            swallow_next_blank: false,
            pending_trailers: None,
            upstream_done: false,
            anthropic_acc: AnthropicUsageAcc::default(),
            finalizer,
            _stream_guard: stream_guard,
        }
    }

    fn process_chunk(&mut self, mut data: &[u8]) {
        while !data.is_empty() {
            if self.spilling_line {
                if let Some(nl) = data.iter().position(|&b| b == b'\n') {
                    self.out_buf.extend_from_slice(&data[..=nl]);
                    self.spilling_line = false;
                    data = &data[nl + 1..];
                } else {
                    self.out_buf.extend_from_slice(data);
                    return;
                }
                continue;
            }

            if let Some(nl) = data.iter().position(|&b| b == b'\n') {
                let seg = &data[..=nl];
                if self.line_buf.len().saturating_add(seg.len()) > MAX_SSE_LINE_BYTES {
                    self.out_buf.extend_from_slice(&self.line_buf);
                    self.out_buf.extend_from_slice(seg);
                    self.line_buf.clear();
                    self.swallow_next_blank = false;
                    self.finalizer.metrics.inc_parse_fallbacks();
                } else {
                    self.line_buf.extend_from_slice(seg);
                    let line = std::mem::take(&mut self.line_buf);
                    self.process_complete_line(&line);
                }
                data = &data[nl + 1..];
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
        if !self.line_buf.is_empty() {
            let line = std::mem::take(&mut self.line_buf);
            self.process_complete_line(&line);
        }
    }

    fn process_complete_line(&mut self, raw_line: &[u8]) {
        let (content, eol): (&[u8], &[u8]) = if let Some(s) = raw_line.strip_suffix(b"\r\n") {
            (s, b"\r\n")
        } else if let Some(s) = raw_line.strip_suffix(b"\n") {
            (s, b"\n")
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

/// Shared state between `GrpcRequestTapBody` and `GrpcTapBody` for streaming RPCs.
pub struct GrpcStreamShared {
    pub bytes_in: AtomicU64,
    pub turn_in_progress: AtomicBool,
    pub turn_started: Mutex<Option<(i64, Instant)>>,
}

impl GrpcStreamShared {
    pub fn new(initial_bytes_in: u64) -> Self {
        Self {
            bytes_in: AtomicU64::new(initial_bytes_in),
            turn_in_progress: AtomicBool::new(false),
            turn_started: Mutex::new(None),
        }
    }

    pub fn mark_turn_started(&self) {
        self.turn_in_progress.store(true, Ordering::Release);
        let mut guard = self.turn_started.lock().unwrap_or_else(|e| e.into_inner());
        if guard.is_none() {
            *guard = Some((now_unix_ms(), Instant::now()));
        }
    }

    pub fn take_turn_started(&self) -> Option<(i64, Instant)> {
        self.turn_started
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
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
            tap: GrpcFrameTap::new(),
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
                                if rpc == ContinuationRpc::Session && is_session_start_turn(msg) {
                                    shared.mark_turn_started();
                                }
                            }
                            TapFrameEvent::SkippedOversized { len }
                            | TapFrameEvent::SkippedCompressed { len } => {
                                if len > MAX_GRPC_FRAME_BYTES {
                                    frame_err = Some(std::io::Error::new(
                                        std::io::ErrorKind::InvalidData,
                                        format!(
                                            "gRPC request frame exceeds limit ({len} > {MAX_GRPC_FRAME_BYTES} bytes)"
                                        ),
                                    ));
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
/// response carrying `ContinuationInfo` in field 1.
fn extract_continuation_model_id(msg: &[u8]) -> Option<String> {
    if let Some(info) = parse_continuation_info(msg)
        && !info.model_id.is_empty()
    {
        return Some(info.model_id);
    }
    let mut nested: Option<String> = None;
    let ok = visit_wire_fields(msg, |field_num, field| {
        if field_num == 1
            && let WireField::Len(sub) = field
            && let Some(info) = parse_continuation_info(sub)
            && !info.model_id.is_empty()
        {
            nested = Some(info.model_id);
        }
    });
    ok.then_some(nested).flatten()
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
            tap: GrpcFrameTap::new(),
            shared,
            saw_grpc_status: initial_grpc_status,
            turn_idx: 0,
            turn_bytes_out: 0,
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
        let (started_at_ms, elapsed_local) = match self.shared.take_turn_started() {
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
            bytes_in: self.shared.bytes_in.swap(0, Ordering::AcqRel),
            bytes_out: self.turn_bytes_out,
            media_kind: None,
            media_meta_json: None,
        };
        self.turn_bytes_out = 0;
        self.turn_ttft_ms = None;
        self.shared.turn_in_progress.store(false, Ordering::Release);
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
        self.turn_bytes_out = self.turn_bytes_out.saturating_add(data.len() as u64);

        let mut session_events: Vec<SessionServerEventKind> = Vec::new();
        let mut parse_fallback = false;
        let mut append_update: Option<(Option<String>, ExtractedUsage)> = None;
        let mut cont_model: Option<String> = None;

        let rpc = self.rpc;
        self.tap.feed(data, |ev| match ev {
            TapFrameEvent::Uncompressed(msg) => match rpc {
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
                    Some(kind) => session_events.push(kind),
                    None => parse_fallback = true,
                },
                ContinuationRpc::GetCapabilities | ContinuationRpc::DeleteContinuation => {}
            },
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
        // DATA frames (e.g. [Turn 1 Completed, Turn 2 Started]) never reorder state resets.
        for kind in session_events {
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
                            .turn_started
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .map(|(_, inst)| inst)
                            .unwrap_or(self.finalizer.started_instant);
                        self.turn_ttft_ms =
                            Some(i64::try_from(started.elapsed().as_millis()).unwrap_or(i64::MAX));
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
            let in_progress = self.shared.turn_in_progress.load(Ordering::Acquire);
            if in_progress || (self.turn_idx == 0 && !grpc_ok) {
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
            self.finalizer.emitted = true;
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

        let mut coalesced = grpc_frame_bytes(&ev_completed);
        coalesced.extend_from_slice(&grpc_frame_bytes(&ev_started));

        let shared = Arc::new(GrpcStreamShared::new(64));
        shared.mark_turn_started();
        let t1_start_ms = shared
            .turn_started
            .lock()
            .unwrap()
            .map(|(ts, _)| ts)
            .unwrap();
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
        assert!(shared.turn_in_progress.load(Ordering::Acquire));
        let t2_start_ms = shared
            .turn_started
            .lock()
            .unwrap()
            .map(|(ts, _)| ts)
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

        let t1 = page
            .items
            .iter()
            .find(|r| r.request_id == "req_test_1:t1")
            .expect("Turn 2 logged abort error on Drop");
        assert_eq!(t1.status, 200);
        assert!(t1.error_code.is_some());
        assert_eq!(t1.started_at_ms, t2_start_ms);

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
    }
}
