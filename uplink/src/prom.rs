//! Direct Flare `/v1/models` and Prometheus `/metrics` scraper for enriched inference telemetry.
//!
//! `flare orbit metrics` delivers the core serving counters, while scraping rank zero's HTTP
//! server directly adds model limits (`max_model_len`, `max_concurrency`, `prefill_chunk_size`),
//! live step latency (`ms`), per-depth speculative decoding (MTP) acceptance (`d1..dN`), CUDA
//! graph counts, prefix-cache hit rate, and DRAM/NVMe host-cache occupancy and bandwidth.
//!
//! Derived from `corona` (https://github.com/original-el8/corona)
//! Copyright 2026 Jason Cook
//! Licensed under the Apache License, Version 2.0 (see `THIRD_PARTY_LICENSES/APACHE-2.0.txt`).
//! Modified for `chaldea`: ported HTTP client to async Tokio, parsed `/v1/models` with
//! `serde_json`, and integrated with Uplink's multi-group metrics store.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::flare::Flare;
use crate::metrics::Store;

const HTTP_TIMEOUT: Duration = Duration::from_millis(2500);
const POLL_INTERVAL: Duration = Duration::from_secs(1);
const MODELS_TTL: Duration = Duration::from_secs(15);

fn is_false(v: &bool) -> bool {
    !*v
}

fn is_zero_u64(v: &u64) -> bool {
    *v == 0
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct DiffusionSteps {
    pub default: u32,
    pub min: u32,
    pub max: u32,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct VideoVariant {
    pub size: String,
    pub width: u32,
    pub height: u32,
    pub frames: u32,
    pub fps: u32,
    pub seconds: String,
    pub has_audio: bool,
    pub default: bool,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ModelMetadata {
    pub id: String,
    pub max_model_len: Option<u64>,
    pub max_concurrency: Option<u64>,
    pub prefill_chunk_size: Option<u64>,
    /// Modality arrow from `/v1/models` `architecture.modality` (e.g. `"text->image"`,
    /// `"text->video"`, `"text+image->video+audio"`, `"text+image->text+image"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modality: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub input_modalities: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub output_modalities: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resolutions: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_resolution: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub image_editing: bool,
    /// Whether the image diffusion core supports streaming preview images (`partial_images`, v0.8.1+ `#1227`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview_images: Option<bool>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub video_variants: Vec<VideoVariant>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_video_size: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_video_seconds: Option<String>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub video_i2v: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub steps: Option<DiffusionSteps>,
    /// Output vector dimension for stateless `GraphOperation::ENCODE` embedding cores (v0.8.0+).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub embedding_dim: Option<u64>,
    /// Output score dimension for stateless `GraphOperation::ENCODE` rerank cores (v0.8.0+).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub score_dim: Option<u64>,
}

fn split_modality_arrow(arrow: &str) -> Option<(Vec<String>, Vec<String>)> {
    let (lhs, rhs) = arrow.split_once("->")?;
    let parse_side = |s: &str| -> Vec<String> {
        let mut out = Vec::new();
        for tok in s.split('+') {
            let clean = tok.trim().to_ascii_lowercase();
            if !clean.is_empty() && !out.contains(&clean) {
                out.push(clean);
            }
        }
        out
    };
    let inputs = parse_side(lhs);
    let outputs = parse_side(rhs);
    if inputs.is_empty() && outputs.is_empty() {
        None
    } else {
        Some((inputs, outputs))
    }
}

impl ModelMetadata {
    fn effective_inputs(&self) -> Vec<String> {
        if !self.input_modalities.is_empty() {
            return self
                .input_modalities
                .iter()
                .map(|m| m.trim().to_ascii_lowercase())
                .filter(|m| !m.is_empty())
                .collect();
        }
        self.modality
            .as_deref()
            .and_then(split_modality_arrow)
            .map(|(i, _)| i)
            .unwrap_or_default()
    }

    fn effective_outputs(&self) -> Vec<String> {
        if !self.output_modalities.is_empty() {
            return self
                .output_modalities
                .iter()
                .map(|m| m.trim().to_ascii_lowercase())
                .filter(|m| !m.is_empty())
                .collect();
        }
        self.modality
            .as_deref()
            .and_then(split_modality_arrow)
            .map(|(_, o)| o)
            .unwrap_or_default()
    }

    /// True when the core serves text generation. Legacy LLM cores predating HyperFlare `#952`
    /// omit `output_modalities`, `architecture.modality`, `video_variants`, and encode dimensions,
    /// so genuinely empty defaults to text-producing without misclassifying diffusion, video, or
    /// stateless encoder cores.
    pub fn produces_text(&self) -> bool {
        let outputs = self.effective_outputs();
        (outputs.is_empty()
            && self.video_variants.is_empty()
            && self.embedding_dim.is_none()
            && self.score_dim.is_none())
            || outputs.iter().any(|m| m == "text")
    }

    /// True when the core serves dense embeddings via `/v1/embeddings` (HyperFlare v0.8.0+ `#1525`).
    pub fn serves_embeddings(&self) -> bool {
        self.embedding_dim.is_some()
            || self
                .effective_outputs()
                .iter()
                .any(|m| m == "embedding" || m == "embeddings")
    }

    /// True when the core serves cross-encoder reranking via `/v1/rerank` and `/rerank` (HyperFlare v0.8.0+ `#1525`).
    pub fn serves_rerank(&self) -> bool {
        self.score_dim.is_some()
            || self
                .effective_outputs()
                .iter()
                .any(|m| m == "rerank" || m == "score")
    }

    /// True when the core produces images (`DiffusionRuntime` or `OmniDiffusion`).
    pub fn produces_image(&self) -> bool {
        self.effective_outputs().iter().any(|m| m == "image")
    }

    /// True when the core produces videos (`/v1/videos`).
    pub fn produces_video(&self) -> bool {
        self.effective_outputs().iter().any(|m| m == "video") || !self.video_variants.is_empty()
    }

    /// True when the core produces audio (e.g. co-emitted FLAC audio alongside video).
    pub fn produces_audio(&self) -> bool {
        self.effective_outputs().iter().any(|m| m == "audio")
            || self.video_variants.iter().any(|v| v.has_audio)
    }

    /// True when the core serves autoregressive audio speech (`/v1/audio/speech` and
    /// `/v1/audio/voices`). Video cores can co-emit audio, so require audio output without
    /// image/video diffusion output.
    pub fn produces_audio_speech(&self) -> bool {
        self.produces_audio() && !self.produces_media()
    }

    /// True when the core produces any visual diffusion output (images or videos).
    pub fn produces_media(&self) -> bool {
        self.produces_image() || self.produces_video()
    }

    /// True when the core accepts vision/image inputs.
    pub fn accepts_image(&self) -> bool {
        self.effective_inputs().iter().any(|m| m == "image")
    }

    /// True when the core accepts native video inputs (`video_url` content parts).
    pub fn accepts_video(&self) -> bool {
        self.effective_inputs().iter().any(|m| m == "video")
    }

    /// True when the core accepts audio inputs (dedicated ASR or hybrid multimodal chat).
    pub fn accepts_audio(&self) -> bool {
        self.effective_inputs().iter().any(|m| m == "audio")
    }

    /// True when the core is a dedicated audio-transcription (ASR) model (`audio->text` without
    /// text input), matching upstream `CoreCapabilities::is_dedicated_audio_transcription()`.
    pub fn is_dedicated_audio_transcription(&self) -> bool {
        self.accepts_audio()
            && !self.effective_inputs().iter().any(|m| m == "text")
            && self.produces_text()
            && !self.produces_media()
            && !self.produces_audio()
            && !self.serves_embeddings()
            && !self.serves_rerank()
    }

    /// True when the core serves chat/completion text endpoints (excludes dedicated ASR cores,
    /// while keeping hybrid multimodal `text+audio->text` models serving both chat and ASR).
    pub fn serves_chat_text(&self) -> bool {
        self.produces_text() && !self.is_dedicated_audio_transcription()
    }

    /// True when the core serves `/v1/audio/transcriptions` and `/v1/audio/translations`
    /// (both dedicated ASR cores and hybrid audio-input multimodal models).
    pub fn serves_audio_transcription(&self) -> bool {
        self.accepts_audio() && self.produces_text()
    }

    /// Standalone zero-KV audio-diffusion core (`text->audio` with `steps` set, v0.8.1+ `#1225`).
    pub fn is_audio_diffusion(&self) -> bool {
        self.produces_audio_speech() && !self.produces_text() && self.steps.is_some()
    }

    /// Pure-video diffusion core (zero-KV): produces video without text or still images.
    pub fn is_pure_video(&self) -> bool {
        self.produces_video() && !self.produces_text() && !self.produces_image()
    }

    /// Pure-diffusion core (zero-KV `ServingRuntime::Diffusion`): produces media without text.
    pub fn is_pure_diffusion(&self) -> bool {
        self.produces_media() && !self.produces_text()
    }

    /// Pure stateless ENCODE core (zero-KV `GraphOperation::ENCODE`): serves embeddings and/or
    /// reranking without text generation or visual diffusion.
    pub fn is_pure_encode(&self) -> bool {
        (self.serves_embeddings() || self.serves_rerank())
            && !self.produces_text()
            && !self.produces_media()
    }

    /// Multimodal omni core (`ServingRuntime::Text` with `OmniDiffusion`): produces text plus media.
    pub fn is_omni(&self) -> bool {
        self.produces_media() && self.produces_text()
    }

    /// Deduplicated `WxH` sizes advertised by `video_variants` (preserving declaration order).
    pub fn video_sizes(&self) -> Vec<String> {
        let mut out = Vec::new();
        for v in &self.video_variants {
            let label = if !v.size.is_empty() {
                v.size.clone()
            } else if v.width > 0 && v.height > 0 {
                format!("{}x{}", v.width, v.height)
            } else {
                continue;
            };
            if !out.contains(&label) {
                out.push(label);
            }
        }
        if out.is_empty()
            && let Some(ref def) = self.default_video_size
            && !def.is_empty()
        {
            out.push(def.clone());
        }
        out
    }

    /// LiteLLM-compatible `mode` string matching Helios `/v1/model/info`.
    pub fn litellm_mode(&self) -> &'static str {
        if self.is_dedicated_audio_transcription() {
            "audio_transcription"
        } else if self.produces_text() {
            "chat"
        } else if self.produces_image() {
            "image_generation"
        } else if self.produces_video() {
            "video_generation"
        } else if self.produces_audio_speech() {
            "audio_speech"
        } else if self.serves_embeddings() {
            "embedding"
        } else if self.serves_rerank() {
            "rerank"
        } else {
            "chat"
        }
    }

    /// OpenAI endpoints advertised in `/v1/model/info` derived structurally from capabilities.
    pub fn supported_endpoints(&self) -> Vec<&'static str> {
        let mut out = Vec::new();
        if self.serves_chat_text() {
            out.push("/v1/chat/completions");
            out.push("/v1/responses");
            out.push("/v1/messages");
            out.push("/v1/completions");
        }
        if self.serves_audio_transcription() {
            out.push("/v1/audio/transcriptions");
            out.push("/v1/audio/translations");
        }
        if self.produces_image() {
            out.push("/v1/images/generations");
            if self.image_editing {
                out.push("/v1/images/edits");
            }
        }
        if self.produces_video() {
            out.push("/v1/videos");
        }
        if self.produces_audio_speech() {
            out.push("/v1/audio/speech");
            out.push("/v1/audio/voices");
        }
        if self.serves_embeddings() {
            out.push("/v1/embeddings");
        }
        if self.serves_rerank() {
            out.push("/v1/rerank");
            out.push("/rerank");
        }
        out
    }
}

/// Stateless ENCODE (embeddings / rerank) telemetry scraped from Helios `/metrics` (v0.8.0+ `#1525`).
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct EncodeDetail {
    pub embeddings_total: u64,
    pub rerank_total: u64,
    pub encode_launches: u64,
}

/// Diffusion request & graph launch telemetry scraped from Helios `/metrics`.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct DiffusionDetail {
    pub images_generations_total: u64,
    pub images_edits_total: u64,
    #[serde(default)]
    pub videos_total: u64,
    pub encode_launches: u64,
    pub denoise_launches: u64,
    pub decode_launches: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct MtpDepthStat {
    pub depth: u32,
    pub rate: f32,
    pub live: bool,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct EngramDetail {
    /// `"disk"` when backed by NVMe direct I/O + row cache, or `"ram"` when resident in host RAM.
    pub storage: String,
    /// Whether the embedding scale plane is pinned in host RAM (`--embedding-table-resident-scales`).
    pub resident_scales: bool,
    pub gathers_total: u64,
    pub gathers_per_sec: f64,
    /// Average wall time per gather before signaling readiness (ms); live interval when active.
    pub avg_gather_ms: Option<f64>,
    pub row_cache_resident_rows: u64,
    pub row_cache_capacity_rows: u64,
    pub row_cache_bytes: u64,
    pub resident_scale_bytes: u64,
    pub row_cache_hits_total: u64,
    pub row_cache_misses_total: u64,
    pub row_cache_evictions_total: u64,
    pub row_cache_hit_rate: Option<f64>,
    pub row_cache_live_hit_rate: Option<f64>,
    pub evictions_per_sec: f64,
    pub disk_reads_total: u64,
    pub disk_bytes_total: u64,
    pub disk_read_iops: f64,
    pub disk_read_bps: f64,
    pub disk_plan_ms: Option<f64>,
    pub disk_submit_ms: Option<f64>,
    pub disk_wait_ms: Option<f64>,
    pub disk_complete_ms: Option<f64>,
    pub prefetch_rows_loaded_total: u64,
    pub prefetch_rows_per_sec: f64,
    pub prefetch_errors_total: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct KvCodecDetail {
    /// `"cpu"` (Zstd `ZKV1`) or `"gpu"` (CUDA rANS `GKV1`).
    pub placement: String,
    pub original_bytes: u64,
    pub stored_bytes: u64,
    pub compression_ratio: Option<f64>,
    pub failed_windows: u64,
    pub verification_failures: u64,
}

/// Summary statistics for a Prometheus histogram scraped from HyperFlare `/metrics`.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct HistogramSummary {
    pub count: u64,
    pub sum: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mean: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p50: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p95: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub p99: Option<f64>,
}

/// HyperFlare v0.7.7+ vLLM-parity request latency/size histograms and admission/cache pressure
/// telemetry. Omitted when scraping older Flare servers that do not expose these series.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct RequestMetricsDetail {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queue_seconds: Option<HistogramSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prefill_seconds: Option<HistogramSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decode_seconds: Option<HistogramSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inference_seconds: Option<HistogramSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub e2e_seconds: Option<HistogramSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ttft_seconds: Option<HistogramSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tpot_seconds: Option<HistogramSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub itl_seconds: Option<HistogramSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt_tokens: Option<HistogramSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prefill_computed_tokens: Option<HistogramSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub generated_tokens: Option<HistogramSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<HistogramSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub preemptions: Option<HistogramSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub choices: Option<HistogramSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_choice_generated_tokens: Option<HistogramSummary>,
    pub output_limited_total: u64,
    pub cache_lookup_tokens_total: u64,
    pub cache_reused_tokens_total: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prefix_cache_token_hit_rate: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prefix_cache_live_token_hit_rate: Option<f64>,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub host_cache_lookup_tokens_total: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub host_cache_reused_tokens_total: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host_cache_token_hit_rate: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub host_cache_live_token_hit_rate: Option<f64>,
    pub parked_requests: u64,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub admission_rejections: BTreeMap<String, u64>,
    pub admission_rejections_total: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct FlareDetail {
    pub url: String,
    pub model: ModelMetadata,
    pub max_concurrency: Option<u64>,
    pub cancelled: u64,
    pub tps_1m: f64,
    pub step_ms: Option<f64>,
    pub cache_hit_rate: Option<f64>,
    pub checkpoints: u64,
    pub host_cache_mem_bytes: u64,
    pub host_cache_disk_bytes: u64,
    pub host_cache_in_bps: f64,
    pub host_cache_out_bps: f64,
    /// Rank zero reported `flare_sleeping == 1` (Helios GPU sleep active).
    #[serde(default)]
    pub sleeping: bool,
    /// In-flight / reserved KV pages reported by Flare (v0.7.5+).
    #[serde(default)]
    pub request_kv_pages: Option<u64>,
    #[serde(default)]
    pub request_kv_tokens: Option<u64>,
    #[serde(default)]
    pub reserved_kv_pages: Option<u64>,
    #[serde(default)]
    pub kv_cache_usage_ratio: Option<f64>,
    #[serde(default)]
    pub cached_kv_pages_pinned: Option<u64>,
    #[serde(default)]
    pub cached_kv_pages_idle: Option<u64>,
    /// Linux process metrics exposed by Flare's Prometheus endpoint.
    #[serde(default)]
    pub process_resident_memory_bytes: Option<u64>,
    #[serde(default)]
    pub process_virtual_memory_bytes: Option<u64>,
    #[serde(default)]
    pub process_cpu_seconds_total: Option<f64>,
    #[serde(default)]
    pub process_open_fds: Option<u64>,
    #[serde(default)]
    pub process_max_fds: Option<u64>,
    pub mtp_depths: Vec<MtpDepthStat>,
    pub mtp_accept_rate: Option<f64>,
    pub mean_toks_per_step: Option<f64>,
    pub draft_rounds: u64,
    /// Maximum draft tokens per request in the selected speculative graphs (`flare_speculative_draft_tokens`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub speculative_draft_tokens: Option<u64>,
    /// Requests currently waiting for readmission after KV page preemption (`flare_swapped_requests`).
    #[serde(default)]
    pub swapped_requests: u64,
    /// Non-zero terminal text generation counts by finish reason (`flare_requests_finished_total`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub finish_reasons: BTreeMap<String, u64>,
    /// Non-zero sampling parameter clamp counts (`flare_sampling_parameter_clamped_total`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub sampling_clamps: BTreeMap<String, u64>,
    pub graphs: Vec<(String, u64)>,
    /// Populated automatically whenever the loaded model exposes `flare_engram_*` tables
    /// (e.g., DeepSeek Engram or Qwen PLE).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engram: Option<EngramDetail>,
    /// Populated automatically when lossless KV-cache checkpoint compression is enabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kv_codec: Option<KvCodecDetail>,
    /// Populated automatically for pure-diffusion and multimodal omni cores (`#952`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diffusion: Option<DiffusionDetail>,
    /// Populated automatically for stateless ENCODE cores (`/v1/embeddings`, `/v1/rerank`; v0.8.0+).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encode: Option<EncodeDetail>,
    /// Populated automatically when HyperFlare v0.7.7+ exposes vLLM-parity request histograms
    /// and pressure counters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_metrics: Option<RequestMetricsDetail>,
}

pub type LabeledSeries = HashMap<String, Vec<(HashMap<String, String>, f64)>>;
pub type HistogramBuckets = HashMap<String, Vec<(f64, u64)>>;

const REQUEST_HISTOGRAMS: &[&str] = &[
    "flare_request_queue_seconds",
    "flare_request_prefill_seconds",
    "flare_request_decode_seconds",
    "flare_request_inference_seconds",
    "flare_request_e2e_seconds",
    "flare_time_to_first_token_seconds",
    "flare_time_per_output_token_seconds",
    "flare_inter_token_latency_seconds",
    "flare_request_prompt_tokens",
    "flare_request_prefill_computed_tokens",
    "flare_request_generated_tokens",
    "flare_request_max_tokens",
    "flare_request_preemptions",
    "flare_request_choices",
    "flare_request_max_choice_generated_tokens",
];

fn is_valid_unbracketed_host(host: &str) -> bool {
    !host.is_empty()
        && host.len() <= 253
        && host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
}

/// Parse an authority (`host`, `host:port`, `[ipv6]`, or `[ipv6]:port`) into `(host, port)`.
///
/// Rejects userinfo (`@`), non-IPv6 bracketed hosts, unbracketed colons, and port `0`.
/// Normalizes wildcard bind addresses (`0.0.0.0` / `*` -> `127.0.0.1`, `::` -> `::1`).
/// When `default_port` is `None`, an explicit port (`1..=65535`) is required.
pub(crate) fn parse_authority_host_port(
    authority: &str,
    default_port: Option<u16>,
) -> Option<(String, u16)> {
    if authority.is_empty() || authority.contains('@') {
        return None;
    }
    if let Some(rest) = authority.strip_prefix('[') {
        let (host, port_part) = rest.split_once(']')?;
        let port = if port_part.is_empty() {
            default_port?
        } else {
            port_part.strip_prefix(':')?.parse::<u16>().ok()?
        };
        if port == 0 {
            return None;
        }
        let norm = if host == "::" { "::1" } else { host };
        if norm.parse::<std::net::Ipv6Addr>().is_err() {
            return None;
        }
        return Some((norm.to_owned(), port));
    }
    if authority.contains('[') || authority.contains(']') {
        return None;
    }
    if let Some((host, port_s)) = authority.rsplit_once(':') {
        if host.contains(':') {
            return None;
        }
        let port = port_s.parse::<u16>().ok()?;
        if port == 0 {
            return None;
        }
        let norm = if host == "0.0.0.0" || host == "*" {
            "127.0.0.1"
        } else {
            host
        };
        if !is_valid_unbracketed_host(norm) {
            return None;
        }
        return Some((norm.to_owned(), port));
    }
    let port = default_port?;
    let norm = if authority == "0.0.0.0" || authority == "*" {
        "127.0.0.1"
    } else {
        authority
    };
    if !is_valid_unbracketed_host(norm) {
        return None;
    }
    Some((norm.to_owned(), port))
}

pub fn parse_http_url(raw: &str) -> Option<(String, u16)> {
    if raw.bytes().any(|b| b.is_ascii_control()) {
        return None;
    }
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.bytes().any(|b| b.is_ascii_whitespace()) {
        return None;
    }
    let (default_port, stripped) = if let Some(rest) = trimmed.strip_prefix("https://") {
        (443u16, rest)
    } else if let Some(rest) = trimmed.strip_prefix("http://") {
        (80u16, rest)
    } else {
        (80u16, trimmed)
    };
    let authority = stripped.split('/').next().unwrap_or(stripped);
    parse_authority_host_port(authority, Some(default_port))
}

pub fn format_host_header(host: &str, port: u16) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

const MAX_PROM_RESPONSE_BYTES: usize = 2 * 1024 * 1024;

/// Classified failure reason for rank-0 `/v1/models` and `/metrics` scrapes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ScrapeError {
    InvalidUrl,
    Dns,
    Timeout,
    ConnectOrTls,
    HttpStatus(u16),
    BodyTooLarge,
    NonPrometheus,
}

impl ScrapeError {
    pub fn reason(&self) -> String {
        match self {
            Self::InvalidUrl => "invalid_url".to_owned(),
            Self::Dns => "dns".to_owned(),
            Self::Timeout => "timeout".to_owned(),
            Self::ConnectOrTls => "connect_or_tls".to_owned(),
            Self::HttpStatus(code) => format!("http_status({code})"),
            Self::BodyTooLarge => "body_too_large".to_owned(),
            Self::NonPrometheus => "non_prometheus".to_owned(),
        }
    }
}

fn classify_reqwest_error(err: &reqwest::Error) -> ScrapeError {
    if err.is_timeout() {
        return ScrapeError::Timeout;
    }
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = cur {
        let lower = e.to_string().to_ascii_lowercase();
        if lower.contains("dns error")
            || lower.contains("failed to lookup address")
            || lower.contains("name or service not known")
            || lower.contains("nodename nor servname")
            || lower.contains("no such host")
        {
            return ScrapeError::Dns;
        }
        cur = e.source();
    }
    ScrapeError::ConnectOrTls
}

async fn http_get_with_client(
    client: &reqwest::Client,
    scheme: &str,
    host: &str,
    port: u16,
    path: &str,
    timeout: Duration,
) -> Result<String, ScrapeError> {
    let host_hdr = format_host_header(host, port);
    let url = format!("{scheme}://{host_hdr}{path}");
    match tokio::time::timeout(timeout, async {
        let resp = client
            .get(&url)
            .timeout(timeout)
            .header(reqwest::header::ACCEPT, "*/*")
            .send()
            .await
            .map_err(|e| classify_reqwest_error(&e))?;
        if resp.status() != reqwest::StatusCode::OK {
            return Err(ScrapeError::HttpStatus(resp.status().as_u16()));
        }
        let (bytes, truncated) = crate::http::read_bounded_bytes(resp, MAX_PROM_RESPONSE_BYTES)
            .await
            .map_err(|e| classify_reqwest_error(&e))?;
        if truncated {
            return Err(ScrapeError::BodyTooLarge);
        }
        Ok(String::from_utf8_lossy(&bytes).into_owned())
    })
    .await
    {
        Ok(res) => res,
        Err(_) => Err(ScrapeError::Timeout),
    }
}

fn parse_string_list(val: Option<&Value>) -> Vec<String> {
    let mut out = Vec::new();
    if let Some(arr) = val.and_then(Value::as_array) {
        for item in arr {
            if let Some(s) = item.as_str().map(str::trim).filter(|s| !s.is_empty()) {
                let owned = s.to_owned();
                if !out.contains(&owned) {
                    out.push(owned);
                }
            }
        }
    }
    out
}

pub fn parse_models_json(body: &str) -> ModelMetadata {
    let Ok(val) = serde_json::from_str::<Value>(body) else {
        return ModelMetadata::default();
    };
    let item = val
        .get("data")
        .and_then(Value::as_array)
        .and_then(|arr| arr.first())
        .unwrap_or(&val);
    let flare = item.get("flare");
    let arch = item.get("architecture");
    let raw_modality = arch
        .and_then(|a| a.get("modality"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let arrow_parts = raw_modality.as_deref().and_then(split_modality_arrow);
    let input_modalities = {
        let from_arch = parse_string_list(arch.and_then(|a| a.get("input_modalities")));
        if !from_arch.is_empty() {
            from_arch
        } else if let Some((arrow_in, _)) = arrow_parts.as_ref().filter(|(i, _)| !i.is_empty()) {
            arrow_in.clone()
        } else {
            parse_string_list(flare.and_then(|f| f.get("input_modalities")))
        }
    };
    let output_modalities = {
        let from_arch = parse_string_list(arch.and_then(|a| a.get("output_modalities")));
        if !from_arch.is_empty() {
            from_arch
        } else if let Some((_, arrow_out)) = arrow_parts.as_ref().filter(|(_, o)| !o.is_empty()) {
            arrow_out.clone()
        } else {
            parse_string_list(flare.and_then(|f| f.get("output_modalities")))
        }
    };
    let modality = raw_modality.or_else(|| {
        (!input_modalities.is_empty() && !output_modalities.is_empty()).then(|| {
            format!(
                "{}->{}",
                input_modalities.join("+"),
                output_modalities.join("+")
            )
        })
    });
    let resolutions = parse_string_list(flare.and_then(|f| f.get("resolutions")));
    let default_resolution = flare
        .and_then(|f| f.get("default_resolution"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let image_editing = flare
        .and_then(|f| f.get("image_editing"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let preview_images = flare
        .and_then(|f| f.get("preview_images"))
        .and_then(Value::as_bool);
    let video_variants = parse_video_variants(flare.and_then(|f| f.get("video_variants")));
    let default_video_size = flare
        .and_then(|f| f.get("default_video_size"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            video_variants
                .iter()
                .find(|v| v.default)
                .or_else(|| video_variants.first())
                .map(|v| v.size.clone())
        });
    let default_video_seconds = flare
        .and_then(|f| f.get("default_video_seconds"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| {
            video_variants
                .iter()
                .find(|v| v.default)
                .or_else(|| video_variants.first())
                .map(|v| v.seconds.clone())
                .filter(|s| !s.is_empty())
        });
    let video_i2v = flare
        .and_then(|f| f.get("video_i2v"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let steps = flare.and_then(|f| f.get("steps")).and_then(|s| {
        Some(DiffusionSteps {
            default: u32::try_from(s.get("default")?.as_u64()?).ok()?,
            min: u32::try_from(s.get("min")?.as_u64()?).ok()?,
            max: u32::try_from(s.get("max")?.as_u64()?).ok()?,
        })
    });
    let positive_u64 = |obj: Option<&Value>, key: &str| {
        obj.and_then(|o| o.get(key))
            .and_then(Value::as_u64)
            .filter(|&v| v > 0)
    };
    let embedding_dim =
        positive_u64(flare, "embedding_dim").or_else(|| positive_u64(Some(item), "embedding_dim"));
    let score_dim =
        positive_u64(flare, "score_dim").or_else(|| positive_u64(Some(item), "score_dim"));
    let max_concurrency = positive_u64(flare, "max_concurrency")
        .or_else(|| positive_u64(Some(item), "max_concurrency"));
    let prefill_chunk_size = positive_u64(flare, "prefill_chunk_size")
        .or_else(|| positive_u64(Some(item), "prefill_chunk_size"));
    ModelMetadata {
        id: item
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned(),
        max_model_len: item.get("max_model_len").and_then(Value::as_u64),
        max_concurrency,
        prefill_chunk_size,
        modality,
        input_modalities,
        output_modalities,
        resolutions,
        default_resolution,
        image_editing,
        preview_images,
        video_variants,
        default_video_size,
        default_video_seconds,
        video_i2v,
        steps,
        embedding_dim,
        score_dim,
    }
}

fn format_video_seconds(frames: u32, fps: u32) -> String {
    if fps == 0 {
        return String::new();
    }
    if frames.is_multiple_of(fps) {
        return (frames / fps).to_string();
    }
    let s = format!("{:.2}", f64::from(frames) / f64::from(fps));
    s.trim_end_matches('0').trim_end_matches('.').to_owned()
}

fn parse_video_variants(val: Option<&Value>) -> Vec<VideoVariant> {
    let Some(arr) = val.and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for item in arr {
        let width = item
            .get("width")
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok())
            .unwrap_or(0);
        let height = item
            .get("height")
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok())
            .unwrap_or(0);
        let frames = item
            .get("frames")
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok())
            .unwrap_or(0);
        let fps = item
            .get("fps")
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok())
            .unwrap_or(0);
        let size = item
            .get("size")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| {
                if width > 0 && height > 0 {
                    format!("{width}x{height}")
                } else {
                    String::new()
                }
            });
        if size.is_empty() {
            continue;
        }
        let seconds = item
            .get("seconds")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| format_video_seconds(frames, fps));
        let has_audio = item
            .get("has_audio")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let default = item
            .get("default")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let variant = VideoVariant {
            size,
            width,
            height,
            frames,
            fps,
            seconds,
            has_audio,
            default,
        };
        if !out.contains(&variant) {
            out.push(variant);
        }
    }
    out
}

/// Find closing `}` outside double-quoted label values (respecting `\"` and `\\` escapes).
fn find_label_close(s: &str) -> Option<usize> {
    let bytes = s.as_bytes();
    let mut in_quotes = false;
    let mut escaped = false;
    for (i, &b) in bytes.iter().enumerate() {
        if in_quotes {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_quotes = false;
            }
        } else if b == b'"' {
            in_quotes = true;
        } else if b == b'}' {
            return Some(i);
        }
    }
    None
}

/// Parse Prometheus 0.0.4 exposition text into scalar gauges and labeled series.
#[allow(dead_code)]
pub fn parse_prometheus(text: &str) -> (HashMap<String, f64>, LabeledSeries) {
    let (scalars, labeled, _) = parse_prometheus_with_histograms(text);
    (scalars, labeled)
}

fn parse_le_bound(raw: &str) -> Option<f64> {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("+inf") || trimmed.eq_ignore_ascii_case("inf") {
        return Some(f64::INFINITY);
    }
    let val = trimmed.parse::<f64>().ok()?;
    if val.is_nan() || val == f64::NEG_INFINITY {
        return None;
    }
    Some(if val == 0.0 { 0.0 } else { val })
}

/// Parse Prometheus 0.0.4 exposition text into scalar gauges, labeled series, and sorted
/// cumulative bucket vectors for allowlisted HyperFlare v0.7.7+ request histograms.
pub fn parse_prometheus_with_histograms(
    text: &str,
) -> (HashMap<String, f64>, LabeledSeries, HistogramBuckets) {
    let mut scalars = HashMap::new();
    let mut labeled: LabeledSeries = HashMap::new();
    let mut histograms: HistogramBuckets = HashMap::new();

    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }

        if let Some(brace_start) = line.find('{') {
            let Some(rel_end) = find_label_close(&line[brace_start + 1..]) else {
                continue;
            };
            let brace_end = brace_start + 1 + rel_end;
            let name = &line[..brace_start];
            let lbl_raw = &line[brace_start + 1..brace_end];
            let val_part = line[brace_end + 1..]
                .split_whitespace()
                .next()
                .unwrap_or("");
            let Ok(val) = val_part.parse::<f64>() else {
                continue;
            };
            if !val.is_finite() {
                continue;
            }
            if let Some(base) = name.strip_suffix("_bucket") {
                if val >= 0.0 && REQUEST_HISTOGRAMS.contains(&base) {
                    let lbls = parse_prom_labels(lbl_raw);
                    if let Some(le) = lbls.get("le").and_then(|s| parse_le_bound(s)) {
                        histograms
                            .entry(base.to_owned())
                            .or_default()
                            .push((le, val.round() as u64));
                    }
                }
                continue;
            }
            labeled
                .entry(name.to_owned())
                .or_default()
                .push((parse_prom_labels(lbl_raw), val));
        } else {
            let mut it = line.split_whitespace();
            let Some(name) = it.next() else { continue };
            if name.ends_with("_bucket") {
                continue;
            }
            let Some(val_part) = it.next() else { continue };
            let Ok(val) = val_part.parse::<f64>() else {
                continue;
            };
            if !val.is_finite() {
                continue;
            }
            scalars.insert(name.to_owned(), val);
        }
    }

    for buckets in histograms.values_mut() {
        buckets.sort_by(|a, b| a.0.total_cmp(&b.0));
        let mut merged: Vec<(f64, u64)> = Vec::with_capacity(buckets.len());
        for &(le, count) in buckets.iter() {
            if let Some(last) = merged.last_mut()
                && last.0.to_bits() == le.to_bits()
            {
                last.1 = last.1.saturating_add(count);
            } else {
                merged.push((le, count));
            }
        }
        *buckets = merged;
    }

    (scalars, labeled, histograms)
}

/// Standard Prometheus linear-interpolation quantile estimator over cumulative histogram buckets.
///
/// Returns `None` for out-of-range quantiles, empty bucket lists, or zero total observations.
/// When the target quantile falls in the `+Inf` bucket, clamps cleanly to the highest finite bound.
pub fn histogram_quantile(buckets: &[(f64, u64)], q: f64) -> Option<f64> {
    if !q.is_finite() || !(0.0..=1.0).contains(&q) || buckets.is_empty() {
        return None;
    }

    // Copy, reject NaN / -Inf, normalize -0.0 -> 0.0, and ensure ascending `le` order and
    // non-decreasing cumulative counts.
    let mut sorted: Vec<(f64, u64)> = buckets
        .iter()
        .copied()
        .filter(|(le, _)| le.is_finite() || *le == f64::INFINITY)
        .map(|(le, count)| (if le == 0.0 { 0.0 } else { le }, count))
        .collect();
    if sorted.is_empty() {
        return None;
    }
    sorted.sort_by(|a, b| a.0.total_cmp(&b.0));
    let mut running_max = 0u64;
    for (_, count) in &mut sorted {
        if *count < running_max {
            *count = running_max;
        } else {
            running_max = *count;
        }
    }

    let total = sorted.last().map(|&(_, c)| c).unwrap_or(0);
    if total == 0 {
        return None;
    }

    let rank = q * total as f64;
    let idx = sorted
        .iter()
        .position(|&(_, c)| c as f64 >= rank)
        .unwrap_or(sorted.len() - 1);
    let (upper, curr_count) = sorted[idx];

    if upper.is_infinite() {
        // Clamp to the highest finite upper bound preceding `+Inf`.
        return sorted[..idx]
            .iter()
            .rev()
            .find(|(le, _)| le.is_finite())
            .map(|&(le, _)| le);
    }

    let (lower, prev_count) = if idx == 0 {
        if upper <= 0.0 {
            return Some(upper);
        }
        (0.0, 0.0)
    } else {
        (sorted[idx - 1].0, sorted[idx - 1].1 as f64)
    };
    let delta = curr_count as f64 - prev_count;
    if delta <= 0.0 {
        return Some(lower);
    }
    let fraction = ((rank - prev_count) / delta).clamp(0.0, 1.0);
    let est = lower + (upper - lower) * fraction;
    est.is_finite().then_some(est)
}

fn parse_prom_labels(raw: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    let bytes = raw.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        while i < bytes.len() && (bytes[i] == b',' || bytes[i].is_ascii_whitespace()) {
            i += 1;
        }
        let k_start = i;
        while i < bytes.len() && bytes[i] != b'=' {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let key = raw[k_start..i].trim();
        i += 1;
        if i >= bytes.len() || bytes[i] != b'"' {
            break;
        }
        i += 1;
        let v_start = i;
        while i < bytes.len() && bytes[i] != b'"' {
            if bytes[i] == b'\\' && i + 1 < bytes.len() {
                i += 2;
            } else {
                i += 1;
            }
        }
        let val = &raw[v_start..i.min(bytes.len())];
        if i < bytes.len() {
            i += 1;
        }
        if !key.is_empty() {
            map.insert(key.to_owned(), val.to_owned());
        }
    }
    map
}

fn sum_labeled(labeled: &LabeledSeries, metric: &str, filter: &[(&str, &str)]) -> f64 {
    let Some(series) = labeled.get(metric) else {
        return 0.0;
    };
    let mut total = 0.0;
    for (lbls, val) in series {
        if filter
            .iter()
            .all(|&(k, v)| lbls.get(k).map(String::as_str) == Some(v))
        {
            total += *val;
        }
    }
    total
}

/// Stateful per-launch Prometheus tracker computing live deltas (step ms, per-depth MTP, Engram).
#[derive(Default)]
pub struct Scraper {
    launch: String,
    url: String,
    model: ModelMetadata,
    last_models: Option<Instant>,
    prev_at: Option<Instant>,
    prev_scalars: HashMap<String, f64>,
    prev_labeled: LabeledSeries,
    /// Cached TLS-verifying client with `.resolve_to_addrs(raw_host, &addrs)` so HTTPS scrapes
    /// through `orbit_addrs` preserve the original hostname for SNI and X.509 verification and
    /// fail over across all resolved addresses without rebuilding a client on every 1 Hz poll.
    resolved_https_client: Option<(String, Vec<std::net::SocketAddr>, reqwest::Client)>,
    #[cfg(test)]
    test_ca_der: Option<Vec<u8>>,
    #[cfg(test)]
    test_resolved_addrs: Option<Vec<std::net::SocketAddr>>,
}

fn extract_engram(
    sc: &HashMap<String, f64>,
    prev_sc: &HashMap<String, f64>,
    dt_secs: Option<f64>,
) -> Option<EngramDetail> {
    let has_engram = sc.keys().any(|k| k.starts_with("flare_engram_"));
    if !has_engram {
        return None;
    }
    let cur = |k: &str| sc.get(k).copied().unwrap_or(0.0);
    let delta = |k: &str| -> Option<f64> {
        let prev = prev_sc.get(k).copied()?;
        let diff = cur(k) - prev;
        (diff >= 0.0).then_some(diff)
    };
    let rate = |k: &str| -> f64 {
        match (delta(k), dt_secs.filter(|&d| d > 0.05)) {
            (Some(d), Some(dt)) => d / dt,
            _ => 0.0,
        }
    };

    let gathers_total = cur("flare_engram_gathers_total") as u64;
    let gather_ns = cur("flare_engram_gather_nanoseconds_total");
    let hits = cur("flare_engram_row_cache_hits_total") as u64;
    let misses = cur("flare_engram_row_cache_misses_total") as u64;
    let evictions = cur("flare_engram_row_cache_evictions_total") as u64;
    let resident_rows = cur("flare_engram_row_cache_resident_rows") as u64;
    let capacity_rows = cur("flare_engram_row_cache_capacity_rows") as u64;
    let cache_bytes = cur("flare_engram_row_cache_bytes") as u64;
    let resident_scale_bytes = cur("flare_engram_resident_scale_bytes") as u64;
    let disk_reads = cur("flare_engram_disk_reads_total") as u64;
    let disk_bytes = cur("flare_engram_disk_bytes_total") as u64;
    let prefetch_rows = cur("flare_engram_prefetch_rows_loaded_total") as u64;
    let prefetch_errors = cur("flare_engram_prefetch_errors_total") as u64;

    let is_disk =
        capacity_rows > 0 || cache_bytes > 0 || resident_scale_bytes > 0 || disk_reads > 0;
    let storage = if is_disk { "disk" } else { "ram" }.to_owned();

    let per_gather_ms = |ns_key: &str| -> Option<f64> {
        if let (Some(d_ns), Some(d_g)) = (delta(ns_key), delta("flare_engram_gathers_total"))
            && d_g > 0.0
        {
            return Some((d_ns / d_g) / 1e6);
        }
        let tot_ns = cur(ns_key);
        let tot_g = cur("flare_engram_gathers_total");
        (tot_g > 0.0 && tot_ns > 0.0).then_some((tot_ns / tot_g) / 1e6)
    };

    let avg_gather_ms = per_gather_ms("flare_engram_gather_nanoseconds_total").or_else(|| {
        (gathers_total > 0 && gather_ns >= 0.0).then_some((gather_ns / gathers_total as f64) / 1e6)
    });

    let lookups = hits.saturating_add(misses);
    let row_cache_hit_rate = (lookups > 0).then_some(hits as f64 / lookups as f64);
    let row_cache_live_hit_rate = match (
        delta("flare_engram_row_cache_hits_total"),
        delta("flare_engram_row_cache_misses_total"),
    ) {
        (Some(dh), Some(dm)) if dh + dm > 0.0 => Some((dh / (dh + dm)).clamp(0.0, 1.0)),
        _ => None,
    };

    Some(EngramDetail {
        storage,
        resident_scales: resident_scale_bytes > 0,
        gathers_total,
        gathers_per_sec: rate("flare_engram_gathers_total"),
        avg_gather_ms,
        row_cache_resident_rows: resident_rows,
        row_cache_capacity_rows: capacity_rows,
        row_cache_bytes: cache_bytes,
        resident_scale_bytes,
        row_cache_hits_total: hits,
        row_cache_misses_total: misses,
        row_cache_evictions_total: evictions,
        row_cache_hit_rate,
        row_cache_live_hit_rate,
        evictions_per_sec: rate("flare_engram_row_cache_evictions_total"),
        disk_reads_total: disk_reads,
        disk_bytes_total: disk_bytes,
        disk_read_iops: rate("flare_engram_disk_reads_total"),
        disk_read_bps: rate("flare_engram_disk_bytes_total"),
        disk_plan_ms: per_gather_ms("flare_engram_disk_plan_nanoseconds_total"),
        disk_submit_ms: per_gather_ms("flare_engram_disk_submit_nanoseconds_total"),
        disk_wait_ms: per_gather_ms("flare_engram_disk_wait_nanoseconds_total"),
        disk_complete_ms: per_gather_ms("flare_engram_disk_complete_nanoseconds_total"),
        prefetch_rows_loaded_total: prefetch_rows,
        prefetch_rows_per_sec: rate("flare_engram_prefetch_rows_loaded_total"),
        prefetch_errors_total: prefetch_errors,
    })
}

fn extract_kv_codec(lb: &LabeledSeries) -> Option<KvCodecDetail> {
    let active = lb.get("flare_kv_codec_active")?;
    let placement = active
        .iter()
        .find(|(_, v)| *v > 0.0)
        .and_then(|(lbls, _)| lbls.get("placement"))?
        .clone();
    let original_bytes = sum_labeled(
        lb,
        "flare_kv_codec_original_bytes_total",
        &[("placement", &placement)],
    ) as u64;
    let stored_bytes = sum_labeled(
        lb,
        "flare_kv_codec_stored_bytes_total",
        &[("placement", &placement)],
    ) as u64;
    let failed_windows = sum_labeled(
        lb,
        "flare_kv_codec_failed_windows_total",
        &[("placement", &placement)],
    ) as u64;
    let verification_failures =
        sum_labeled(lb, "flare_kv_codec_verification_failures_total", &[]) as u64;
    let compression_ratio = (stored_bytes > 0 && original_bytes > 0)
        .then_some(original_bytes as f64 / stored_bytes as f64);
    Some(KvCodecDetail {
        placement,
        original_bytes,
        stored_bytes,
        compression_ratio,
        failed_windows,
        verification_failures,
    })
}

fn summarize_histogram(
    base: &str,
    sc: &HashMap<String, f64>,
    lb: &LabeledSeries,
    hist: &HistogramBuckets,
) -> Option<HistogramSummary> {
    let count_key = format!("{base}_count");
    let sum_key = format!("{base}_sum");
    let buckets = hist.get(base).map(Vec::as_slice);

    let raw_count = sc
        .get(&count_key)
        .copied()
        .filter(|v| v.is_finite() && *v >= 0.0)
        .or_else(|| {
            lb.contains_key(&count_key)
                .then(|| sum_labeled(lb, &count_key, &[]))
                .filter(|v| v.is_finite() && *v >= 0.0)
        });
    let count = raw_count
        .map(|v| v.round() as u64)
        .or_else(|| buckets.and_then(|b| b.last().map(|&(_, c)| c)))
        .unwrap_or(0);
    if count == 0 {
        return None;
    }

    let raw_sum = sc
        .get(&sum_key)
        .copied()
        .filter(|v| v.is_finite())
        .or_else(|| {
            lb.contains_key(&sum_key)
                .then(|| sum_labeled(lb, &sum_key, &[]))
                .filter(|v| v.is_finite())
        });
    let sum = raw_sum.unwrap_or(0.0);
    let mean = raw_sum.map(|s| s / count as f64);
    let p50 = buckets.and_then(|b| histogram_quantile(b, 0.50));
    let p95 = buckets.and_then(|b| histogram_quantile(b, 0.95));
    let p99 = buckets.and_then(|b| histogram_quantile(b, 0.99));

    Some(HistogramSummary {
        count,
        sum,
        mean,
        p50,
        p95,
        p99,
    })
}

fn metric_counter_value(sc: &HashMap<String, f64>, lb: &LabeledSeries, name: &str) -> Option<f64> {
    let mut sum = 0.0;
    let mut found = false;
    if let Some(&v) = sc.get(name)
        && v.is_finite()
        && v >= 0.0
    {
        sum += v;
        found = true;
    }
    if let Some(series) = lb.get(name) {
        for (_, v) in series {
            if v.is_finite() && *v >= 0.0 {
                sum += *v;
                found = true;
            }
        }
    }
    found.then_some(sum).filter(|s| s.is_finite())
}

fn extract_request_metrics(
    sc: &HashMap<String, f64>,
    prev_sc: &HashMap<String, f64>,
    lb: &LabeledSeries,
    prev_lb: &LabeledSeries,
    hist: &HistogramBuckets,
) -> Option<RequestMetricsDetail> {
    let has_histogram = !hist.is_empty()
        || REQUEST_HISTOGRAMS.iter().any(|base| {
            let ck = format!("{base}_count");
            let sk = format!("{base}_sum");
            sc.contains_key(&ck)
                || sc.contains_key(&sk)
                || lb.contains_key(&ck)
                || lb.contains_key(&sk)
        });
    let has_counters = sc.contains_key("flare_requests_output_limited_total")
        || sc.contains_key("flare_cache_lookup_tokens_total")
        || sc.contains_key("flare_cache_reused_tokens_total")
        || sc.contains_key("flare_host_cache_lookup_tokens_total")
        || lb.contains_key("flare_host_cache_lookup_tokens_total")
        || sc.contains_key("flare_host_cache_reused_tokens_total")
        || lb.contains_key("flare_host_cache_reused_tokens_total")
        || sc.contains_key("flare_parked_requests")
        || lb.contains_key("flare_admission_rejections_total")
        || sc.contains_key("flare_admission_rejections_total");
    if !has_histogram && !has_counters {
        return None;
    }

    let counter_u64 = |name: &str| {
        metric_counter_value(sc, lb, name)
            .map(|v| v.round() as u64)
            .unwrap_or(0)
    };
    let output_limited_total = counter_u64("flare_requests_output_limited_total");
    let cache_lookup_tokens_total = counter_u64("flare_cache_lookup_tokens_total");
    let cache_reused_tokens_total = counter_u64("flare_cache_reused_tokens_total");
    let host_cache_lookup_tokens_total = counter_u64("flare_host_cache_lookup_tokens_total");
    let host_cache_reused_tokens_total = counter_u64("flare_host_cache_reused_tokens_total");
    let parked_requests = counter_u64("flare_parked_requests");

    let cumulative_hit_rate = |reused: u64, lookup: u64| -> Option<f64> {
        (lookup > 0)
            .then_some(reused as f64 / lookup as f64)
            .filter(|r| r.is_finite())
            .map(|r| r.clamp(0.0, 1.0))
    };
    let live_hit_rate = |lookup_metric: &str, reused_metric: &str| -> Option<f64> {
        let cur_l = metric_counter_value(sc, lb, lookup_metric)?;
        let prev_l = metric_counter_value(prev_sc, prev_lb, lookup_metric)?;
        let d_l = cur_l - prev_l;
        if !(d_l.is_finite() && d_l > 0.0) {
            return None;
        }
        // Match cumulative's 0-default when `reused` is lazily emitted (absent on an earlier
        // tick, then present once the first cache hit occurs), while still refusing to fabricate
        // 0.0 if the `reused` key was present but invalid/overflowed.
        let reused_val = |s: &HashMap<String, f64>, l: &LabeledSeries| -> Option<f64> {
            if let Some(v) = metric_counter_value(s, l, reused_metric) {
                Some(v)
            } else if s.contains_key(reused_metric) || l.contains_key(reused_metric) {
                None
            } else {
                Some(0.0)
            }
        };
        let cur_r = reused_val(sc, lb)?;
        let prev_r = reused_val(prev_sc, prev_lb)?;
        let d_r = cur_r - prev_r;
        (d_r.is_finite() && d_r >= 0.0)
            .then_some(d_r / d_l)
            .filter(|r| r.is_finite())
            .map(|r| r.clamp(0.0, 1.0))
    };

    let prefix_cache_token_hit_rate =
        cumulative_hit_rate(cache_reused_tokens_total, cache_lookup_tokens_total);
    let prefix_cache_live_token_hit_rate = live_hit_rate(
        "flare_cache_lookup_tokens_total",
        "flare_cache_reused_tokens_total",
    );

    let host_cache_token_hit_rate = cumulative_hit_rate(
        host_cache_reused_tokens_total,
        host_cache_lookup_tokens_total,
    );
    let host_cache_live_token_hit_rate = live_hit_rate(
        "flare_host_cache_lookup_tokens_total",
        "flare_host_cache_reused_tokens_total",
    );

    let mut admission_rejections = BTreeMap::new();
    let mut admission_rejections_total = 0u64;
    if let Some(series) = lb.get("flare_admission_rejections_total") {
        for (lbls, val) in series {
            if val.is_finite() && *val >= 0.0 {
                let count = val.round() as u64;
                admission_rejections_total = admission_rejections_total.saturating_add(count);
                if count > 0
                    && let Some(reason) = lbls.get("reason")
                    && !reason.is_empty()
                {
                    *admission_rejections.entry(reason.clone()).or_insert(0) += count;
                }
            }
        }
    } else if let Some(val) = sc
        .get("flare_admission_rejections_total")
        .copied()
        .filter(|v| v.is_finite() && *v >= 0.0)
    {
        admission_rejections_total = val.round() as u64;
    }

    let h = |name: &str| summarize_histogram(name, sc, lb, hist);
    Some(RequestMetricsDetail {
        queue_seconds: h("flare_request_queue_seconds"),
        prefill_seconds: h("flare_request_prefill_seconds"),
        decode_seconds: h("flare_request_decode_seconds"),
        inference_seconds: h("flare_request_inference_seconds"),
        e2e_seconds: h("flare_request_e2e_seconds"),
        ttft_seconds: h("flare_time_to_first_token_seconds"),
        tpot_seconds: h("flare_time_per_output_token_seconds"),
        itl_seconds: h("flare_inter_token_latency_seconds"),
        prompt_tokens: h("flare_request_prompt_tokens"),
        prefill_computed_tokens: h("flare_request_prefill_computed_tokens"),
        generated_tokens: h("flare_request_generated_tokens"),
        max_tokens: h("flare_request_max_tokens"),
        preemptions: h("flare_request_preemptions"),
        choices: h("flare_request_choices"),
        max_choice_generated_tokens: h("flare_request_max_choice_generated_tokens"),
        output_limited_total,
        cache_lookup_tokens_total,
        cache_reused_tokens_total,
        prefix_cache_token_hit_rate,
        prefix_cache_live_token_hit_rate,
        host_cache_lookup_tokens_total,
        host_cache_reused_tokens_total,
        host_cache_token_hit_rate,
        host_cache_live_token_hit_rate,
        parked_requests,
        admission_rejections,
        admission_rejections_total,
    })
}

impl Scraper {
    pub fn reset(&mut self, launch: &str, url: &str) {
        self.launch = launch.to_owned();
        self.url = url.to_owned();
        self.model = ModelMetadata::default();
        self.last_models = None;
        self.prev_at = None;
        self.prev_scalars.clear();
        self.prev_labeled.clear();
        self.resolved_https_client = None;
    }

    pub fn compute_detail(
        &mut self,
        url: &str,
        model: ModelMetadata,
        prom_text: &str,
    ) -> Option<FlareDetail> {
        let now = Instant::now();
        let dt_secs = self
            .prev_at
            .map(|at| now.saturating_duration_since(at).as_secs_f64());
        let detail = self.compute_detail_with_dt(url, model, prom_text, dt_secs);
        if detail.is_some() {
            self.prev_at = Some(now);
        }
        detail
    }

    pub fn compute_detail_with_dt(
        &mut self,
        url: &str,
        model: ModelMetadata,
        prom_text: &str,
        dt_secs: Option<f64>,
    ) -> Option<FlareDetail> {
        if !prom_text.contains("flare_") {
            return None;
        }
        let (sc, lb, hist) = parse_prometheus_with_histograms(prom_text);

        let live_step_ms = if !self.prev_labeled.is_empty() {
            let d_ns = sum_labeled(&lb, "flare_scheduler_execution_nanoseconds_total", &[])
                - sum_labeled(
                    &self.prev_labeled,
                    "flare_scheduler_execution_nanoseconds_total",
                    &[],
                );
            let d_ex = sum_labeled(&lb, "flare_scheduler_executions_total", &[])
                - sum_labeled(&self.prev_labeled, "flare_scheduler_executions_total", &[]);
            (d_ex > 0.0 && d_ns >= 0.0).then_some((d_ns / d_ex) / 1e6)
        } else {
            None
        };
        let step_ms = live_step_ms.or_else(|| {
            let tot_ns = sum_labeled(&lb, "flare_scheduler_execution_nanoseconds_total", &[]);
            let tot_ex = sum_labeled(&lb, "flare_scheduler_executions_total", &[]);
            (tot_ex > 0.0).then_some((tot_ns / tot_ex) / 1e6)
        });

        let is_mtp_series =
            |lbls: &HashMap<String, String>| lbls.get("source").is_none_or(|src| src == "mtp");
        let sum_mtp_drafts = |map: &LabeledSeries, depth: &str, outcome: &str| -> f64 {
            map.get("flare_speculative_drafts_total")
                .map(|series| {
                    series
                        .iter()
                        .filter(|(lbls, _)| {
                            is_mtp_series(lbls)
                                && lbls.get("depth").is_some_and(|v| v == depth)
                                && lbls.get("outcome").is_some_and(|v| v == outcome)
                        })
                        .map(|(_, v)| *v)
                        .sum()
                })
                .unwrap_or(0.0)
        };
        let mut depth_nums = BTreeSet::new();
        if let Some(series) = lb.get("flare_speculative_drafts_total") {
            for (lbls, _) in series {
                if is_mtp_series(lbls)
                    && let Some(d) = lbls.get("depth").and_then(|s| s.parse::<u32>().ok())
                {
                    depth_nums.insert(d);
                }
            }
        }
        let mut mtp_depths = Vec::new();
        for d in depth_nums {
            let ds = d.to_string();
            let off_cur = sum_mtp_drafts(&lb, &ds, "offered");
            let acc_cur = sum_mtp_drafts(&lb, &ds, "accepted");
            let off_prev = sum_mtp_drafts(&self.prev_labeled, &ds, "offered");
            let acc_prev = sum_mtp_drafts(&self.prev_labeled, &ds, "accepted");
            let d_off = off_cur - off_prev;
            let d_acc = acc_cur - acc_prev;
            if off_cur <= 0.0 {
                continue;
            }
            let (rate, live) = if !self.prev_labeled.is_empty() && d_off >= 3.0 && d_acc >= 0.0 {
                ((d_acc / d_off).clamp(0.0, 1.0) as f32, true)
            } else {
                ((acc_cur / off_cur).clamp(0.0, 1.0) as f32, false)
            };
            mtp_depths.push(MtpDepthStat {
                depth: d,
                rate,
                live,
            });
        }

        let acc_drafts = sc
            .get("flare_accepted_draft_tokens_total")
            .copied()
            .unwrap_or(0.0);
        let ver_drafts = sc
            .get("flare_verification_draft_tokens_total")
            .copied()
            .unwrap_or(0.0);
        let draft_rounds = sc
            .get("flare_draft_request_rounds_total")
            .copied()
            .unwrap_or(0.0);

        let lookups = sc.get("flare_cache_lookups_total").copied().unwrap_or(0.0);
        let hits = sc.get("flare_cache_hits_total").copied().unwrap_or(0.0);

        let mut graphs: Vec<(String, u64)> = lb
            .get("flare_graph_launches_total")
            .map(|series| {
                series
                    .iter()
                    .filter_map(|(lbls, v)| {
                        (*v > 0.0).then(|| lbls.get("kind").cloned().map(|k| (k, *v as u64)))?
                    })
                    .collect()
            })
            .unwrap_or_default();
        graphs.sort_by_key(|a| std::cmp::Reverse(a.1));

        let active_reqs = sc.get("flare_active_requests").copied().unwrap_or(0.0) as u64;
        let free_slots = sc.get("flare_free_request_slots").copied().unwrap_or(0.0) as u64;
        let max_concurrency = model.max_concurrency.or_else(|| {
            let sum = active_reqs + free_slots;
            (sum > 0).then_some(sum)
        });

        let engram = extract_engram(&sc, &self.prev_scalars, dt_secs);
        let kv_codec = extract_kv_codec(&lb);
        let request_metrics =
            extract_request_metrics(&sc, &self.prev_scalars, &lb, &self.prev_labeled, &hist);
        let images_generations_total = sum_labeled(
            &lb,
            "flare_http_requests_total",
            &[("api", "images_generations")],
        ) as u64;
        let images_edits_total =
            sum_labeled(&lb, "flare_http_requests_total", &[("api", "images_edits")]) as u64;
        let videos_total = (sum_labeled(&lb, "flare_http_requests_total", &[("api", "videos")])
            + sum_labeled(
                &lb,
                "flare_http_requests_total",
                &[("api", "videos_create")],
            )) as u64;
        let encode_launches = sum_labeled(
            &lb,
            "flare_graph_launches_total",
            &[("kind", "diffusion_encode")],
        ) as u64;
        let denoise_launches = sum_labeled(
            &lb,
            "flare_graph_launches_total",
            &[("kind", "diffusion_denoise")],
        ) as u64;
        let decode_launches = sum_labeled(
            &lb,
            "flare_graph_launches_total",
            &[("kind", "diffusion_decode")],
        ) as u64;
        let has_diffusion_activity = images_generations_total > 0
            || images_edits_total > 0
            || videos_total > 0
            || encode_launches > 0
            || denoise_launches > 0
            || decode_launches > 0;
        let diffusion =
            (model.produces_media() || has_diffusion_activity).then_some(DiffusionDetail {
                images_generations_total,
                images_edits_total,
                videos_total,
                encode_launches,
                denoise_launches,
                decode_launches,
            });
        let embeddings_total =
            sum_labeled(&lb, "flare_http_requests_total", &[("api", "embeddings")]) as u64;
        let rerank_total =
            sum_labeled(&lb, "flare_http_requests_total", &[("api", "rerank")]) as u64;
        let encode_graph_launches =
            sum_labeled(&lb, "flare_graph_launches_total", &[("kind", "encode")]) as u64;
        let has_encode_activity =
            embeddings_total > 0 || rerank_total > 0 || encode_graph_launches > 0;
        let encode = (model.serves_embeddings() || model.serves_rerank() || has_encode_activity)
            .then_some(EncodeDetail {
                embeddings_total,
                rerank_total,
                encode_launches: encode_graph_launches,
            });

        let swapped_requests = sc
            .get("flare_swapped_requests")
            .copied()
            .filter(|&v| v >= 0.0)
            .unwrap_or(0.0) as u64;
        let speculative_draft_tokens = sc
            .get("flare_speculative_draft_tokens")
            .copied()
            .filter(|&v| v > 0.0)
            .map(|v| v as u64);
        let mut finish_reasons = BTreeMap::new();
        if let Some(series) = lb.get("flare_requests_finished_total") {
            for (lbls, val) in series {
                if *val > 0.0
                    && let Some(reason) = lbls.get("finish_reason")
                    && !reason.is_empty()
                {
                    *finish_reasons.entry(reason.clone()).or_insert(0) += *val as u64;
                }
            }
        }
        let mut sampling_clamps = BTreeMap::new();
        if let Some(series) = lb.get("flare_sampling_parameter_clamped_total") {
            for (lbls, val) in series {
                if *val > 0.0
                    && let Some(param) = lbls.get("parameter")
                    && !param.is_empty()
                {
                    *sampling_clamps.entry(param.clone()).or_insert(0) += *val as u64;
                }
            }
        }
        let gauge_u64 = |name: &str| {
            sc.get(name)
                .copied()
                .filter(|value| value.is_finite() && *value >= 0.0)
                .map(|value| value as u64)
        };
        let gauge_f64 = |name: &str| sc.get(name).copied().filter(|value| value.is_finite());

        let detail = FlareDetail {
            url: url.to_owned(),
            model,
            max_concurrency,
            cancelled: sc
                .get("flare_requests_cancelled_total")
                .copied()
                .unwrap_or(0.0) as u64,
            tps_1m: sc
                .get("flare_generated_tokens_last_minute")
                .copied()
                .unwrap_or(0.0)
                / 60.0,
            step_ms,
            cache_hit_rate: (lookups > 0.0).then_some(hits / lookups),
            checkpoints: sc.get("flare_cached_checkpoints").copied().unwrap_or(0.0) as u64,
            host_cache_mem_bytes: sc
                .get("flare_host_cache_memory_bytes")
                .copied()
                .unwrap_or(0.0) as u64,
            host_cache_disk_bytes: sc
                .get("flare_host_cache_disk_bytes")
                .copied()
                .unwrap_or(0.0) as u64,
            host_cache_in_bps: sc
                .get("flare_host_cache_inbound_bytes_per_second")
                .copied()
                .unwrap_or(0.0),
            host_cache_out_bps: sc
                .get("flare_host_cache_outbound_bytes_per_second")
                .copied()
                .unwrap_or(0.0),
            sleeping: sc.get("flare_sleeping").copied().unwrap_or(0.0) > 0.0,
            request_kv_pages: gauge_u64("flare_request_kv_pages"),
            request_kv_tokens: gauge_u64("flare_request_kv_tokens"),
            reserved_kv_pages: gauge_u64("flare_reserved_kv_pages"),
            kv_cache_usage_ratio: gauge_f64("flare_kv_cache_usage_ratio"),
            cached_kv_pages_pinned: gauge_u64("flare_cached_kv_pages_pinned"),
            cached_kv_pages_idle: gauge_u64("flare_cached_kv_pages_idle"),
            process_resident_memory_bytes: gauge_u64("process_resident_memory_bytes"),
            process_virtual_memory_bytes: gauge_u64("process_virtual_memory_bytes"),
            process_cpu_seconds_total: gauge_f64("process_cpu_seconds_total"),
            process_open_fds: gauge_u64("process_open_fds"),
            process_max_fds: gauge_u64("process_max_fds"),
            mtp_depths,
            mtp_accept_rate: (ver_drafts > 0.0)
                .then_some((acc_drafts / ver_drafts).clamp(0.0, 1.0)),
            mean_toks_per_step: (draft_rounds > 0.0).then_some(1.0 + acc_drafts / draft_rounds),
            draft_rounds: draft_rounds as u64,
            speculative_draft_tokens,
            swapped_requests,
            finish_reasons,
            sampling_clamps,
            graphs,
            engram,
            kv_codec,
            diffusion,
            encode,
            request_metrics,
        };

        self.prev_scalars = sc;
        self.prev_labeled = lb;
        Some(detail)
    }

    async fn resolve_https_target(
        &mut self,
        raw_host: &str,
        port: u16,
        mapped: &str,
    ) -> Result<reqwest::Client, ScrapeError> {
        #[cfg(test)]
        let sock_addrs = if let Some(ref override_addrs) = self.test_resolved_addrs {
            override_addrs.clone()
        } else if let Ok(ip) = mapped.parse::<std::net::IpAddr>() {
            vec![std::net::SocketAddr::new(ip, port)]
        } else {
            let iter = tokio::time::timeout(HTTP_TIMEOUT, tokio::net::lookup_host((mapped, port)))
                .await
                .map_err(|_| ScrapeError::Timeout)?
                .map_err(|_| ScrapeError::Dns)?;
            let mut addrs = Vec::new();
            for addr in iter {
                if !addrs.contains(&addr) {
                    addrs.push(addr);
                }
            }
            addrs
        };
        #[cfg(not(test))]
        let sock_addrs = if let Ok(ip) = mapped.parse::<std::net::IpAddr>() {
            vec![std::net::SocketAddr::new(ip, port)]
        } else {
            let iter = tokio::time::timeout(HTTP_TIMEOUT, tokio::net::lookup_host((mapped, port)))
                .await
                .map_err(|_| ScrapeError::Timeout)?
                .map_err(|_| ScrapeError::Dns)?;
            let mut addrs = Vec::new();
            for addr in iter {
                if !addrs.contains(&addr) {
                    addrs.push(addr);
                }
            }
            addrs
        };
        if sock_addrs.is_empty() {
            return Err(ScrapeError::Dns);
        }
        if let Some((ref cached_host, ref cached_addrs, ref client)) = self.resolved_https_client
            && cached_host == raw_host
            && cached_addrs == &sock_addrs
        {
            return Ok(client.clone());
        }
        #[cfg(test)]
        let built = if let Some(ref ca_der) = self.test_ca_der {
            crate::http::build_no_redirect_client_with_resolve_addrs_and_ca(
                raw_host,
                &sock_addrs,
                ca_der,
            )
        } else {
            crate::http::build_no_redirect_client_with_resolve_addrs(raw_host, &sock_addrs)
        };
        #[cfg(not(test))]
        let built = crate::http::build_no_redirect_client_with_resolve_addrs(raw_host, &sock_addrs);

        let client = built.map_err(|_| ScrapeError::ConnectOrTls)?;
        self.resolved_https_client = Some((raw_host.to_owned(), sock_addrs, client.clone()));
        Ok(client)
    }

    /// Poll `url` (optionally mapping cluster node hostnames via `orbit.toml` addresses),
    /// returning a classified [`ScrapeError`] on failure.
    ///
    /// For `https://` endpoints whose host maps through `orbit_addrs`, preserves `raw_host` in
    /// the request URL and binds DNS resolution via `reqwest::ClientBuilder::resolve_to_addrs` so
    /// TLS SNI and X.509 certificate hostname verification validate the configured node hostname
    /// across all resolved addresses.
    pub async fn poll_url_with_addrs_classified(
        &mut self,
        url: &str,
        orbit_addrs: &HashMap<String, String>,
    ) -> Result<FlareDetail, ScrapeError> {
        let scheme = if url.trim_start().starts_with("https://") {
            "https"
        } else {
            "http"
        };
        let (raw_host, port) = parse_http_url(url).ok_or(ScrapeError::InvalidUrl)?;
        let mapped = if raw_host != "127.0.0.1" && raw_host != "localhost" {
            orbit_addrs.get(&raw_host).filter(|m| *m != &raw_host)
        } else {
            None
        };

        let (request_host, custom_client) = if scheme == "https" {
            if let Some(mapped_addr) = mapped {
                let client = self
                    .resolve_https_target(&raw_host, port, mapped_addr)
                    .await?;
                (raw_host, Some(client))
            } else {
                (raw_host, None)
            }
        } else {
            let host = mapped.cloned().unwrap_or(raw_host);
            (host, None)
        };
        let client = custom_client
            .as_ref()
            .unwrap_or_else(|| crate::http::no_redirect_client());

        let now = Instant::now();
        if self
            .last_models
            .is_none_or(|t| now.duration_since(t) >= MODELS_TTL)
        {
            if let Ok(body) = http_get_with_client(
                client,
                scheme,
                &request_host,
                port,
                "/v1/models",
                HTTP_TIMEOUT,
            )
            .await
            {
                let parsed = parse_models_json(&body);
                if !parsed.id.is_empty() || self.model.id.is_empty() {
                    self.model = parsed;
                }
            }
            self.last_models = Some(now);
        }
        let prom_text = http_get_with_client(
            client,
            scheme,
            &request_host,
            port,
            "/metrics",
            HTTP_TIMEOUT,
        )
        .await?;
        self.compute_detail(url, self.model.clone(), &prom_text)
            .ok_or(ScrapeError::NonPrometheus)
    }

    #[cfg(test)]
    pub async fn poll_url_with_addrs(
        &mut self,
        url: &str,
        orbit_addrs: &HashMap<String, String>,
    ) -> Option<FlareDetail> {
        self.poll_url_with_addrs_classified(url, orbit_addrs)
            .await
            .ok()
    }

    #[cfg(test)]
    pub async fn poll_url(&mut self, url: &str) -> Option<FlareDetail> {
        self.poll_url_with_addrs(url, &HashMap::new()).await
    }
}

#[derive(Default)]
struct GroupSlotState {
    scraper: Scraper,
    last_warn: Option<Instant>,
    last_error: Option<ScrapeError>,
}

/// Per-group non-overlapping poll slot. An atomic `in_flight` guard ensures a slow or blackholed
/// group skips overlapping ticks without stalling sibling groups' 1 Hz cadence.
#[derive(Default)]
struct GroupPollSlot {
    in_flight: AtomicBool,
    state: tokio::sync::Mutex<GroupSlotState>,
}

struct InFlightResetGuard {
    flag: Arc<GroupPollSlot>,
}

impl Drop for InFlightResetGuard {
    fn drop(&mut self) {
        self.flag.in_flight.store(false, Ordering::Release);
    }
}

fn dispatch_serving_group_polls(
    serving: Vec<(String, String)>,
    override_url: Option<&str>,
    urls: &HashMap<String, String>,
    orbit_addrs: &HashMap<String, String>,
    slots: &mut HashMap<String, Arc<GroupPollSlot>>,
    store: &Arc<Store>,
) -> Vec<(String, tokio::task::JoinHandle<()>)> {
    let mut spawned = Vec::new();
    for (name, launch) in serving {
        let Some(url) = override_url
            .or_else(|| urls.get(&name).map(String::as_str))
            .map(str::to_owned)
        else {
            continue;
        };
        let slot = slots
            .entry(name.clone())
            .or_insert_with(|| Arc::new(GroupPollSlot::default()))
            .clone();
        if slot
            .in_flight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            // Previous scrape for this group is still in flight; skip only this group.
            continue;
        }
        let guard = InFlightResetGuard { flag: slot.clone() };
        let orbit_c = orbit_addrs.clone();
        let store_c = store.clone();
        let name_c = name.clone();
        let handle = tokio::spawn(async move {
            let _in_flight_guard = guard;
            let mut st = slot.state.lock().await;
            if st.scraper.launch != launch {
                st.last_warn = None;
                st.last_error = None;
            }
            if st.scraper.launch != launch || st.scraper.url != url {
                st.scraper.reset(&launch, &url);
            }
            match st
                .scraper
                .poll_url_with_addrs_classified(&url, &orbit_c)
                .await
            {
                Ok(detail) => {
                    store_c.set_group_detail(&name_c, &launch, detail);
                    st.last_warn = None;
                    st.last_error = None;
                }
                Err(err) => {
                    st.last_error = Some(err.clone());
                    if st
                        .last_warn
                        .is_none_or(|t| t.elapsed() >= Duration::from_secs(60))
                    {
                        st.last_warn = Some(Instant::now());
                        tracing::warn!(
                            group = %name_c,
                            url = %crate::gateway::redact_secret_url(&url),
                            reason = %err.reason(),
                            timeout_ms = HTTP_TIMEOUT.as_millis() as u64,
                            "rank-0 Prometheus /metrics scrape failed"
                        );
                    }
                }
            }
        });
        spawned.push((name, handle));
    }
    spawned
}

/// Background task that watches the store for serving groups, resolves each group's rank-zero
/// URL (from `override_url`, ephemeral launch hints, `flare orbit ls --json`, or rank-0 node
/// default port), maps peer hostnames via `orbit.toml`, and dispatches independent per-group
/// 1 Hz `/v1/models` + `/metrics` polls.
pub async fn supervise(
    flare: Flare,
    store: Arc<Store>,
    override_url: Option<String>,
    orbit_config: Option<std::path::PathBuf>,
) {
    let mut slots: HashMap<String, Arc<GroupPollSlot>> = HashMap::new();
    let mut urls: HashMap<String, String> = HashMap::new();
    let mut known_launches: HashMap<String, String> = HashMap::new();
    let mut last_ls: Option<Instant> = None;
    let mut orbit_addrs: HashMap<String, String> = HashMap::new();
    let mut last_orbit_reload: Option<Instant> = None;
    let mut ticker = tokio::time::interval(POLL_INTERVAL);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        ticker.tick().await;
        let serving = store.serving_launches();
        if serving.is_empty() {
            slots.clear();
            urls.clear();
            known_launches.clear();
            continue;
        }

        // Prune stale slots when one of several concurrent groups stops.
        slots.retain(|name, _| serving.iter().any(|(n, _)| n == name));
        known_launches.retain(|name, _| serving.iter().any(|(n, _)| n == name));

        // Drop cached URLs for groups whose launch ID changed so re-placed groups re-resolve.
        for (name, launch) in &serving {
            if known_launches.get(name).is_some_and(|prev| prev != launch) {
                urls.remove(name);
            }
            known_launches.insert(name.clone(), launch.clone());
        }

        // Pull launch-matching URL hints recorded by `control::start_group` / `launch_custom`.
        for (name, launch) in &serving {
            if !urls.contains_key(name)
                && let Some(url) = store.url_hint_for_launch(name, launch)
            {
                urls.insert(name.clone(), url);
            }
        }

        let need_url =
            override_url.is_none() && serving.iter().any(|(name, _)| !urls.contains_key(name));
        if need_url && last_ls.is_none_or(|t| t.elapsed() >= Duration::from_secs(10)) {
            last_ls = Some(Instant::now());
            if let Ok(ls) = flare.ls().await {
                store.set_saved_groups(&ls.saved);
                for saved in ls.saved {
                    if let Some(url) = saved.url {
                        urls.insert(saved.name, url);
                    }
                }
                // Fallback for externally-launched ephemeral groups: rank-0 node on default port 8000.
                for node in &ls.nodes {
                    for run in &node.groups {
                        if run.running && run.rank == 0 && !urls.contains_key(&run.name) {
                            urls.insert(run.name.clone(), format!("http://{}:8000", node.name));
                        }
                    }
                }
            }
        }

        if last_orbit_reload.is_none_or(|t| t.elapsed() >= Duration::from_secs(60)) {
            let cfg_path = orbit_config.clone();
            orbit_addrs = tokio::task::spawn_blocking(move || {
                crate::ssh::load_orbit_addresses(cfg_path.as_deref())
            })
            .await
            .unwrap_or_default();
            last_orbit_reload = Some(Instant::now());
        }

        let _ = dispatch_serving_group_polls(
            serving,
            override_url.as_deref(),
            &urls,
            &orbit_addrs,
            &mut slots,
            &store,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_models_and_prometheus_metrics() {
        let models = r#"{"object":"list","data":[{"id":"GLM-5.3-Flash","max_model_len":262144,"flare":{"max_concurrency":8,"prefill_chunk_size":4096}}]}"#;
        let meta = parse_models_json(models);
        assert_eq!(meta.id, "GLM-5.3-Flash");
        assert_eq!(meta.max_model_len, Some(262_144));
        assert_eq!(meta.max_concurrency, Some(8));
        assert_eq!(meta.prefill_chunk_size, Some(4096));

        let prom = "\
# HELP flare_active_requests Active requests
flare_active_requests 2
flare_free_request_slots 6
flare_requests_cancelled_total 1
flare_generated_tokens_last_minute 12000
flare_cache_lookups_total 100
flare_cache_hits_total 84
flare_cached_checkpoints 12
flare_host_cache_memory_bytes 1073741824
flare_host_cache_inbound_bytes_per_second 50000000
flare_accepted_draft_tokens_total 750
flare_verification_draft_tokens_total 1000
flare_draft_request_rounds_total 300
flare_scheduler_execution_nanoseconds_total{kind=\"decode\"} 94000000
flare_scheduler_executions_total{kind=\"decode\"} 10
flare_speculative_drafts_total{depth=\"1\",outcome=\"offered\"} 100
flare_speculative_drafts_total{depth=\"1\",outcome=\"accepted\"} 88
flare_speculative_drafts_total{depth=\"2\",outcome=\"offered\"} 100
flare_speculative_drafts_total{depth=\"2\",outcome=\"accepted\"} 62
flare_graph_launches_total{kind=\"decode_b1\"} 500
flare_graph_launches_total{kind=\"prefill\"} 120
";
        let mut scraper = Scraper::default();
        let detail = scraper
            .compute_detail("http://spark-0:7777", meta, prom)
            .unwrap();
        assert_eq!(detail.max_concurrency, Some(8));
        assert_eq!(detail.cancelled, 1);
        assert!((detail.tps_1m - 200.0).abs() < 1e-6);
        assert!((detail.step_ms.unwrap() - 9.4).abs() < 1e-6);
        assert!((detail.cache_hit_rate.unwrap() - 0.84).abs() < 1e-6);
        assert_eq!(detail.checkpoints, 12);
        assert_eq!(detail.host_cache_mem_bytes, 1_073_741_824);
        assert_eq!(detail.mtp_depths.len(), 2);
        assert_eq!(detail.mtp_depths[0].depth, 1);
        assert!((detail.mtp_depths[0].rate - 0.88).abs() < 1e-6);
        assert!((detail.mtp_accept_rate.unwrap() - 0.75).abs() < 1e-6);
        assert!((detail.mean_toks_per_step.unwrap() - 3.5).abs() < 1e-6);
        assert_eq!(detail.graphs[0], ("decode_b1".to_owned(), 500));
        assert!(detail.engram.is_none());
        assert!(detail.kv_codec.is_none());
    }

    #[test]
    fn dynamically_parses_disk_and_ram_engram_and_kv_codec_metrics() {
        let mut scraper = Scraper::default();
        let meta = ModelMetadata {
            id: "Qwen3.8-Flash-Next".into(),
            ..ModelMetadata::default()
        };
        let tick1 = "\
flare_active_requests 2
flare_engram_gathers_total 100
flare_engram_gather_nanoseconds_total 120000000
flare_engram_row_cache_hits_total 700
flare_engram_row_cache_misses_total 300
flare_engram_row_cache_evictions_total 50
flare_engram_row_cache_resident_rows 80000
flare_engram_row_cache_capacity_rows 100000
flare_engram_row_cache_bytes 1073741824
flare_engram_resident_scale_bytes 3200000000
flare_engram_disk_reads_total 400
flare_engram_disk_bytes_total 50000000
flare_engram_disk_plan_nanoseconds_total 10000000
flare_engram_disk_submit_nanoseconds_total 5000000
flare_engram_disk_wait_nanoseconds_total 80000000
flare_engram_disk_complete_nanoseconds_total 15000000
flare_engram_prefetch_rows_loaded_total 200
flare_engram_prefetch_errors_total 0
flare_kv_codec_active{placement=\"gpu\"} 1
flare_kv_codec_original_bytes_total{placement=\"gpu\"} 1000000000
flare_kv_codec_stored_bytes_total{placement=\"gpu\"} 400000000
flare_kv_codec_failed_windows_total{placement=\"gpu\"} 0
flare_kv_codec_verification_failures_total{stage=\"stored\"} 0
flare_kv_codec_verification_failures_total{stage=\"original\"} 0
";
        let d1 = scraper
            .compute_detail_with_dt("http://spark-0:8000", meta.clone(), tick1, None)
            .unwrap();
        let e1 = d1.engram.as_ref().unwrap();
        assert_eq!(e1.storage, "disk");
        assert!(e1.resident_scales);
        assert!((e1.avg_gather_ms.unwrap() - 1.2).abs() < 1e-6);
        assert!((e1.row_cache_hit_rate.unwrap() - 0.7).abs() < 1e-6);
        assert!(e1.row_cache_live_hit_rate.is_none());

        let codec = d1.kv_codec.as_ref().unwrap();
        assert_eq!(codec.placement, "gpu");
        assert!((codec.compression_ratio.unwrap() - 2.5).abs() < 1e-6);

        let tick2 = "\
flare_active_requests 2
flare_engram_gathers_total 150
flare_engram_gather_nanoseconds_total 195000000
flare_engram_row_cache_hits_total 860
flare_engram_row_cache_misses_total 340
flare_engram_row_cache_evictions_total 70
flare_engram_row_cache_resident_rows 95000
flare_engram_row_cache_capacity_rows 100000
flare_engram_row_cache_bytes 1073741824
flare_engram_resident_scale_bytes 3200000000
flare_engram_disk_reads_total 600
flare_engram_disk_bytes_total 90000000
flare_engram_disk_plan_nanoseconds_total 15000000
flare_engram_disk_submit_nanoseconds_total 7500000
flare_engram_disk_wait_nanoseconds_total 130000000
flare_engram_disk_complete_nanoseconds_total 25000000
flare_engram_prefetch_rows_loaded_total 320
flare_engram_prefetch_errors_total 1
";
        let d2 = scraper
            .compute_detail_with_dt("http://spark-0:8000", meta.clone(), tick2, Some(2.0))
            .unwrap();
        let e2 = d2.engram.as_ref().unwrap();
        assert_eq!(e2.gathers_per_sec, 25.0);
        // Delta gather_ns = 75ms across 50 gathers -> 1.5 ms/gather.
        assert!((e2.avg_gather_ms.unwrap() - 1.5).abs() < 1e-6);
        // Delta hits = 160, misses = 40 -> 80% live hit rate.
        assert!((e2.row_cache_live_hit_rate.unwrap() - 0.8).abs() < 1e-6);
        assert_eq!(e2.evictions_per_sec, 10.0);
        assert_eq!(e2.disk_read_iops, 100.0);
        assert_eq!(e2.disk_read_bps, 20_000_000.0);
        assert!((e2.disk_wait_ms.unwrap() - 1.0).abs() < 1e-6);
        assert_eq!(e2.prefetch_rows_per_sec, 60.0);
        assert_eq!(e2.prefetch_errors_total, 1);

        // RAM-backed Engram (e.g. --embedding-table-storage ram): no row cache or disk reads.
        let mut ram_scraper = Scraper::default();
        let ram_prom = "\
flare_engram_gathers_total 200
flare_engram_gather_nanoseconds_total 40000000
flare_engram_row_cache_capacity_rows 0
flare_engram_row_cache_bytes 0
flare_engram_resident_scale_bytes 0
flare_engram_disk_reads_total 0
";
        let dr = ram_scraper
            .compute_detail_with_dt("http://spark-0:8000", meta, ram_prom, None)
            .unwrap();
        let er = dr.engram.as_ref().unwrap();
        assert_eq!(er.storage, "ram");
        assert!(!er.resident_scales);
        assert!((er.avg_gather_ms.unwrap() - 0.2).abs() < 1e-6);
    }

    #[tokio::test]
    async fn scraper_polls_live_http_models_and_metrics() {
        use std::sync::atomic::{AtomicU64, Ordering};
        let calls = Arc::new(AtomicU64::new(0));
        let calls_ref = calls.clone();
        let app = axum::Router::new()
            .route(
                "/v1/models",
                axum::routing::get(|| async {
                    r#"{"object":"list","data":[{"id":"GLM-5.3-Flash","max_model_len":131072,"flare":{"max_concurrency":4,"prefill_chunk_size":2048}}]}"#
                }),
            )
            .route(
                "/metrics",
                axum::routing::get(move || {
                    let n = calls_ref.fetch_add(1, Ordering::Relaxed) + 1;
                    async move {
                        let ns = n * 100_000_000;
                        let ex = n * 10;
                        let off = n * 20;
                        let acc = n * 16;
                        format!(
                            "flare_active_requests 1\n\
                             flare_free_request_slots 3\n\
                             flare_scheduler_execution_nanoseconds_total{{kind=\"decode\"}} {ns}\n\
                             flare_scheduler_executions_total{{kind=\"decode\"}} {ex}\n\
                             flare_speculative_drafts_total{{depth=\"1\",outcome=\"offered\"}} {off}\n\
                             flare_speculative_drafts_total{{depth=\"1\",outcome=\"accepted\"}} {acc}\n"
                        )
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let url = format!("http://{addr}");
        let mut scraper = Scraper::default();
        let first = scraper.poll_url(&url).await.unwrap();
        assert_eq!(first.model.id, "GLM-5.3-Flash");
        assert_eq!(first.model.max_model_len, Some(131_072));
        assert!(!first.mtp_depths[0].live);

        let second = scraper.poll_url(&url).await.unwrap();
        assert!((second.step_ms.unwrap() - 10.0).abs() < 1e-6);
        assert!(second.mtp_depths[0].live);
        assert!((second.mtp_depths[0].rate - 0.8).abs() < 1e-6);
        server.abort();
    }

    #[test]
    fn parse_http_url_rejects_crlf_userinfo_and_control_chars() {
        assert_eq!(
            parse_http_url("http://192.0.2.10:7777"),
            Some(("192.0.2.10".into(), 7777))
        );
        assert_eq!(
            parse_http_url("http://[::1]:8000/v1"),
            Some(("::1".into(), 8000))
        );
        assert_eq!(
            parse_http_url("http://0.0.0.0:9000"),
            Some(("127.0.0.1".into(), 9000))
        );
        assert_eq!(parse_http_url("http://evil.com\r\nX-Injected: 1:80"), None);
        assert_eq!(parse_http_url("http://evil.com\nInjected:80"), None);
        assert_eq!(parse_http_url("http://user:pass@192.0.2.10:7777"), None);
        assert_eq!(parse_http_url("http://bad host:7777"), None);
        assert_eq!(parse_http_url("http://bad$host:7777"), None);
    }

    #[test]
    fn parses_diffusion_and_omni_model_metadata_and_prometheus_counters() {
        let diff_json = r#"{
            "object": "list",
            "data": [{
                "id": "FLUX.2-dev",
                "max_model_len": 512,
                "architecture": {
                    "modality": "text+image->image",
                    "input_modalities": ["text", "image"],
                    "output_modalities": ["image"]
                },
                "flare": {
                    "max_concurrency": 4,
                    "resolutions": ["1024x1024", "832x1216"],
                    "default_resolution": "1024x1024",
                    "image_editing": true,
                    "steps": {"default": 28, "min": 4, "max": 50}
                }
            }]
        }"#;
        let meta = parse_models_json(diff_json);
        assert_eq!(meta.id, "FLUX.2-dev");
        assert!(meta.is_pure_diffusion());
        assert!(!meta.is_omni());
        assert!(meta.accepts_image());
        assert!(meta.image_editing);
        assert_eq!(meta.default_resolution.as_deref(), Some("1024x1024"));
        assert_eq!(meta.resolutions, vec!["1024x1024", "832x1216"]);
        assert_eq!(
            meta.steps,
            Some(DiffusionSteps {
                default: 28,
                min: 4,
                max: 50
            })
        );
        assert_eq!(meta.litellm_mode(), "image_generation");
        assert_eq!(
            meta.supported_endpoints(),
            vec!["/v1/images/generations", "/v1/images/edits"]
        );

        let prom = concat!(
            "flare_active_requests 1\n",
            "flare_free_request_slots 3\n",
            "flare_http_requests_total{api=\"images_generations\"} 12\n",
            "flare_http_requests_total{api=\"images_edits\"} 3\n",
            "flare_graph_launches_total{kind=\"diffusion_encode\"} 15\n",
            "flare_graph_launches_total{kind=\"diffusion_denoise\"} 420\n",
            "flare_graph_launches_total{kind=\"diffusion_decode\"} 15\n",
        );
        let mut scraper = Scraper::default();
        let detail = scraper
            .compute_detail_with_dt("http://127.0.0.1:7778", meta, prom, Some(1.0))
            .unwrap();
        let diff = detail.diffusion.expect("diffusion counters populated");
        assert_eq!(diff.images_generations_total, 12);
        assert_eq!(diff.images_edits_total, 3);
        assert_eq!(diff.encode_launches, 15);
        assert_eq!(diff.denoise_launches, 420);
        assert_eq!(diff.decode_launches, 15);

        // Omni model produces both text and image.
        let omni_json = r#"{
            "data": [{
                "id": "Omni-Unified",
                "max_model_len": 131072,
                "architecture": {
                    "modality": "text+image->text+image",
                    "input_modalities": ["text", "image"],
                    "output_modalities": ["text", "image"]
                },
                "flare": {
                    "resolutions": ["1024x1024"],
                    "default_resolution": "1024x1024",
                    "image_editing": true
                }
            }]
        }"#;
        let omni = parse_models_json(omni_json);
        assert!(omni.is_omni());
        assert!(!omni.is_pure_diffusion());
        assert_eq!(omni.litellm_mode(), "chat");
        assert!(omni.supported_endpoints().contains(&"/v1/chat/completions"));
        assert!(omni.supported_endpoints().contains(&"/v1/images/edits"));

        // H3: arrow-only modality without arrays still classifies pure diffusion & video cores.
        let arrow_only = parse_models_json(
            r#"{"id":"FLUX.2-dev","architecture":{"modality":"text->image"},"flare":{"resolutions":["1024x1024","1024x1024","1280x720"],"steps":{"default":8,"min":1,"max":4294967296}}}"#,
        );
        assert!(arrow_only.is_pure_diffusion());
        assert!(!arrow_only.produces_text());
        assert_eq!(arrow_only.litellm_mode(), "image_generation");
        assert_eq!(
            arrow_only.supported_endpoints(),
            vec!["/v1/images/generations"]
        );
        // H4: duplicate resolutions are deduplicated preserving order.
        assert_eq!(arrow_only.resolutions, vec!["1024x1024", "1280x720"]);
        // L3: overflowing u32 step bound safely yields None instead of truncating to 0.
        assert!(arrow_only.steps.is_none());

        let video_only =
            parse_models_json(r#"{"id":"Wan-Video","architecture":{"modality":"text->video"}}"#);
        assert!(!video_only.produces_text());
        assert!(!video_only.produces_image());
        assert!(video_only.produces_video());
        assert!(video_only.is_pure_video());
        assert!(video_only.is_pure_diffusion());
        assert_eq!(video_only.litellm_mode(), "video_generation");
        assert_eq!(video_only.supported_endpoints(), vec!["/v1/videos"]);

        // Pure-video diffusion card with co-emitted audio, multiple variants, and I2V support.
        let video_full = parse_models_json(
            r#"{
                "data": [{
                    "id": "LTX-2-Video",
                    "max_model_len": 512,
                    "architecture": {
                        "modality": "text+image->video+audio",
                        "input_modalities": ["text", "image"],
                        "output_modalities": ["video", "audio"]
                    },
                    "flare": {
                        "max_concurrency": 2,
                        "video_variants": [
                            {"size": "1280x720", "width": 1280, "height": 720, "frames": 121, "fps": 24, "seconds": "5.04", "has_audio": true, "default": true},
                            {"size": "640x360", "width": 640, "height": 360, "frames": 48, "fps": 24, "seconds": "2", "has_audio": false, "default": false}
                        ],
                        "default_video_size": "1280x720",
                        "default_video_seconds": "5.04",
                        "video_i2v": true,
                        "steps": {"default": 30, "min": 8, "max": 50}
                    }
                }]
            }"#,
        );
        assert!(video_full.is_pure_video());
        assert!(video_full.produces_audio());
        assert!(video_full.video_i2v);
        assert_eq!(video_full.default_video_size.as_deref(), Some("1280x720"));
        assert_eq!(video_full.default_video_seconds.as_deref(), Some("5.04"));
        assert_eq!(video_full.video_sizes(), vec!["1280x720", "640x360"]);
        assert_eq!(video_full.supported_endpoints(), vec!["/v1/videos"]);
        let vid_detail = scraper
            .compute_detail_with_dt(
                "http://127.0.0.1:7779",
                video_full,
                "flare_active_requests 1\nflare_graph_launches_total{kind=\"diffusion_denoise\"} 30\n",
                Some(1.0),
            )
            .unwrap();
        assert_eq!(vid_detail.diffusion.unwrap().denoise_launches, 30);

        // Omni text+video core reports chat mode + both chat and /v1/videos endpoints.
        let omni_vid = parse_models_json(
            r#"{"id":"Omni-Vid","architecture":{"modality":"text->text+video","input_modalities":["text"],"output_modalities":["text","video"]}}"#,
        );
        assert!(omni_vid.is_omni());
        assert!(!omni_vid.is_pure_video());
        assert!(!omni_vid.is_pure_diffusion());
        assert_eq!(omni_vid.litellm_mode(), "chat");
        assert!(omni_vid.supported_endpoints().contains(&"/v1/videos"));
        assert!(
            omni_vid
                .supported_endpoints()
                .contains(&"/v1/chat/completions")
        );

        // VideoVariant preserves explicit false booleans on serialization, and a
        // video_variants-only card (without architecture/output_modalities) stays pure video.
        let variants_only = parse_models_json(
            r#"{"id":"Silent-Video","flare":{"video_variants":[{"size":"640x360","width":640,"height":360,"frames":48,"fps":24,"seconds":"2","has_audio":false,"default":false}]}}"#,
        );
        assert!(!variants_only.produces_text());
        assert!(variants_only.is_pure_video());
        assert!(variants_only.is_pure_diffusion());
        assert!(!variants_only.is_omni());
        assert_eq!(variants_only.litellm_mode(), "video_generation");
        let serialized_var = serde_json::to_value(&variants_only.video_variants[0]).unwrap();
        assert_eq!(
            serialized_var.get("has_audio"),
            Some(&serde_json::json!(false))
        );
        assert_eq!(
            serialized_var.get("default"),
            Some(&serde_json::json!(false))
        );
    }

    #[test]
    fn parses_swapped_requests_draft_depth_finish_reasons_and_sampling_clamps() {
        let mut scraper = Scraper::default();
        let prom = r#"
flare_active_requests 2
flare_free_request_slots 14
flare_swapped_requests 3
flare_speculative_draft_tokens 7
flare_requests_finished_total{finish_reason="stop"} 42
flare_requests_finished_total{finish_reason="length"} 5
flare_requests_finished_total{finish_reason="tool_calls"} 9
flare_requests_finished_total{finish_reason="error"} 0
flare_sampling_parameter_clamped_total{parameter="temperature"} 2
flare_sampling_parameter_clamped_total{parameter="top_k"} 1
flare_sampling_parameter_clamped_total{parameter="top_p"} 0
"#;
        let detail = scraper
            .compute_detail_with_dt(
                "http://127.0.0.1:7777",
                ModelMetadata {
                    id: "DeepSeek-V4.1-Flash".into(),
                    ..ModelMetadata::default()
                },
                prom,
                Some(1.0),
            )
            .unwrap();
        assert_eq!(detail.swapped_requests, 3);
        assert_eq!(detail.speculative_draft_tokens, Some(7));
        assert_eq!(detail.finish_reasons.get("stop"), Some(&42));
        assert_eq!(detail.finish_reasons.get("length"), Some(&5));
        assert_eq!(detail.finish_reasons.get("tool_calls"), Some(&9));
        assert!(!detail.finish_reasons.contains_key("error"));
        assert_eq!(detail.sampling_clamps.get("temperature"), Some(&2));
        assert_eq!(detail.sampling_clamps.get("top_k"), Some(&1));
        assert!(!detail.sampling_clamps.contains_key("top_p"));
    }

    #[test]
    fn parses_audio_speech_capabilities_without_treating_video_audio_as_tts() {
        let tts = parse_models_json(
            r#"{
                "data": [{
                    "id": "Qwen3-TTS",
                    "max_model_len": 8192,
                    "architecture": {
                        "modality": "text->audio",
                        "input_modalities": ["text"],
                        "output_modalities": ["audio"]
                    }
                }]
            }"#,
        );
        assert!(tts.produces_audio());
        assert!(tts.produces_audio_speech());
        assert!(!tts.produces_media());
        assert!(!tts.produces_text());
        assert_eq!(tts.litellm_mode(), "audio_speech");
        assert_eq!(
            tts.supported_endpoints(),
            vec!["/v1/audio/speech", "/v1/audio/voices"]
        );

        let video_with_audio = parse_models_json(
            r#"{
                "id": "LTX-2-Video",
                "architecture": {
                    "modality": "text->video+audio",
                    "input_modalities": ["text"],
                    "output_modalities": ["video", "audio"]
                }
            }"#,
        );
        assert!(video_with_audio.produces_audio());
        assert!(!video_with_audio.produces_audio_speech());
        assert_eq!(video_with_audio.litellm_mode(), "video_generation");
        assert_eq!(video_with_audio.supported_endpoints(), vec!["/v1/videos"]);
    }
    #[test]
    fn parses_flare_sleeping_gauge() {
        let mut scraper = Scraper::default();
        let detail = scraper
            .compute_detail_with_dt(
                "http://127.0.0.1:7777",
                ModelMetadata {
                    id: "GLM-5.3".into(),
                    ..ModelMetadata::default()
                },
                "flare_active_requests 0\nflare_sleeping 1\n\
                 flare_request_kv_pages 12\nflare_request_kv_tokens 2048\n\
                 flare_reserved_kv_pages 20\nflare_kv_cache_usage_ratio 0.75\n\
                 flare_cached_kv_pages_pinned 4\nflare_cached_kv_pages_idle 3\n\
                 process_resident_memory_bytes 123456\nprocess_virtual_memory_bytes 987654\n\
                 process_cpu_seconds_total 90.5\nprocess_open_fds 12\nprocess_max_fds 1024\n",
                Some(1.0),
            )
            .unwrap();
        assert!(detail.sleeping);
        assert_eq!(detail.request_kv_pages, Some(12));
        assert_eq!(detail.request_kv_tokens, Some(2048));
        assert_eq!(detail.reserved_kv_pages, Some(20));
        assert_eq!(detail.kv_cache_usage_ratio, Some(0.75));
        assert_eq!(detail.cached_kv_pages_pinned, Some(4));
        assert_eq!(detail.cached_kv_pages_idle, Some(3));
        assert_eq!(detail.process_resident_memory_bytes, Some(123456));
        assert_eq!(detail.process_virtual_memory_bytes, Some(987654));
        assert_eq!(detail.process_cpu_seconds_total, Some(90.5));
        assert_eq!(detail.process_open_fds, Some(12));
        assert_eq!(detail.process_max_fds, Some(1024));
        assert!(detail.request_metrics.is_none());
    }

    #[test]
    fn histogram_quantile_handles_interpolation_first_bucket_inf_clamp_and_zero_count() {
        // Linear interpolation across buckets.
        let buckets = vec![(0.1, 2), (0.5, 8), (1.0, 10), (f64::INFINITY, 10)];
        assert!((histogram_quantile(&buckets, 0.50).unwrap() - 0.3).abs() < 1e-9);
        assert!((histogram_quantile(&buckets, 0.95).unwrap() - 0.875).abs() < 1e-9);
        // First bucket interpolates from 0.0.
        assert!((histogram_quantile(&buckets, 0.10).unwrap() - 0.05).abs() < 1e-9);

        // Quantile landing in `+Inf` clamps cleanly to the highest finite bound.
        let overflow = vec![(0.1, 2), (1.0, 8), (f64::INFINITY, 10)];
        assert_eq!(histogram_quantile(&overflow, 0.95), Some(1.0));
        assert_eq!(histogram_quantile(&overflow, 0.99), Some(1.0));

        // Zero total count returns None.
        let empty = vec![(0.1, 0), (1.0, 0), (f64::INFINITY, 0)];
        assert_eq!(histogram_quantile(&empty, 0.50), None);
        assert_eq!(histogram_quantile(&[], 0.50), None);
        assert_eq!(histogram_quantile(&[(f64::INFINITY, 4)], 0.50), None);
        assert_eq!(histogram_quantile(&buckets, -0.1), None);
        assert_eq!(histogram_quantile(&buckets, 1.1), None);
        assert_eq!(histogram_quantile(&buckets, f64::NAN), None);
    }

    #[test]
    fn parses_v077_request_histograms_prefix_token_hit_rate_and_pressure_counters() {
        let mut scraper = Scraper::default();
        let meta = ModelMetadata {
            id: "Qwen3.8-Flash".into(),
            ..ModelMetadata::default()
        };

        let tick1 = "\
flare_active_requests 2
flare_time_to_first_token_seconds_bucket{le=\"0.1\"} 2
flare_time_to_first_token_seconds_bucket{le=\"0.5\"} 8
flare_time_to_first_token_seconds_bucket{le=\"1.0\"} 10
flare_time_to_first_token_seconds_bucket{le=\"+Inf\"} 10
flare_time_to_first_token_seconds_sum 3.5
flare_time_to_first_token_seconds_count 10
flare_time_per_output_token_seconds_bucket{le=\"0.01\"} 5
flare_time_per_output_token_seconds_bucket{le=\"0.05\"} 8
flare_time_per_output_token_seconds_bucket{le=\"+Inf\"} 10
flare_time_per_output_token_seconds_sum 0.25
flare_time_per_output_token_seconds_count 10
flare_request_queue_seconds_bucket{le=\"0.05\"} 0
flare_request_queue_seconds_bucket{le=\"+Inf\"} 0
flare_request_queue_seconds_sum 0
flare_request_queue_seconds_count 0
flare_request_prompt_tokens_bucket{le=\"1024\"} 4
flare_request_prompt_tokens_bucket{le=\"4096\"} 10
flare_request_prompt_tokens_bucket{le=\"+Inf\"} 10
flare_request_prompt_tokens_sum 20000
flare_request_prompt_tokens_count 10
flare_requests_output_limited_total 3
flare_cache_lookup_tokens_total 10000
flare_cache_reused_tokens_total 7500
flare_parked_requests 2
flare_admission_rejections_total{reason=\"http_slots\"} 4
flare_admission_rejections_total{reason=\"request_queue\"} 1
flare_admission_rejections_total{reason=\"generation_capacity\"} 0
";
        let d1 = scraper
            .compute_detail_with_dt("http://192.0.2.10:7777", meta.clone(), tick1, None)
            .unwrap();
        let rm1 = d1.request_metrics.as_ref().expect("v0.7.7 request_metrics");
        let ttft = rm1.ttft_seconds.as_ref().expect("ttft summary");
        assert_eq!(ttft.count, 10);
        assert!((ttft.sum - 3.5).abs() < 1e-9);
        assert!((ttft.mean.unwrap() - 0.35).abs() < 1e-9);
        assert!((ttft.p50.unwrap() - 0.3).abs() < 1e-9);
        assert!((ttft.p95.unwrap() - 0.875).abs() < 1e-9);

        let tpot = rm1.tpot_seconds.as_ref().expect("tpot summary");
        assert!((tpot.p50.unwrap() - 0.01).abs() < 1e-9);
        // p95 lands in +Inf -> clamped to highest finite bucket (0.05).
        assert_eq!(tpot.p95, Some(0.05));

        // Zero-count histogram is omitted cleanly.
        assert!(rm1.queue_seconds.is_none());

        let prompt = rm1.prompt_tokens.as_ref().expect("prompt_tokens summary");
        assert_eq!(prompt.count, 10);
        assert!((prompt.mean.unwrap() - 2000.0).abs() < 1e-9);

        assert_eq!(rm1.output_limited_total, 3);
        assert_eq!(rm1.cache_lookup_tokens_total, 10_000);
        assert_eq!(rm1.cache_reused_tokens_total, 7_500);
        assert!((rm1.prefix_cache_token_hit_rate.unwrap() - 0.75).abs() < 1e-9);
        assert!(rm1.prefix_cache_live_token_hit_rate.is_none());
        assert_eq!(rm1.parked_requests, 2);
        assert_eq!(rm1.admission_rejections_total, 5);
        assert_eq!(rm1.admission_rejections.get("http_slots"), Some(&4));
        assert_eq!(rm1.admission_rejections.get("request_queue"), Some(&1));
        assert!(!rm1.admission_rejections.contains_key("generation_capacity"));

        // Second tick: delta lookup = 2000, delta reused = 1800 -> 90% live token hit rate.
        let tick2 = "\
flare_active_requests 1
flare_cache_lookup_tokens_total 12000
flare_cache_reused_tokens_total 9300
flare_parked_requests 0
";
        let d2 = scraper
            .compute_detail_with_dt("http://192.0.2.10:7777", meta.clone(), tick2, Some(1.0))
            .unwrap();
        let rm2 = d2.request_metrics.as_ref().expect("tick2 request_metrics");
        assert!((rm2.prefix_cache_token_hit_rate.unwrap() - 0.775).abs() < 1e-9);
        assert!((rm2.prefix_cache_live_token_hit_rate.unwrap() - 0.90).abs() < 1e-9);

        // Counter reset yields None for live delta hit rate instead of negative/bogus values.
        let tick3 = "\
flare_active_requests 1
flare_cache_lookup_tokens_total 100
flare_cache_reused_tokens_total 50
";
        let d3 = scraper
            .compute_detail_with_dt("http://192.0.2.10:7777", meta, tick3, Some(1.0))
            .unwrap();
        let rm3 = d3.request_metrics.as_ref().expect("tick3 request_metrics");
        assert!((rm3.prefix_cache_token_hit_rate.unwrap() - 0.5).abs() < 1e-9);
        assert!(rm3.prefix_cache_live_token_hit_rate.is_none());
    }

    #[test]
    fn histogram_rejects_neg_inf_normalizes_neg_zero_and_never_returns_non_finite() {
        assert_eq!(parse_le_bound("-Inf"), None);
        assert_eq!(parse_le_bound("-inf"), None);
        assert_eq!(parse_le_bound("-infinity"), None);
        assert_eq!(parse_le_bound("NaN"), None);
        let zero = parse_le_bound("-0.0").expect("normalized -0.0");
        assert_eq!(zero.to_bits(), 0.0_f64.to_bits());

        let text = "\
flare_time_to_first_token_seconds_bucket{le=\"-Inf\"} 1
flare_time_to_first_token_seconds_bucket{le=\"-0.0\"} 2
flare_time_to_first_token_seconds_bucket{le=\"0.0\"} 3
flare_time_to_first_token_seconds_bucket{le=\"1.0\"} 10
flare_time_to_first_token_seconds_bucket{le=\"+Inf\"} 10
";
        let (_, _, hist) = parse_prometheus_with_histograms(text);
        let buckets = hist
            .get("flare_time_to_first_token_seconds")
            .expect("histogram buckets");
        // `-Inf` is dropped; `-0.0` and `0.0` merge into a single `0.0` bucket with count 5.
        assert_eq!(buckets.len(), 3);
        assert_eq!(buckets[0].0.to_bits(), 0.0_f64.to_bits());
        assert_eq!(buckets[0].1, 5);
        assert_eq!(buckets[1], (1.0, 10));
        assert_eq!(buckets[2], (f64::INFINITY, 10));

        // Direct `histogram_quantile` calls reject `-Inf`, normalize `-0.0`, and never emit NaN/Inf.
        assert_eq!(histogram_quantile(&[(f64::NEG_INFINITY, 5)], 0.5), None);
        let with_neg_inf = vec![
            (f64::NEG_INFINITY, 2),
            (-0.0, 2),
            (1.0, 10),
            (f64::INFINITY, 10),
        ];
        for q in [0.0, 0.1, 0.5, 0.95, 1.0] {
            if let Some(v) = histogram_quantile(&with_neg_inf, q) {
                assert!(v.is_finite(), "non-finite quantile {v} for q={q}");
                assert!(!v.is_sign_negative() || v != 0.0);
            }
        }
        // Extreme finite span whose subtraction overflows to Inf must return None, not Some(Inf/NaN).
        let huge = vec![(-f64::MAX, 1), (f64::MAX, 2), (f64::INFINITY, 2)];
        assert_eq!(histogram_quantile(&huge, 0.75), None);
    }

    #[test]
    fn accepts_video_distinguishes_video_input_vlm_from_video_generation() {
        let vlm_json = r#"{
            "data": [{
                "id": "Qwen3-VL-32B",
                "max_model_len": 131072,
                "architecture": {
                    "modality": "text+image+video->text",
                    "input_modalities": ["text", "image", "video"],
                    "output_modalities": ["text"]
                }
            }]
        }"#;
        let vlm = parse_models_json(vlm_json);
        assert!(vlm.accepts_video());
        assert!(vlm.accepts_image());
        assert!(vlm.produces_text());
        assert!(!vlm.produces_video());
        assert!(!vlm.is_pure_video());
        assert!(!vlm.produces_media());
        assert_eq!(vlm.litellm_mode(), "chat");
        assert!(!vlm.supported_endpoints().contains(&"/v1/videos"));

        // Modality-arrow-only fallback without explicit input_modalities also works.
        let arrow_only = ModelMetadata {
            id: "Qwen3-VL-Arrow".into(),
            modality: Some("text+image+video->text".into()),
            ..ModelMetadata::default()
        };
        assert!(arrow_only.accepts_video());
        assert!(arrow_only.accepts_image());
        assert!(!arrow_only.produces_video());

        // Video generation diffusion model produces video, does NOT accept video input.
        let t2v = ModelMetadata {
            id: "LTX-2.3".into(),
            modality: Some("text->video".into()),
            input_modalities: vec!["text".into()],
            output_modalities: vec!["video".into()],
            ..ModelMetadata::default()
        };
        assert!(!t2v.accepts_video());
        assert!(t2v.produces_video());
        assert_eq!(t2v.litellm_mode(), "video_generation");
    }

    #[test]
    fn mtp_depths_skip_zero_offered_rows_and_filter_source_mtp_only() {
        let mut scraper = Scraper::default();
        let prom = "\
flare_accepted_draft_tokens_total 117
flare_verification_draft_tokens_total 200
flare_draft_request_rounds_total 100
flare_speculative_draft_tokens 3
flare_speculative_drafts_total{depth=\"1\",source=\"mtp\",outcome=\"offered\"} 100
flare_speculative_drafts_total{depth=\"1\",source=\"mtp\",outcome=\"accepted\"} 78
flare_speculative_drafts_total{depth=\"1\",source=\"ngram\",outcome=\"offered\"} 100
flare_speculative_drafts_total{depth=\"1\",source=\"ngram\",outcome=\"accepted\"} 10
flare_speculative_drafts_total{depth=\"2\",source=\"mtp\",outcome=\"offered\"} 100
flare_speculative_drafts_total{depth=\"2\",source=\"mtp\",outcome=\"accepted\"} 39
flare_speculative_drafts_total{depth=\"3\",source=\"mtp\",outcome=\"offered\"} 0
flare_speculative_drafts_total{depth=\"3\",source=\"mtp\",outcome=\"accepted\"} 0
flare_speculative_drafts_total{depth=\"4\",source=\"ngram\",outcome=\"offered\"} 50
flare_speculative_drafts_total{depth=\"4\",source=\"ngram\",outcome=\"accepted\"} 25
flare_speculative_drafts_total{depth=\"15\",source=\"mtp\",outcome=\"offered\"} 0
flare_speculative_drafts_total{depth=\"15\",source=\"mtp\",outcome=\"accepted\"} 0
";
        let detail = scraper
            .compute_detail("http://192.0.2.10:8000", ModelMetadata::default(), prom)
            .expect("detail");
        assert_eq!(detail.mtp_depths.len(), 2);
        assert_eq!(detail.mtp_depths[0].depth, 1);
        assert!((detail.mtp_depths[0].rate - 0.78).abs() < 1e-6);
        assert_eq!(detail.mtp_depths[1].depth, 2);
        assert!((detail.mtp_depths[1].rate - 0.39).abs() < 1e-6);
        assert!((detail.mtp_accept_rate.unwrap() - 0.585).abs() < 1e-6);
        assert!((detail.mean_toks_per_step.unwrap() - 2.17).abs() < 1e-6);

        // Legacy series without a `source` label remain supported.
        let mut legacy_scraper = Scraper::default();
        let legacy_prom = "\
flare_speculative_drafts_total{depth=\"1\",outcome=\"offered\"} 50
flare_speculative_drafts_total{depth=\"1\",outcome=\"accepted\"} 40
";
        let legacy = legacy_scraper
            .compute_detail(
                "http://192.0.2.10:8000",
                ModelMetadata::default(),
                legacy_prom,
            )
            .expect("legacy detail");
        assert_eq!(legacy.mtp_depths.len(), 1);
        assert!((legacy.mtp_depths[0].rate - 0.80).abs() < 1e-6);
    }

    #[test]
    fn parses_v080_encode_embeddings_and_rerank_capabilities_and_metrics() {
        let embed_json = r#"{
            "data": [{
                "id": "BAAI/bge-m3",
                "max_model_len": 8192,
                "flare": {
                    "embedding_dim": 1024
                }
            }]
        }"#;
        let embed = parse_models_json(embed_json);
        assert_eq!(embed.embedding_dim, Some(1024));
        assert_eq!(embed.score_dim, None);
        assert!(embed.serves_embeddings());
        assert!(!embed.serves_rerank());
        assert!(!embed.produces_text());
        assert_eq!(embed.litellm_mode(), "embedding");
        assert_eq!(embed.supported_endpoints(), vec!["/v1/embeddings"]);

        let rerank_json = r#"{
            "data": [{
                "id": "BAAI/bge-reranker-v2-m3",
                "max_model_len": 8192,
                "flare": {
                    "score_dim": 1
                }
            }]
        }"#;
        let rerank = parse_models_json(rerank_json);
        assert_eq!(rerank.score_dim, Some(1));
        assert!(rerank.serves_rerank());
        assert!(!rerank.serves_embeddings());
        assert!(!rerank.produces_text());
        assert_eq!(rerank.litellm_mode(), "rerank");
        assert_eq!(rerank.supported_endpoints(), vec!["/v1/rerank", "/rerank"]);

        let mut scraper = Scraper::default();
        let prom = "\
flare_http_requests_total{api=\"embeddings\"} 42
flare_http_requests_total{api=\"rerank\"} 7
flare_graph_launches_total{kind=\"encode\"} 49
";
        let detail = scraper
            .compute_detail("http://192.0.2.10:8000", embed, prom)
            .expect("detail");
        let enc = detail.encode.expect("encode detail");
        assert_eq!(enc.embeddings_total, 42);
        assert_eq!(enc.rerank_total, 7);
        assert_eq!(enc.encode_launches, 49);
    }

    #[tokio::test]
    async fn poll_serving_groups_runs_concurrently_and_resets_last_warn_on_launch_change() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::sync::Barrier;

        async fn spawn_mock_prom(
            barrier: Arc<Barrier>,
            model_id: &'static str,
        ) -> (String, tokio::task::JoinHandle<()>) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let first_models = Arc::new(AtomicBool::new(true));
            let handle = tokio::spawn(async move {
                loop {
                    let Ok((mut sock, _)) = listener.accept().await else {
                        break;
                    };
                    let barrier = barrier.clone();
                    let first_models = first_models.clone();
                    tokio::spawn(async move {
                        let mut buf = [0u8; 1024];
                        let n = sock.read(&mut buf).await.unwrap_or(0);
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let body = if req.starts_with("GET /v1/models ") {
                            if first_models.swap(false, Ordering::SeqCst) {
                                // Both sibling scrapers must arrive concurrently to pass the barrier.
                                let _ =
                                    tokio::time::timeout(Duration::from_secs(5), barrier.wait())
                                        .await;
                            }
                            format!(r#"{{"object":"list","data":[{{"id":"{model_id}"}}]}}"#)
                        } else {
                            "flare_active_requests 1\n".to_owned()
                        };
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = sock.write_all(resp.as_bytes()).await;
                    });
                }
            });
            (format!("http://{addr}"), handle)
        }

        let barrier = Arc::new(Barrier::new(2));
        let (url_a, srv_a) = spawn_mock_prom(barrier.clone(), "model-a").await;
        let (url_b, srv_b) = spawn_mock_prom(barrier, "model-b").await;
        // Closed port for a failing group to verify last_warn tracking and launch-change reset.
        let dead_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead_url = format!("http://{}", dead_listener.local_addr().unwrap());
        drop(dead_listener);

        let mk_group = |name: &str, id: &str, model: &str| crate::flare::SampleGroup {
            id: id.into(),
            name: name.into(),
            rank: 0,
            running: true,
            sleeping: false,
            sleep_level: None,
            exit: None,
            uptime_seconds: 10,
            metrics_at: Some(1_900_000_000_000),
            metrics: Some(crate::flare::Counters::default()),
            model: Some(model.into()),
        };
        let store = Arc::new(Store::new());
        store.ingest(&crate::flare::Sample {
            cluster: "sparks".into(),
            at: 1_900_000_000_000,
            nodes: vec![crate::flare::SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![
                    mk_group("grp-a", "a-1", "model-a"),
                    mk_group("grp-b", "b-1", "model-b"),
                    mk_group("grp-dead", "d-1", "model-dead"),
                ],
                agent: None,
            }],
        });

        let urls = HashMap::from([
            ("grp-a".into(), url_a),
            ("grp-b".into(), url_b),
            ("grp-dead".into(), dead_url),
        ]);
        let orbit_addrs = HashMap::new();
        let mut slots = HashMap::new();

        // Both grp-a and grp-b must reach the Barrier(2) concurrently; sequential execution would
        // time out at the barrier and fail the models fetch.
        let handles = dispatch_serving_group_polls(
            vec![
                ("grp-a".into(), "a-1".into()),
                ("grp-b".into(), "b-1".into()),
                ("grp-dead".into(), "d-1".into()),
            ],
            None,
            &urls,
            &orbit_addrs,
            &mut slots,
            &store,
        );
        for (_, h) in handles {
            h.await.unwrap();
        }

        let live = store.live();
        assert_eq!(live["groups"]["grp-a"]["detail"]["model"]["id"], "model-a");
        assert_eq!(live["groups"]["grp-b"]["detail"]["model"]["id"], "model-b");
        assert!(slots["grp-a"].state.lock().await.last_warn.is_none());
        assert!(slots["grp-b"].state.lock().await.last_warn.is_none());
        let first_warn = slots["grp-dead"]
            .state
            .lock()
            .await
            .last_warn
            .expect("dead group should record last_warn");
        assert_eq!(
            slots["grp-dead"].state.lock().await.last_error,
            Some(ScrapeError::ConnectOrTls)
        );

        // Backdate `last_warn` within the 60 s throttle window: polling the SAME launch must NOT
        // replace it, while a launch change resets `last_warn` immediately.
        let throttled_warn = first_warn
            .checked_sub(Duration::from_secs(5))
            .unwrap_or(first_warn);
        slots["grp-dead"].state.lock().await.last_warn = Some(throttled_warn);
        for (_, h) in dispatch_serving_group_polls(
            vec![("grp-dead".into(), "d-1".into())],
            None,
            &urls,
            &orbit_addrs,
            &mut slots,
            &store,
        ) {
            h.await.unwrap();
        }
        assert_eq!(
            slots["grp-dead"].state.lock().await.last_warn,
            Some(throttled_warn),
            "same launch within throttle window must retain existing last_warn"
        );

        for (_, h) in dispatch_serving_group_polls(
            vec![("grp-dead".into(), "d-2".into())],
            None,
            &urls,
            &orbit_addrs,
            &mut slots,
            &store,
        ) {
            h.await.unwrap();
        }
        let second_warn = slots["grp-dead"]
            .state
            .lock()
            .await
            .last_warn
            .expect("new launch failure should re-insert fresh last_warn");
        assert!(
            second_warn > throttled_warn,
            "expected last_warn to reset on launch change"
        );

        srv_a.abort();
        srv_b.abort();
    }

    #[tokio::test]
    async fn https_poll_with_orbit_addrs_preserves_hostname_for_tls_sni_and_cert_verification() {
        use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio_rustls::TlsAcceptor;

        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();

        async fn spawn_tls_prom(
            cert_dns_name: &str,
        ) -> (
            u16,
            Vec<u8>,
            Arc<std::sync::Mutex<Vec<String>>>,
            tokio::task::JoinHandle<()>,
        ) {
            let ck = rcgen::generate_simple_self_signed(vec![cert_dns_name.to_owned()])
                .expect("generate self-signed cert");
            let cert_der = ck.cert.der().to_vec();
            let key_der = ck.signing_key.serialize_der();
            #[allow(deprecated)]
            let server_cfg = rustls::ServerConfig::builder_with_provider(Arc::new(
                rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .expect("tls protocol versions")
            .with_no_client_auth()
            .with_single_cert(
                vec![CertificateDer::from(cert_der.clone())],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key_der)),
            )
            .expect("tls server config");
            let acceptor = TlsAcceptor::from(Arc::new(server_cfg));
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let seen_sni = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
            let seen_bg = seen_sni.clone();

            let handle = tokio::spawn(async move {
                loop {
                    let Ok((sock, _)) = listener.accept().await else {
                        break;
                    };
                    let acceptor = acceptor.clone();
                    let seen_bg = seen_bg.clone();
                    tokio::spawn(async move {
                        let Ok(mut tls) = acceptor.accept(sock).await else {
                            return;
                        };
                        if let Some(sni) = tls.get_ref().1.server_name() {
                            seen_bg.lock().unwrap().push(sni.to_owned());
                        }
                        let mut buf = [0u8; 2048];
                        let n = tls.read(&mut buf).await.unwrap_or(0);
                        let req = String::from_utf8_lossy(&buf[..n]);
                        let body = if req.starts_with("GET /v1/models ") {
                            r#"{"object":"list","data":[{"id":"tls-model"}]}"#
                        } else {
                            "flare_active_requests 2\n"
                        };
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = tls.write_all(resp.as_bytes()).await;
                        let _ = tls.shutdown().await;
                    });
                }
            });
            (port, cert_der, seen_sni, handle)
        }

        // 1. Certificate issued strictly for `spark-0.example.test` (not `127.0.0.1`).
        //    `orbit_addrs` maps `spark-0.example.test` -> `127.0.0.1`.
        //    Scrape must send SNI `spark-0.example.test`, pass X.509 verification, and succeed.
        let (port, cert_der, seen_sni, srv) = spawn_tls_prom("spark-0.example.test").await;
        let orbit_addrs = HashMap::from([("spark-0.example.test".into(), "127.0.0.1".into())]);
        let mut scraper = Scraper {
            test_ca_der: Some(cert_der),
            ..Scraper::default()
        };
        let url = format!("https://spark-0.example.test:{port}");
        let detail = scraper
            .poll_url_with_addrs(&url, &orbit_addrs)
            .await
            .expect("HTTPS scrape with matching hostname cert must succeed via orbit_addrs");
        assert_eq!(detail.model.id, "tls-model");
        assert_eq!(detail.url, url);
        let snis = seen_sni.lock().unwrap().clone();
        assert!(
            !snis.is_empty() && snis.iter().all(|s| s == "spark-0.example.test"),
            "expected TLS SNI to preserve spark-0.example.test, got {snis:?}"
        );
        srv.abort();

        // 2. Mismatched certificate hostname (`other-node.example.test`) must fail verification.
        let (bad_port, bad_cert_der, _bad_sni, bad_srv) =
            spawn_tls_prom("other-node.example.test").await;
        let mut bad_scraper = Scraper {
            test_ca_der: Some(bad_cert_der),
            ..Scraper::default()
        };
        let bad_url = format!("https://spark-0.example.test:{bad_port}");
        assert!(
            bad_scraper
                .poll_url_with_addrs(&bad_url, &orbit_addrs)
                .await
                .is_none(),
            "HTTPS scrape must reject a certificate issued for a different hostname"
        );
        bad_srv.abort();
    }

    #[test]
    fn classifies_asr_hybrid_audio_input_audio_diffusion_and_preview_images() {
        // Dedicated ASR (`audio->text`, e.g. Fun-ASR-Nano-2512).
        let asr = parse_models_json(
            r#"{
                "data": [{
                    "id": "Fun-ASR-Nano-2512",
                    "max_model_len": 4096,
                    "architecture": {
                        "modality": "audio->text",
                        "input_modalities": ["audio"],
                        "output_modalities": ["text"]
                    }
                }]
            }"#,
        );
        assert!(asr.accepts_audio());
        assert!(asr.is_dedicated_audio_transcription());
        assert!(!asr.serves_chat_text());
        assert!(asr.serves_audio_transcription());
        assert!(!asr.is_audio_diffusion());
        assert_eq!(asr.litellm_mode(), "audio_transcription");
        assert_eq!(
            asr.supported_endpoints(),
            vec!["/v1/audio/transcriptions", "/v1/audio/translations"]
        );

        // Hybrid multimodal (`text+image+audio->text`, e.g. Gemma 4 E2B): serves BOTH chat and ASR.
        let gemma = parse_models_json(
            r#"{
                "data": [{
                    "id": "Gemma-4-E2B",
                    "max_model_len": 131072,
                    "architecture": {
                        "modality": "text+image+audio->text",
                        "input_modalities": ["text", "image", "audio"],
                        "output_modalities": ["text"]
                    }
                }]
            }"#,
        );
        assert!(gemma.accepts_audio());
        assert!(gemma.accepts_image());
        assert!(!gemma.is_dedicated_audio_transcription());
        assert!(gemma.serves_chat_text());
        assert!(gemma.serves_audio_transcription());
        assert!(!gemma.is_audio_diffusion());
        assert_eq!(gemma.litellm_mode(), "chat");
        let gemma_eps = gemma.supported_endpoints();
        assert!(gemma_eps.contains(&"/v1/chat/completions"));
        assert!(gemma_eps.contains(&"/v1/audio/transcriptions"));
        assert!(gemma_eps.contains(&"/v1/audio/translations"));

        // Standalone zero-KV audio diffusion (`text->audio` with `steps`).
        let audio_diff = parse_models_json(
            r#"{
                "data": [{
                    "id": "ACE-Step-Audio",
                    "architecture": {
                        "modality": "text->audio",
                        "input_modalities": ["text"],
                        "output_modalities": ["audio"]
                    },
                    "flare": {
                        "steps": {"default": 20, "min": 4, "max": 50}
                    }
                }]
            }"#,
        );
        assert!(audio_diff.produces_audio_speech());
        assert!(audio_diff.is_audio_diffusion());
        assert!(!audio_diff.serves_chat_text());
        assert!(!audio_diff.serves_audio_transcription());
        assert_eq!(audio_diff.litellm_mode(), "audio_speech");

        // Autoregressive TTS (`text->audio` without `steps`) is NOT zero-KV audio diffusion.
        let tts = parse_models_json(
            r#"{
                "data": [{
                    "id": "Qwen3-TTS",
                    "architecture": {
                        "modality": "text->audio",
                        "input_modalities": ["text"],
                        "output_modalities": ["audio"]
                    }
                }]
            }"#,
        );
        assert!(tts.produces_audio_speech());
        assert!(!tts.is_audio_diffusion());

        // Image diffusion with `flare.preview_images`.
        let preview_img = parse_models_json(
            r#"{
                "data": [{
                    "id": "FLUX.2-klein",
                    "architecture": {
                        "modality": "text->image",
                        "input_modalities": ["text"],
                        "output_modalities": ["image"]
                    },
                    "flare": {
                        "preview_images": true,
                        "resolutions": ["1024x1024"]
                    }
                }]
            }"#,
        );
        assert_eq!(preview_img.preview_images, Some(true));

        // Legacy LLM without explicit modalities defaults to chat text.
        let legacy = parse_models_json(r#"{"data":[{"id":"Legacy-LLM"}]}"#);
        assert!(legacy.serves_chat_text());
        assert!(!legacy.accepts_audio());
        assert!(!legacy.is_dedicated_audio_transcription());
        assert!(!legacy.serves_audio_transcription());
        assert_eq!(legacy.preview_images, None);
    }

    #[test]
    fn parses_host_cache_lookup_and_reused_tokens_cumulative_live_reset_and_labeled() {
        let mut scraper = Scraper::default();
        let meta = ModelMetadata {
            id: "GLM-5.3-Flash".into(),
            ..ModelMetadata::default()
        };

        // 1. Pre-v0.8.1 Flare omitting host-cache lookup counters leaves rates as None.
        let old_prom = "\
flare_active_requests 1
flare_cache_lookup_tokens_total 1000
flare_cache_reused_tokens_total 500
";
        let d_old = scraper
            .compute_detail_with_dt("http://192.0.2.10:7777", meta.clone(), old_prom, None)
            .unwrap();
        let rm_old = d_old.request_metrics.as_ref().unwrap();
        assert_eq!(rm_old.host_cache_lookup_tokens_total, 0);
        assert_eq!(rm_old.host_cache_reused_tokens_total, 0);
        assert_eq!(rm_old.host_cache_token_hit_rate, None);
        assert_eq!(rm_old.host_cache_live_token_hit_rate, None);
        let serialized_old = serde_json::to_value(rm_old).unwrap();
        assert!(
            serialized_old
                .get("host_cache_lookup_tokens_total")
                .is_none()
        );

        // 2. First v0.8.1 tick: cumulative hit rate populated, live delta None.
        let mut v081 = Scraper::default();
        let tick1 = "\
flare_active_requests 2
flare_host_cache_lookup_tokens_total 4000
flare_host_cache_reused_tokens_total 1000
";
        let d1 = v081
            .compute_detail_with_dt("http://192.0.2.10:7777", meta.clone(), tick1, None)
            .unwrap();
        let rm1 = d1.request_metrics.as_ref().unwrap();
        assert_eq!(rm1.host_cache_lookup_tokens_total, 4000);
        assert_eq!(rm1.host_cache_reused_tokens_total, 1000);
        assert!((rm1.host_cache_token_hit_rate.unwrap() - 0.25).abs() < 1e-9);
        assert_eq!(rm1.host_cache_live_token_hit_rate, None);

        // 3. Second tick: delta lookup = 1000, delta reused = 750 -> 75% live hit rate.
        let tick2 = "\
flare_active_requests 2
flare_host_cache_lookup_tokens_total 5000
flare_host_cache_reused_tokens_total 1750
";
        let d2 = v081
            .compute_detail_with_dt("http://192.0.2.10:7777", meta.clone(), tick2, Some(1.0))
            .unwrap();
        let rm2 = d2.request_metrics.as_ref().unwrap();
        assert!((rm2.host_cache_token_hit_rate.unwrap() - 0.35).abs() < 1e-9);
        assert!((rm2.host_cache_live_token_hit_rate.unwrap() - 0.75).abs() < 1e-9);

        // 4. Zero delta (idle tick) -> live delta is None while cumulative stays valid.
        let d3 = v081
            .compute_detail_with_dt("http://192.0.2.10:7777", meta.clone(), tick2, Some(1.0))
            .unwrap();
        let rm3 = d3.request_metrics.as_ref().unwrap();
        assert!((rm3.host_cache_token_hit_rate.unwrap() - 0.35).abs() < 1e-9);
        assert_eq!(rm3.host_cache_live_token_hit_rate, None);

        // 5. Counter reset -> live delta is None (never negative/bogus), clamped to 0..=1.
        let tick4 = "\
flare_active_requests 1
flare_host_cache_lookup_tokens_total 200
flare_host_cache_reused_tokens_total 250
";
        let d4 = v081
            .compute_detail_with_dt("http://192.0.2.10:7777", meta.clone(), tick4, Some(1.0))
            .unwrap();
        let rm4 = d4.request_metrics.as_ref().unwrap();
        assert_eq!(rm4.host_cache_token_hit_rate, Some(1.0));
        assert_eq!(rm4.host_cache_live_token_hit_rate, None);

        // 6. Zero denominator -> both rates are None.
        let mut zero_scraper = Scraper::default();
        let zero_prom = "\
flare_active_requests 0
flare_host_cache_lookup_tokens_total 0
flare_host_cache_reused_tokens_total 0
";
        let dz = zero_scraper
            .compute_detail_with_dt("http://192.0.2.10:7777", meta.clone(), zero_prom, None)
            .unwrap();
        let rmz = dz.request_metrics.as_ref().unwrap();
        assert_eq!(rmz.host_cache_token_hit_rate, None);
        assert_eq!(rmz.host_cache_live_token_hit_rate, None);

        // 7. Labeled series sum cleanly across tiers for both cumulative and live delta.
        let mut lbl_scraper = Scraper::default();
        let lbl1 = "\
flare_active_requests 1
flare_host_cache_lookup_tokens_total{tier=\"memory\"} 600
flare_host_cache_lookup_tokens_total{tier=\"disk\"} 400
flare_host_cache_reused_tokens_total{tier=\"memory\"} 300
flare_host_cache_reused_tokens_total{tier=\"disk\"} 100
";
        let dl1 = lbl_scraper
            .compute_detail_with_dt("http://192.0.2.10:7777", meta.clone(), lbl1, None)
            .unwrap();
        let rml1 = dl1.request_metrics.as_ref().unwrap();
        assert_eq!(rml1.host_cache_lookup_tokens_total, 1000);
        assert_eq!(rml1.host_cache_reused_tokens_total, 400);
        assert!((rml1.host_cache_token_hit_rate.unwrap() - 0.40).abs() < 1e-9);

        let lbl2 = "\
flare_active_requests 1
flare_host_cache_lookup_tokens_total{tier=\"memory\"} 1100
flare_host_cache_lookup_tokens_total{tier=\"disk\"} 900
flare_host_cache_reused_tokens_total{tier=\"memory\"} 700
flare_host_cache_reused_tokens_total{tier=\"disk\"} 500
";
        let dl2 = lbl_scraper
            .compute_detail_with_dt("http://192.0.2.10:7777", meta, lbl2, Some(1.0))
            .unwrap();
        let rml2 = dl2.request_metrics.as_ref().unwrap();
        assert_eq!(rml2.host_cache_lookup_tokens_total, 2000);
        assert_eq!(rml2.host_cache_reused_tokens_total, 1200);
        assert!((rml2.host_cache_token_hit_rate.unwrap() - 0.60).abs() < 1e-9);
        assert!((rml2.host_cache_live_token_hit_rate.unwrap() - 0.80).abs() < 1e-9);
    }

    #[test]
    fn metric_counter_value_guards_overflow_and_non_finite_and_live_delta_handles_lazy_reused() {
        // 1. Negative, NaN, and Inf samples are ignored; all-invalid returns None.
        let mut sc = HashMap::new();
        sc.insert("neg".to_owned(), -5.0);
        sc.insert("nan".to_owned(), f64::NAN);
        sc.insert("inf".to_owned(), f64::INFINITY);
        sc.insert("mixed".to_owned(), f64::NAN);
        let mut lb: LabeledSeries = HashMap::new();
        lb.insert(
            "mixed".to_owned(),
            vec![
                (HashMap::from([("tier".into(), "a".into())]), -10.0),
                (HashMap::from([("tier".into(), "b".into())]), f64::INFINITY),
                (HashMap::from([("tier".into(), "c".into())]), 42.0),
            ],
        );
        assert_eq!(metric_counter_value(&sc, &lb, "neg"), None);
        assert_eq!(metric_counter_value(&sc, &lb, "nan"), None);
        assert_eq!(metric_counter_value(&sc, &lb, "inf"), None);
        assert_eq!(metric_counter_value(&sc, &lb, "mixed"), Some(42.0));

        // 2. f64 sum overflow (`1e308 + 1e308`) returns None instead of Some(Inf).
        lb.insert(
            "overflow".to_owned(),
            vec![
                (HashMap::from([("tier".into(), "a".into())]), 1e308),
                (HashMap::from([("tier".into(), "b".into())]), 1e308),
            ],
        );
        assert_eq!(metric_counter_value(&sc, &lb, "overflow"), None);

        // 3. Overflowing reused counter does NOT fabricate 0.0 for live delta.
        let mut prev_sc = HashMap::new();
        prev_sc.insert("flare_host_cache_lookup_tokens_total".to_owned(), 100.0);
        prev_sc.insert("flare_host_cache_reused_tokens_total".to_owned(), 10.0);
        let mut cur_sc = HashMap::new();
        cur_sc.insert("flare_host_cache_lookup_tokens_total".to_owned(), 200.0);
        let mut cur_lb: LabeledSeries = HashMap::new();
        cur_lb.insert(
            "flare_host_cache_reused_tokens_total".to_owned(),
            vec![
                (HashMap::from([("tier".into(), "a".into())]), 1e308),
                (HashMap::from([("tier".into(), "b".into())]), 1e308),
            ],
        );
        let rm_ov =
            extract_request_metrics(&cur_sc, &prev_sc, &cur_lb, &HashMap::new(), &HashMap::new())
                .expect("request metrics");
        assert_eq!(rm_ov.host_cache_live_token_hit_rate, None);

        // 4. Lazily-emitted `reused` counter (absent on tick 1, present on tick 2) computes the
        //    exact live hit rate delta for both host cache and prefix cache.
        let mut scraper = Scraper::default();
        let meta = ModelMetadata {
            id: "GLM-5.3-Flash".into(),
            ..ModelMetadata::default()
        };
        let tick1 = "\
flare_active_requests 1
flare_cache_lookup_tokens_total 500
flare_host_cache_lookup_tokens_total 1000
";
        let d1 = scraper
            .compute_detail_with_dt("http://192.0.2.10:7777", meta.clone(), tick1, None)
            .unwrap();
        let rm1 = d1.request_metrics.as_ref().unwrap();
        assert_eq!(rm1.prefix_cache_token_hit_rate, Some(0.0));
        assert_eq!(rm1.prefix_cache_live_token_hit_rate, None);
        assert_eq!(rm1.host_cache_token_hit_rate, Some(0.0));
        assert_eq!(rm1.host_cache_live_token_hit_rate, None);

        let tick2 = "\
flare_active_requests 1
flare_cache_lookup_tokens_total 1500
flare_cache_reused_tokens_total 600
flare_host_cache_lookup_tokens_total 2000
flare_host_cache_reused_tokens_total 400
";
        let d2 = scraper
            .compute_detail_with_dt("http://192.0.2.10:7777", meta, tick2, Some(1.0))
            .unwrap();
        let rm2 = d2.request_metrics.as_ref().unwrap();
        assert!((rm2.prefix_cache_token_hit_rate.unwrap() - 0.4).abs() < 1e-9);
        assert!((rm2.prefix_cache_live_token_hit_rate.unwrap() - 0.6).abs() < 1e-9);
        assert!((rm2.host_cache_token_hit_rate.unwrap() - 0.2).abs() < 1e-9);
        assert!((rm2.host_cache_live_token_hit_rate.unwrap() - 0.4).abs() < 1e-9);
    }

    #[tokio::test]
    async fn blackholed_group_does_not_stall_healthy_group_independent_polls() {
        use std::sync::atomic::AtomicUsize;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // Fast healthy group increments a counter on each `/metrics` request.
        let fast_hits = Arc::new(AtomicUsize::new(0));
        let fast_hits_srv = fast_hits.clone();
        let fast_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let fast_url = format!("http://{}", fast_listener.local_addr().unwrap());
        let fast_srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = fast_listener.accept().await else {
                    break;
                };
                let hits = fast_hits_srv.clone();
                tokio::spawn(async move {
                    let mut buf = [0u8; 512];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let body = if req.starts_with("GET /v1/models ") {
                        r#"{"object":"list","data":[{"id":"fast-model"}]}"#.to_owned()
                    } else {
                        let count = hits.fetch_add(1, Ordering::SeqCst) + 1;
                        format!("flare_active_requests {count}\n")
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        // Slow/blackholed group accepts TCP connections and holds them open without replying.
        let slow_accepts = Arc::new(AtomicUsize::new(0));
        let slow_accepts_srv = slow_accepts.clone();
        let slow_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let slow_url = format!("http://{}", slow_listener.local_addr().unwrap());
        let slow_srv = tokio::spawn(async move {
            loop {
                let Ok((sock, _)) = slow_listener.accept().await else {
                    break;
                };
                slow_accepts_srv.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_secs(10)).await;
                    drop(sock);
                });
            }
        });

        let mk_group = |name: &str, id: &str| crate::flare::SampleGroup {
            id: id.into(),
            name: name.into(),
            rank: 0,
            running: true,
            sleeping: false,
            sleep_level: None,
            exit: None,
            uptime_seconds: 10,
            metrics_at: Some(1_900_000_000_000),
            metrics: Some(crate::flare::Counters::default()),
            model: Some(format!("{name}-model")),
        };
        let store = Arc::new(Store::new());
        store.ingest(&crate::flare::Sample {
            cluster: "sparks".into(),
            at: 1_900_000_000_000,
            nodes: vec![crate::flare::SampleNode {
                name: "spark-0".into(),
                reachable: true,
                error: None,
                gpus: vec![],
                groups: vec![mk_group("grp-fast", "f-1"), mk_group("grp-slow", "s-1")],
                agent: None,
            }],
        });

        let urls = HashMap::from([("grp-fast".into(), fast_url), ("grp-slow".into(), slow_url)]);
        let orbit_addrs = HashMap::new();
        let mut slots = HashMap::new();
        let serving = vec![
            ("grp-fast".into(), "f-1".into()),
            ("grp-slow".into(), "s-1".into()),
        ];

        // Dispatch 3 ticks quickly: grp-fast completes all 3 without waiting on grp-slow,
        // while grp-slow stays guarded by `in_flight` and is only dispatched once.
        let mut slow_handles = Vec::new();
        for tick in 0..3 {
            let handles = dispatch_serving_group_polls(
                serving.clone(),
                None,
                &urls,
                &orbit_addrs,
                &mut slots,
                &store,
            );
            let mut spawned_fast = false;
            for (name, h) in handles {
                if name == "grp-fast" {
                    spawned_fast = true;
                    h.await.unwrap();
                } else {
                    slow_handles.push(h);
                }
            }
            assert!(
                spawned_fast,
                "healthy group must be polled on every tick (tick {tick})"
            );
        }
        assert_eq!(fast_hits.load(Ordering::SeqCst), 3);
        assert_eq!(
            slow_handles.len(),
            1,
            "blackholed slow group must skip overlapping ticks while in-flight"
        );

        for h in slow_handles {
            h.abort();
        }
        fast_srv.abort();
        slow_srv.abort();
    }

    #[test]
    fn compute_detail_preserves_prev_at_across_non_prometheus_responses() {
        let mut scraper = Scraper::default();
        let meta = ModelMetadata {
            id: "DeepSeek-V4".into(),
            ..ModelMetadata::default()
        };
        let prom_t1 = "\
flare_active_requests 1
flare_engram_disk_reads_total 10
flare_engram_disk_bytes_total 1000
";
        assert!(
            scraper
                .compute_detail("http://192.0.2.10:7777", meta.clone(), prom_t1)
                .is_some()
        );
        let first_prev_at = scraper.prev_at.expect("valid scrape sets prev_at");

        // Wait >50ms before the bogus HTML body and <30ms after it: if `prev_at` were wrongly
        // overwritten by the bogus body, `dt` for prom_t2 would fall below 50ms (0 B/s) or be
        // inflated ~4x; preserving `first_prev_at` computes the accurate rate over >=85ms.
        std::thread::sleep(Duration::from_millis(65));

        // Non-Prometheus 200 HTML body must return None and MUST NOT advance prev_at.
        assert!(
            scraper
                .compute_detail(
                    "http://192.0.2.10:7777",
                    meta.clone(),
                    "<html>restarting...</html>"
                )
                .is_none()
        );
        assert_eq!(
            scraper.prev_at,
            Some(first_prev_at),
            "rejected non-Prometheus body must not advance prev_at"
        );

        std::thread::sleep(Duration::from_millis(20));
        let prom_t2 = "\
flare_active_requests 1
flare_engram_disk_reads_total 20
flare_engram_disk_bytes_total 2000
";
        let detail = scraper
            .compute_detail("http://192.0.2.10:7777", meta, prom_t2)
            .expect("valid follow-up scrape succeeds");
        assert!(scraper.prev_at.unwrap() > first_prev_at);
        let bps = detail
            .engram
            .as_ref()
            .map(|e| e.disk_read_bps)
            .expect("engram rate should be computed over full elapsed dt");
        // Over >=85ms elapsed, 1000 bytes yields <= ~12_000 B/s (strictly > 0 and < 18_000 B/s).
        assert!(
            bps > 0.0 && bps < 18_000.0,
            "unexpected engram disk_read_bps: {bps}"
        );
    }

    #[tokio::test]
    async fn classified_scrape_errors_report_http_status_non_prometheus_and_body_too_large() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        async fn serve_once(response: Vec<u8>) -> (String, tokio::task::JoinHandle<()>) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let h = tokio::spawn(async move {
                // Handle both /v1/models and /metrics requests.
                for _ in 0..2 {
                    let Ok((mut sock, _)) = listener.accept().await else {
                        break;
                    };
                    let mut buf = [0u8; 512];
                    let _ = sock.read(&mut buf).await;
                    let _ = sock.write_all(&response).await;
                }
            });
            (format!("http://{addr}"), h)
        }

        // 1. HTTP 503 -> ScrapeError::HttpStatus(503)
        let (url_503, h503) =
            serve_once(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n".to_vec())
                .await;
        let mut s = Scraper::default();
        assert_eq!(
            s.poll_url_with_addrs_classified(&url_503, &HashMap::new())
                .await,
            Err(ScrapeError::HttpStatus(503))
        );
        h503.abort();

        // 2. 200 HTML -> ScrapeError::NonPrometheus
        let (url_html, hhtml) =
            serve_once(b"HTTP/1.1 200 OK\r\nContent-Length: 13\r\n\r\n<html></html>".to_vec())
                .await;
        let mut s2 = Scraper::default();
        assert_eq!(
            s2.poll_url_with_addrs_classified(&url_html, &HashMap::new())
                .await,
            Err(ScrapeError::NonPrometheus)
        );
        hhtml.abort();

        // 3. Oversized > 2 MiB body -> ScrapeError::BodyTooLarge
        let big_len = MAX_PROM_RESPONSE_BYTES + 1024;
        let mut big_resp =
            format!("HTTP/1.1 200 OK\r\nContent-Length: {big_len}\r\n\r\n").into_bytes();
        big_resp.resize(big_resp.len() + big_len, b'a');
        let (url_big, hbig) = serve_once(big_resp).await;
        let mut s3 = Scraper {
            last_models: Some(Instant::now()),
            ..Scraper::default()
        };
        assert_eq!(
            s3.poll_url_with_addrs_classified(&url_big, &HashMap::new())
                .await,
            Err(ScrapeError::BodyTooLarge)
        );
        hbig.abort();
    }

    #[test]
    fn parse_models_json_validates_nested_flare_dims_before_top_level_fallback() {
        // Nested `flare` has null / 0 / wrong-type values while top-level has valid positive ints.
        let payload = r#"{
            "object": "list",
            "data": [{
                "id": "embed-rerank-v1",
                "embedding_dim": 1024,
                "score_dim": 1,
                "max_concurrency": 16,
                "prefill_chunk_size": 2048,
                "flare": {
                    "embedding_dim": null,
                    "score_dim": 0,
                    "max_concurrency": "invalid",
                    "prefill_chunk_size": 0
                }
            }]
        }"#;
        let meta = parse_models_json(payload);
        assert_eq!(meta.embedding_dim, Some(1024));
        assert_eq!(meta.score_dim, Some(1));
        assert_eq!(meta.max_concurrency, Some(16));
        assert_eq!(meta.prefill_chunk_size, Some(2048));
        assert!(meta.serves_embeddings());
        assert!(meta.serves_rerank());

        // Valid positive nested `flare` values take precedence over top-level values.
        let nested_wins = r#"{
            "object": "list",
            "data": [{
                "id": "embed-v2",
                "embedding_dim": 512,
                "flare": { "embedding_dim": 2048 }
            }]
        }"#;
        assert_eq!(parse_models_json(nested_wins).embedding_dim, Some(2048));
    }

    #[tokio::test]
    async fn https_scraper_multi_addr_resolve_fails_over_past_dead_first_address() {
        use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio_rustls::TlsAcceptor;

        #[allow(deprecated)]
        let _ = rustls::crypto::ring::default_provider().install_default();

        let ck = rcgen::generate_simple_self_signed(vec!["spark-0.example.test".to_owned()])
            .expect("generate self-signed cert");
        let cert_der = ck.cert.der().to_vec();
        let key_der = ck.signing_key.serialize_der();
        #[allow(deprecated)]
        let server_cfg = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(cert_der.clone())],
            PrivateKeyDer::from(PrivatePkcs8KeyDer::from(key_der)),
        )
        .unwrap();
        let acceptor = TlsAcceptor::from(Arc::new(server_cfg));

        let dead_tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let dead_addr = dead_tcp.local_addr().unwrap();
        drop(dead_tcp);

        let live_tcp = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let live_addr = live_tcp.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            for _ in 0..4 {
                let Ok((tcp, _)) = live_tcp.accept().await else {
                    break;
                };
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    let Ok(mut tls) = acceptor.accept(tcp).await else {
                        return;
                    };
                    let mut buf = [0u8; 1024];
                    let n = tls.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let body = if req.starts_with("GET /v1/models ") {
                        r#"{"object":"list","data":[{"id":"multi-addr-model"}]}"#
                    } else {
                        "flare_active_requests 3\n"
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = tls.write_all(resp.as_bytes()).await;
                    let _ = tls.shutdown().await;
                });
            }
        });

        let orbit_addrs = HashMap::from([(
            "spark-0.example.test".into(),
            "orbit-multi.example.test".into(),
        )]);
        let mut scraper = Scraper {
            test_ca_der: Some(cert_der),
            test_resolved_addrs: Some(vec![dead_addr, live_addr]),
            ..Scraper::default()
        };
        let url = format!("https://spark-0.example.test:{}", live_addr.port());
        let detail = scraper
            .poll_url_with_addrs_classified(&url, &orbit_addrs)
            .await
            .expect("multi-address HTTPS scrape must fail over past dead address");
        assert_eq!(detail.model.id, "multi-addr-model");

        srv.abort();
    }
}
