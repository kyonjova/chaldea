# Auxiliary AI Services on DGX Spark (GB10)

This guide documents **GPU-accelerated auxiliary AI services** designed to run
on DGX Spark nodes alongside HyperFlare Orbit, why HyperFlare itself does not
serve most of these modalities, and how Chaldea's multi-node `[[service]]`
registry manages them.

> **Scope note:** This guide focuses on GPU-accelerated AI services that
> genuinely benefit from an ARM64 + GB10 Blackwell GPU and 128 GiB unified
> memory. Keep always-on CPU-bound web UIs, API routers, search engines, and
> databases off the Sparks so unified memory stays available for model weights
> and KV cache. For non-HTTP on-demand operator daemons managed via TCP
> readiness probes (such as headless Orca Server), see
> [docs/orca-server.md](orca-server.md).

---

## 1. Which Modalities HyperFlare Serves vs. Auxiliary Services

HyperFlare (`NVIDIA/hyperflare-inference`) focuses on high-throughput
**autoregressive LLM, diffusion, and omni-modal serving** (Rust/Helios +
PyTorch/Ignition CUDA-graph compiler) for NVIDIA SM103/SM120/SM121 GPUs:

- **Diffusion, Video & Omni Models:** Upstream HyperFlare serves FLARE
  diffusion, video, and omni cores (`text->image`, `image+text->image` via
  `/v1/images/generations` and `/v1/images/edits`, `text->video` and
  `image+text->video` via async `/v1/videos*`, and omni generation). Chaldea's
  `:7979` OpenAI router forwards those routes (including sticky `/v1/videos*`
  job routing and HTTP `Range` content streaming) and synthesizes
  LiteLLM-compatible `/v1/model/info` capability metadata from rank-0
  `/v1/models`. Keep ComfyUI as an auxiliary service when you need custom
  node graphs, ControlNet/LoRA pipelines, or raw `.safetensors` checkpoints
  without a FLARE recipe.
- **Audio Speech & Voice Cloning:** Upstream HyperFlare serves autoregressive
  TTS cores through `POST /v1/audio/speech` (chunked WAV/PCM/FLAC or
  `stream_format: "sse"`) and reference-voice upload/list/delete at
  `/v1/audio/voices` (`--audio-voices-dir`). Chaldea's `:7979` router forwards
  those routes, auto-routes the sole audio-speech model, and preserves the
  audio streaming headers and multipart voice uploads.
- **Embeddings & Cross-Encoder Rerankers:** HyperFlare does **not** serve
  `/v1/embeddings` or `/v1/rerank` (references to "embeddings" in HyperFlare
  code are *Engram/PLE* lookup tables inside Qwen/DeepSeek LLMs). Run dedicated
  embedding/rerank containers via `[[service]]`.
  - *Decoder-only* embedders/rerankers (e.g. Qwen3-Embedding) could be added in
    a fork with medium effort (~1–2 weeks: hidden-state pooling readout without
    an LM head).
  - *Bidirectional encoder* models (BGE-M3, EmbeddingGemma, Nemotron-3.5
    Embed/Rerank) require non-causal attention kernels, pooling/scoring heads,
    and a KV-less execution path (~3–5 weeks), fighting Helios's autoregressive
    KV-cache scheduler.
- **What HyperFlare *does* include natively:** `POST /v1/decisions` and
  `POST /v1/systemone`—single-pass calibrated token-probability scoring over
  your already-loaded LLM (`predicate`/`noul`, `choice`, `score`), ideal for
  routing, classification, safety checks, and LLM-based reranking with zero
  extra VRAM.

---

## 2. Spark-Appropriate Auxiliary AI Services

| Modality | Recommended Self-Hosted Servers (ARM64 + GB10) | Typical Footprint | Health / Control Endpoints |
|---|---|---|---|
| **Image, Video & Audio/Music Gen (Custom Graphs)** | **ComfyUI** (Flux, SDXL, Wan, LTX-Video, ACE-Step, Stable Audio, ControlNet/LoRA/3D nodes — complement to native HyperFlare `/v1/images*` & `/v1/videos*`) — unloads weights cleanly when idle | 8–40 GiB (active), <1 GiB idle | `/system_stats`, `/queue` (busy-aware stop refusal) |
| **Text Embeddings & Reranking (Lightweight)** | **Hugging Face TEI** (`text-embeddings-inference`, Rust, `linux/arm64` CUDA) · **Infinity** · **`llama.cpp` `llama-server --embedding/--reranking`** (BGE-M3, Qwen3-Embedding, EmbeddingGemma, Nomic, Jina-Reranker) | 0.5–3 GiB | `/health`, `/v1/models`, `/v1/embeddings`, `/rerank` |
| **Multimodal NVFP4 Embeddings & Reranking** | **vLLM pooling microservice (`--runner pooling`)** — currently the **only** officially supported engine for `nvidia/Nemotron-3.5-Embed-8B-NVFP4` and `nvidia/Nemotron-3.5-Rerank-8B-NVFP4` (see §3 below) | 6–10 GiB (capped via `--gpu-memory-utilization`) | `/health`, `/v1/models`, `/v1/embeddings`, `/v1/rerank`, `/score` |
| **Speech-to-Text (STT) & Diarization** | **Speaches** (formerly `faster-whisper-server`, OpenAI `/v1/audio/transcriptions`) · **`whisper.cpp` server** · **WhisperX + pyannote** (word timestamps & speaker diarization) | 1–4 GiB | `/health`, `/v1/models` |
| **Text-to-Speech (TTS)** | **Kokoro-FastAPI** (sub-100 ms streaming, OpenAI `/v1/audio/speech`) · **Speaches** (unified STT + Kokoro/Piper TTS in one container) · **Chatterbox / F5-TTS / Orpheus** (voice cloning & expressive speech) | 0.5–4 GiB | `/health`, `/v1/audio/voices` |
| **OCR & Document Layout Parsing** | **Docling Serve** (GPU layout + table extraction + OCR) · **MinerU** · **PaddleOCR** | 2–6 GiB | `/health`, `/v1/models` |
| **Real-Time Full-Duplex Voice** | **Moshi / Kyutai** or **Pipecat / LiveKit** GPU worker (Silero VAD + local STT + Flare LLM + Kokoro TTS) | 4–16 GiB | `/health` |
| **Computer Vision / Segmentation / Grounding** | **SAM 2/3**, **GroundingDINO**, **Florence-2**, **Ultralytics YOLO** (image grounding, segmentation, or NVR/Frigate GPU inference) | 1–6 GiB | `/health` |
| **3D Asset Generation** | **TRELLIS**, **Hunyuan3D-2**, **TripoSG** (standalone FastAPI server or via ComfyUI custom nodes) | 8–20 GiB | `/health` (or ComfyUI `/queue`) |

> **Deployment tip for GB10 (ARM64):** Prefer official `linux/arm64` CUDA
> containers or native Rust/C++ binaries (`TEI`, `llama-server`, `whisper.cpp`)
> to avoid fragile aarch64 `torchaudio`/`torchcodec` wheel builds.

---

## 3. Running `nvidia/Nemotron-3.5-Embed-8B-NVFP4` & `Nemotron-3.5-Rerank-8B-NVFP4`

Released November 30, 2026, both models combine a **Pixtral vision encoder**
with a **bidirectional Ministral-3 8B language tower** (8.38B params; mean
pooling + L2 norm for Embed, linear relevance head for Rerank), quantized to
Blackwell **NVFP4 (`compressed-tensors`)** on both vision and LM linear layers.

- **Why TEI / Infinity / `llama.cpp` cannot run them yet:** Neither HF TEI,
  Infinity, nor `llama.cpp` currently implements `compressed-tensors` Blackwell
  NVFP4 kernels combined with the Pixtral + bidirectional Ministral-3 multimodal
  pooling architecture.
- **Officially supported engine today — vLLM (pooling runner only):**
  - NVIDIA's model cards explicitly specify **`vllm==0.34.0`** (or newer) with
    **`transformers>=5.17.0`** (`5.19.0` tested) and `runner="pooling"`.
  - vLLM auto-detects `compressed-tensors` NVFP4 (`--dtype bfloat16` only sets
    unquantized ops; weights stay packed in NVFP4).
  - Running vLLM strictly as a **capped pooling container** on one Spark (e.g.,
    `--runner pooling --gpu-memory-utilization 0.15 --max-model-len 32768`)
    keeps memory around ~6–10 GiB while unlocking full Blackwell FP4 throughput
    for multimodal text + document-page image RAG (charts, tables, infographics).
  - If you prefer plain PyTorch / Sentence-Transformers without vLLM, NVIDIA
    also publishes the unquantized `nvidia/Nemotron-3.5-Embed-8B-BF16` and
    `nvidia/Nemotron-3.5-Rerank-8B-BF16` checkpoints (~16–18 GiB each), as well
    as 1B NVFP4/BF16 variants (`Nemotron-3.5-Rerank-1B-NVFP4`, etc.).

---

## 4. How Chaldea Integrates Auxiliary Services (`[[service]]`)

Because every Spark node is reachable over the management LAN and SSH, Chaldea
manages any combination of the services above through a single extensible
`[[service]]` registry in `uplink.toml`:

- **Three probe kinds cover everything:**
  - `kind = "comfy"` — polls `/system_stats` and `/queue` (busy-job protection
    before stopping).
  - `kind = "http"` — polls a configurable `health_path` (`/health` or
    `/v1/models`), reports `ready` / `starting` / `stopped` + latency + loaded
    model IDs, and tags each service with a `category` (`media`, `embeddings`,
    `rerank`, `stt`, `tts`, `ocr`, `vision`, `voice`, `dev`, `other`).
  - `kind = "tcp"` — probes a `tcp://<host>:<port>` endpoint via a bounded
    zero-byte TCP connect (never advertised on the `:7979` OpenAI router), ideal
    for non-HTTP RPC daemons such as on-demand headless `orca-server` (see
    [docs/orca-server.md](orca-server.md)).
- **Per-service Quiet Hours opt-out (`stop_on_quiet_hours`):** Defaults to
  `true`; set `stop_on_quiet_hours = false` to exempt an individual service from
  scheduled Quiet Hours unloads while keeping full stop coverage for UPS battery
  outages, Down Fleet, and maintenance idle gates.
- **Node-aware placement & KV warnings:** Each service declares its `node`
  (e.g. `spark-0` or `spark-3`). Start/stop/log-tail run locally on the
  controller or over SSH on peer Sparks, while HTTP/TCP polling goes straight
  over LAN. Launching a Flare model only warns about co-located services sharing
  the exact same Spark(s).
