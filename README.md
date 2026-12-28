<p align="center">
  <img src="docs/images/chaldea.jpg" alt="Chaldea — Astronomical Observatory on a Snowy Mountain" width="100%" />
</p>

# Chaldea

An ultra-lightweight operator console for **NVIDIA HyperFlare Orbit** clusters
(2–4+ DGX Spark GB10 nodes or multi-GPU workstations): monitor every node, GPU,
RDMA fabric link, and serving engine in real time; launch, switch, and hotswap
LLM, diffusion, omni, and video models with fabric-topology awareness; build
single- and multi-node FLARE cores with managed Ignition; manage auxiliary HTTP,
ComfyUI, and on-demand TCP services; schedule off-hours quiet windows; protect
the fleet on UPS battery events; and keep every node updated safely.

- **`uplink/` (`chaldea` binary)** — Single Rust 2024 binary (**12.2 MiB**
  stripped / **5.1 MiB** `.gz -6`; single-run measured **10.9 MiB VmRSS** idle /
  **11.7 MiB VmRSS** with 2 SSE clients and **1.2–1.5 MiB private heap** on
  `x86_64` with the 2-node fixture, estimated ~**20–28 MiB** on a 4-Spark ring
  with 1-hour history — unmeasured on Spark hardware — leaving >99.97% of
  unified memory free for KV cache; zero SQLite dependencies) +
  **`chaldea top`** Corona-inspired terminal cockpit (4-Spark ultra-compact
  layout, `[v]` multi-node services modal, `[d]` graceful drain, `[VIDEO]` /
  `[DIFFUSION]` / `[OMNI]` telemetry, UPS wall-power header pill, `!RDMA DOWN`,
  `!RDMA ERR/RETX`, and `OOM (137)` alerts).
- **`gateway/` (`chaldea-gateway` binary)** — Standalone Rust inference gateway
  on `:3001` backed by bundled SQLite (`rusqlite`): per-client virtual API keys
  (`sk-chaldea-vk_…`) isolated from Uplink's `:7979` key, zero-buffering
  HTTP/SSE (`/v1/*`, `/tokenize`, `/models*`, `/model/info`) and HTTP/2 (`h2c`)
  gRPC `ContinuationService` pass-through, live per-turn KV prefix-reuse
  accounting, `CHALDEA_GATEWAY_MODEL_PREFIX` rewriting, hourly usage rollups,
  cursor-paginated request logs, optional `:3001/metrics` Prometheus endpoint,
  and online WAL-safe `chaldea-gateway backup`.
- **`crates/chaldea-prism/`** — Pure protocol library (`http` and `serde` only,
  with `serde_json` as a dev-dependency; zero async runtime or database
  dependencies) shared by `uplink/` and `gateway/` for header classification,
  proto3 wire inspection, gRPC framing, and multipart model rewriting.
- **`aurora/`** — Responsive desktop & mobile web dashboard (**2.3 MiB**
  production `adapter-node` bundle stripped of source maps / **4.6 MiB** with
  source maps; SvelteKit + Tailwind CSS v4 + uPlot, multi-arch `linux/arm64` +
  `linux/amd64` Docker Compose & GHCR ready) backed by Uplink's HTTP & SSE API
  and supervising `chaldea-gateway` on `:3001` (graceful standby until
  `UPLINK_INFERENCE_URL` is configured). Includes first-run single-admin auth,
  `/gateway` virtual-key/usage/request-log management, dry-run confirmation
  previews, stacked parallel Ignition build cards, Down Fleet bar, and optional
  server-side NUT UPS power controls. Covered by unit, mock-contract,
  supervision, and Playwright browser smoke suites (`pnpm --dir aurora test`).

---

## Highlights

- **Zero-patch upstream HyperFlare compatibility:** By default
  (`orbit_backend = "auto"`), Uplink tries `flare orbit ... --json` first and
  automatically falls back to HyperFlare's native encrypted Orbit wire protocol
  (v7/v6) using `~/.config/flare/orbit.toml` and `controller.key` against stock
  upstream `NVIDIA/hyperflare-inference` (set `orbit_backend = "wire"` on stock
  upstream to skip the per-query failed CLI subprocess attempt). Never edits `orbit.toml` directly (`--persistent` and
  `flare orbit rm` delegate ownership to Flare).
- **Deep Inference, RDMA & Prometheus Telemetry:** Direct rank-0 `/v1/models`
  and Prometheus `/metrics` scraping (step latency, per-depth MTP acceptance,
  CUDA graphs, prefix cache, dynamically detected **Engram/PLE** & **lossless
  KV codec** metrics, plus **HyperFlare v0.7.7 request histograms & pressure
  counters** for queue/prefill/decode/inference/E2E latency, TTFT/TPOT/ITL,
  token sizes, preemptions, prefix-cache token hit rates, parked requests, and
  per-reason admission rejections), local `/proc` + `hwmon` + runtime `dlopen`
  NVML, ConnectX-7 RDMA throughput + link state/speed + **hardware error & RoCE
  congestion counters** with rolling 5-minute delta tracking, multiplexed SSH
  peer-node telemetry, and an authenticated **`GET /api/metrics/prometheus`**
  (`chaldea_cluster_*` and `chaldea_flare_*`) exporter ready for Prometheus &
  Grafana.
- **Topology-Aware Multi-Model Placement (`[topology]`):** Computes physically
  valid free slices for `ring`, `chain`, and `switched` fabrics across any
  number of Sparks—automatically selecting direct TP2 pairs, `--roce-chain` for
  open sub-arcs (e.g. TP3 on a 4-Spark ring), and `--roce-ring` for full rings,
  plus `<rank0>:` zero-upload path prefixing for shared `/mnt/models` mounts.
- **Multi-Node Auxiliary Services (`[[service]]`):** Manages ComfyUI, GPU
  microservices (vLLM pooling for NVFP4 embeddings/reranking, TEI, Speaches
  STT/TTS, Docling OCR, etc.), and non-HTTP on-demand TCP daemons (`kind = "tcp"`,
  e.g. headless [Orca Server](docs/orca-server.md)) across any Spark via
  `docker`, `systemd`, `command`, or `monitor` drivers with live SSE logs,
  node-scoped KV warnings, and per-service `stop_on_quiet_hours` opt-out.
- **Catalog, Managed Ignition Core Builder & Two-Tier Storage:** Static safe
  parser for `hyperflare-recipes` + `hyperflare-diffusion-recipes` + community
  forks (`main` vs fork diff badges); **Ignition model validator, VRAM/TP fit
  estimator, and managed single-node, multi-node (`TP > 1`), and parallel
  stacked core builder** (`POST /api/catalog/ignition/*` — runs concurrent
  disjoint-node builds like `2× TP2` or `4× TP1` on idle Sparks with live
  per-rank SSE logs and cross-subsystem exclusivity); HF FLARE core link
  inspector with README run-flag extraction & pre-download reports; two-tier
  storage (`models_dir` cold NFS for Ignition vs local NVMe `cores_dir` and
  per-Spark Orbit caches via `POST /api/cores/push`); unified
  `GET /api/catalog/inventory` with **fast content-addressed core
  fingerprinting**; **`dry_run: true` previews** on all destructive storage
  endpoints (`models/delete`, `cores/relocate`, `cores/remove`, `cores/gc`) +
  Aurora confirmation previews; allowlisted `hf download` / `flare download` /
  `flare orbit push` with SSE progress; and official `flare models list|remove|gc`
  cleanup.
- **Safe Fleet Maintenance, HyperFlare Updates, Backup & Observability:**
  Parallel peer (`N..1`) then controller (`0`) OS/firmware updates (`apt` +
  `fwupdmgr`) streaming per-node SSE logs and pausing at an explicit
  post-upgrade gate with **post-reboot `boot_id` readiness verification** and
  **durable `0600` job state** across restarts; **two-stage atomic Fleet
  HyperFlare Updates** (`[flare_update]` — pins one commit SHA, builds `flare` +
  `selene` + `hyperflare-recipes`/`heliopause`/`ignition` in parallel across all
  Sparks, installs `flare-agent` only when all builds pass, tracks built-SHA
  parity against upstream `main` with 1-click Aurora presets); decoupled
  standalone or post-upgrade fleet/node **Reboot** and **Shutdown** (peers-first,
  controller-last); offline mode-`0600` **`chaldea backup`** & validated
  **`chaldea restore`** (SHA-256 manifest verification + automatic `.bak`
  snapshots); scoped & expiring API keys (`read < control < admin`); structured
  `tracing` logs + `/api/self-metrics`; comment-preserving `chaldea init` with
  selectable optional feature groups and pre-existing config visibility in
  `init` / `doctor --fix`; `chaldea doctor` (including `--test-notify`); native
  `tokio-rustls` TLS (`chaldea tls init`); `astrolabe` benchmarks with
  configurable `[astrolabe].output_dir`, sandboxed artifact downloads
  (`/api/benchmark/artifacts/{name}`), and optional per-request `timings`
  parsing; env-backed `ntfy` alerts; dismissible/auto-expiring Aurora banners
  with 24-hour / auto-clearing `last_crash` lifecycle
  (`POST /api/groups/crash/dismiss`); and live categorized audit trail
  (`GET /api/audit/stream`).
- **Scheduled Quiet Hours (`[quiet_hours]`) & Down Fleet (`POST /api/fleet/down`):**
  Runtime-only off-hours unload of running Flare groups and controllable
  services (honoring per-service `stop_on_quiet_hours`, plus optional
  page-cache drop) on user-selected days/hours to reclaim unified RAM and
  reduce idle draw — never deleting model weights or cores on disk, deferring
  while active inference runs, with optional auto-resume (`last_running` or
  `saved_groups`) and one-click Aurora snooze/run-now/Down Fleet controls.
- **NUT UPS Battery Protection & Remote Wake (`[ups]`, Aurora Power):**
  Read-only NUT `upsd` monitoring on Uplink (treats `ERR DATA-STALE` as inert;
  debounces brief flickers → immediately unloads inference & all stoppable
  services → triggers graceful fleet shutdown on timer, `LB`, `FSD`, or
  `low_battery_pct` → configurable `stay_idle` / `resume_last` on restore),
  paired with Aurora server-side **Wake Fleet** and **Graceful Power-Cycle**
  (using `POST /api/fleet/down` before non-forced shutdown + CyberPower
  `shutdown.return` with Spark BIOS *Restore on AC Power Loss*) strictly behind
  Aurora auth.
- **Helios GPU Sleep & Wake (`flare orbit sleep/wake`):**
  Control-scoped `/api/groups/{name}/sleep` (Auto/1/2 level; Auto selects level 2
  on GB10 unified memory) and `/wake` operations on Uplink, plus Command Builder
  `--sleep-on-idle`, `--sleep-on-idle-level`, and `--wake-on-request` flags.
  Aurora Overview/Models and `chaldea top` show `SLEEPING`/level state; Helios
  releases VMM physical backing and reloads local core files on wake without
  CUDA graph recapture. Optional `[openai.hotswap].idle_unload_action = "sleep"`
  puts idle groups to sleep instead of stopping them, waking via either Helios
  `--wake-on-request` or opt-in Uplink-managed
  `[openai.hotswap].wake_sleeping_groups = true` (single-flight
  `flare orbit wake` with caller coalescing).
- **Orbit Fabric Diagnostics, v0.7.5/v0.7.7 Metrics, Command Builder & Native Diffusers Ignition:**
  `chaldea doctor --fabric [MODE]` and the opt-in doctor API run read-only
  `flare orbit discover` / `flare orbit check` (ring or chain, proxy,
  switch-only; never `--write`). Aurora Overview and `chaldea top` show Flare's
  KV-page, `process_*`, and v0.7.7 request-histogram/pressure metrics; the
  Command Builder supports structured repeatable `--core-parameter NAME=VALUE`
  entries; and Ignition validation matches native Diffusers `model_index.json`
  checkpoint classes against recipe architectures and verifies per-request
  `timings` pass-through on the OpenAI router.
- **Validated Settings Surface & Safe Apply/Restart:** Admin-scoped
  `GET/POST /api/settings` and Aurora **System → Settings** edit a grouped
  whitelist of `uplink.toml` keys (OpenAI router/hotswap including
  `wake_sleeping_groups`, webhook `[[gateway_hook]]` entries while preserving
  config-file-only command hooks and env selectors, notifications with
  write-only secrets and draft/saved/runtime `POST /api/settings/notify/test`,
  `[astrolabe]` `output_dir`/`timeout_seconds`, catalog paths and recipe/core
  sources, SSH telemetry, Quiet Hours, UPS, retention) with type/range
  validation, atomic `0600` writes plus `.bak`, redacted responses, audit
  entries naming only changed keys, and **Save & Restart Uplink**
  (`POST /api/system/restart` with busy-workload gating and automatic
  `/api/health` `instance_id` reconnect polling).
- **Standalone Inference Gateway & Virtual Keys (`gateway/`, Aurora `/gateway`):**
  Optional `chaldea-gateway` listener on `:3001` supervised by Aurora with
  per-client SQLite-backed virtual API keys (`sk-chaldea-vk_…`), live hourly
  token and KV prefix-reuse analytics across OpenAI, Anthropic, Responses,
  media, and gRPC `ContinuationService` traffic, filterable cursor-paginated
  request logs, optional `CHALDEA_GATEWAY_MODEL_PREFIX` rewriting, internal
  `:3001/metrics` Prometheus scraping, and WAL-safe online
  `chaldea-gateway backup` snapshots.
- **Unified OpenAI Router, On-Demand Hotswap, Video Generation & Gateway Sync (`[openai]`, `[[gateway_hook]]`):**
  Optional dedicated inference listener (`:7979`) serving `GET /v1/models`,
  `GET /v1/model/info`, root-level `POST /tokenize` prompt counting,
  zero-buffering streaming LLM completions, **stateful HTTP `/v1/responses`**
  (`previous_response_id` replica pinning, model-less chaining, buffered/SSE
  ID capture, and `GET`/`DELETE /v1/responses/{id}`) with verbatim
  `Cache-Control: no-store` pass-through, diffusion/omni
  `/v1/images/{generations,edits}`, streaming **HyperFlare TTS & voice cloning**
  (`/v1/audio/speech` and multi-model `/v1/audio/voices*` routing via `?model=`,
  `X-Chaldea-Model`, or multipart `model`, with `--audio-voices-dir` in the
  Command Builder), and async **HyperFlare video generation**
  (`/v1/videos*` with sticky job routing, multipart I2V, HTTP `Range` video
  streaming, and active-job idle protection) across active rank-0 replicas
  (`TP2+TP2`, `4×TP1`) with load balancing and failover; `[openai].active_model_alias`
  for routing background clients strictly to the currently hot model without waking
  dormant models; opt-in on-demand dormant model **hotswap** (`include_saved_groups`
  / `exclude_groups`, caller provenance tracing, persisted `group-models.json`
  registry, `min_dwell_seconds`, `idle_return_group`, optional `max_loaded_groups`
  LRU eviction), opt-in **wake-before-routing** (`wake_sleeping_groups`), and
  **standalone per-group idle auto-unload** (`idle_unload_minutes`); plus
  debounced outbound webhook/command hooks (with `[gateway_hook.header_envs]`
  loaded from `uplink.env`) to keep external gateways (Bifrost, DSH, LiteLLM,
  etc.) synchronized.

---

## 60-Second Quick Start

Run on your **Orbit controller** host (the machine that holds `~/.config/flare/orbit.toml`):

```sh
# 1. Build the release binary
cargo build --release -p chaldea-uplink
install -Dm755 target/release/chaldea ~/.local/bin/chaldea

# 2. Run the interactive setup wizard (writes uplink.toml, API key, optional TLS & systemd)
chaldea init

# 3. Verify Flare, Orbit, SSH peers, RDMA links, TLS, and storage
chaldea doctor

# 4. Start Uplink (or enable the systemd user service installed by `chaldea init`)
chaldea uplink --detach

# 5. Open the interactive terminal cockpit (auto-uses ~/.config/chaldea/top.key + tls/ca.pem)
chaldea top
```

To try `chaldea top` without a cluster, run `chaldea top --demo`.

### Measured Footprint

*Single-run measurements on `x86_64` Linux, `[profile.release]` (`opt-level = "s"`, `lto = "thin"`, `codegen-units = 1`, `strip = "symbols"`, `panic = "unwind"`), `FAKE_FLARE_STATE` 2-node fixture.*

| Metric | Value | Conditions |
|---|---|---|
| `chaldea` binary (stripped / `.gz -6`) | 12.2 MiB / 5.1 MiB | Measured `12,781,184 B` / `5,368,360 B` on `x86_64` Linux |
| Uplink daemon RSS — idle (`VmRSS` / `RssAnon`) | 10.9 MiB / 1.2 MiB (4 threads) | Measured single run (`11,168 kB` / `1,220 kB`), 0 SSE clients |
| Uplink daemon RSS — active (`VmRSS` / `RssAnon`) | 11.7 MiB / 1.5 MiB (5 threads) | Measured single run (`11,936 kB` / `1,540 kB`), 2 SSE subscribers + 2 Hz API polling |
| Uplink daemon RSS — 4-Spark GB10 ring, 1 h history | ~20–28 MiB steady-state RSS | Estimated from 1 h ring capacity + `RssFile` (**unmeasured on Spark hardware**) |
| Aurora production bundle (`aurora/build`) | 2.3 MiB stripped / 4.6 MiB with `.map` | Measured `pnpm --dir aurora build` (`2,444,957 B` Docker image / `4,872,016 B` total) |
| Automated test suites (`crates/chaldea-prism`, `gateway`, `uplink`, `aurora`) | Rust workspace + Aurora Node & Playwright suites | Verify with `cargo test --workspace --locked`, `pnpm --dir aurora test`, and `pnpm --dir aurora test:e2e` |

### Hardware Verification Status

Features validated live on a physical 4-node DGX Spark GB10 ring: core Uplink
control/topology, TLS, 4-node NVML/SSH/RDMA telemetry, passwordless cache purge,
TP4 launch plus live Engram/MTP Prometheus + ping + busy-stop/graceful-drain
guards, unified `:7979` OpenAI router + on-demand hotswap/idle auto-unload /
gateway hook, ComfyUI auxiliary service lifecycle, `astrolabe` `0.1.6` `smoke` +
`speed-bench`, `/api/tools?check_updates=1`, HTTPS `/api/services`, memory-aware
`/api/catalog/cores/inspect`, `chaldea doctor --fix`, and the `chaldea top`
terminal cockpit.

Unit/integration-tested features still awaiting a live hardware run:
**Ignition Core Builder** (single-node, multi-node `TP > 1`, and stacked
parallel `IgnitionPool` slots), the HyperFlare **`/v1/videos` streaming proxy**
(async creation, `Range` content streaming, sticky rank-0 routing), and the
HyperFlare **`/v1/audio/*` TTS and voice-cloning proxy**. These paths have
automated test coverage but have not yet been exercised end to end on physical
hardware. The Helios GPU sleep/wake controls and server-side sleep flags are in
the same automated-test-only state pending the Spark hardware pass.
The Orbit fabric diagnostics, v0.7.5/v0.7.7 metrics, stateful `/v1/responses`
chaining, `--core-parameter` Command Builder, multi-model TTS voice routing,
Uplink-managed wake-before-routing, native Diffusers Ignition probing, and the
validated settings/restart surface have automated coverage; the physical-Spark
checklist in `TODO.md` tracks live hardware qualification.

<p align="center">
  <img src="docs/images/chaldea-top.svg" alt="Chaldea top terminal cockpit (midnight theme)" width="100%" />
</p>

---

## Documentation

| Document | Contents |
|---|---|
| **[docs/guides/](docs/guides/README.md)** | **Step-by-step setup & upgrade guides:** Getting Started, [Upgrading v1.3 → v1.5](docs/guides/upgrading-v1.3-to-v1.5.md), Inference Clients & `flare code`, Models & Ignition, Alerts / Quiet Hours / UPS, and Fleet Maintenance |
| [uplink/README.md](uplink/README.md) | CLI commands, core `uplink.toml` configuration reference (see [docs/gateways.md](docs/gateways.md) for `[openai]`/`[[gateway_hook]]`), and development without a cluster |
| [aurora/README.md](aurora/README.md) | Aurora web dashboard local mock demo, Docker Compose deployment, reverse-proxy header configuration, and NUT/webhook power backend |
| [docs/api.md](docs/api.md) | Complete HTTP & SSE API specification with payload examples (the backend contract for Aurora) |
| [docs/gateways.md](docs/gateways.md) | Unified OpenAI router (`:7979/v1`), Aurora inference gateway (`:3001` / `/gateway`), reverse-proxy split routing, on-demand hotswap, `/v1/images` & `/v1/videos`, Bifrost migration, and DSH syncing |
| [docs/operations.md](docs/operations.md) | Day-2 install, upgrade, backup, key/TLS rotation, troubleshooting, and `chaldea uninstall` |
| [docs/multi-node.md](docs/multi-node.md) | Multi-Spark ring/chain/switched topologies, concurrent TP1/TP2/TP3/TP4 runs, and shared `/mnt/models` |
| [docs/aux-services.md](docs/aux-services.md) | Auxiliary AI services on DGX Spark GB10 (embeddings, rerankers, STT/TTS, OCR, ComfyUI) and `[[service]]` probes |
| [docs/orca-server.md](docs/orca-server.md) | On-demand headless Orca IDE server (`kind = "tcp"`, disabled-at-boot `systemd --user` unit, Quiet Hours opt-out) |
| [docs/comfyui.md](docs/comfyui.md) | ComfyUI integration design and full-stack start/stop ordering |
| [docs/design.md](docs/design.md) | Overall architecture, memory budget, and safety invariants |
| [CHANGELOG.md](CHANGELOG.md) | Versioned release history for Uplink, Aurora, and companion tooling; release-specific upgrade notices live under [docs/release-notes/](docs/release-notes/) |
| [TODO.md](TODO.md) | Project status, real-cluster test checklist, and release roadmap |

### Examples & Helpers

- [uplink/examples/comfyui/](uplink/examples/comfyui/README.md) — Idempotent `uv` ComfyUI installer (`comfy-setup.sh`) and `comfy` server manager (installed optionally during `chaldea init`)
- [uplink/examples/deploy/](uplink/examples/deploy/README.md) — Native TLS, Caddy reverse proxy, and Tailscale deployment guides
- [uplink/examples/services/](uplink/examples/services/README.md) — Starter Docker Compose templates (Nemotron-3.5 Embed/Rerank NVFP4, TEI, Speaches, Docling)
- [uplink/examples/purge/](uplink/examples/purge/README.md) — `pre_start` page-cache drop helper across cluster nodes
- [uplink/examples/spark-update/](uplink/examples/spark-update/README.md) — Allowlisted `apt` + `fwupdmgr` + gated reboot/shutdown helper & sudoers rule
- [uplink/examples/flare-update/](uplink/examples/flare-update/README.md) — User-owned two-stage Fleet HyperFlare (`flare` + `selene` + `hyperflare-recipes`) build, install, and parity helper (no sudo required)
- [uplink/examples/systemd/](uplink/examples/systemd/README.md) — Systemd user units (`chaldea-uplink.service` and on-demand `orca-server.service`)
