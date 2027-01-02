# Chaldea TODO

Design and the reasons behind it: [docs/design.md](docs/design.md). Uplink usage:
[uplink/README.md](uplink/README.md). Updated 2026-12-30.

## State

Chaldea is a single-operator Orbit control plane for Spark clusters: Uplink
(`uplink/`, Rust) owns cluster control, telemetry, OpenAI routing, catalogs,
Ignition, maintenance, and diagnostics; Aurora (`aurora/`, SvelteKit) is the
browser cockpit; `chaldea top` is the terminal cockpit.

- **Uplink:** health/ready (with process-unique `instance_id`), cluster/group
  control, start/stop/sleep/wake/switch/fleet-down, single-host `flare plan`
  previews (`POST /api/groups/plan`), telemetry (Flare v0.7.5/v0.7.7
  Prometheus histograms & pressure counters, `video_url` `Video-In` input
  capability, host/NVML, SSH peers, NUT UPS, native Orbit v7/v6 wire), dual
  HTTP/1.1 + HTTP/2 (`h2c`) OpenAI `:7979` router (LLM, stateful
  `/v1/responses` chaining/`GET`/`DELETE`, `Cache-Control: no-store`, browser
  `Origin`/`Sec-Fetch-*` stripping, images, videos, multi-model TTS/voices,
  tokenize, HTTP/2 gRPC `flare.continuations.v1.ContinuationService` with
  sticky `ContinuationRegistry`, active-alias, hotswap, opt-in
  wake-before-routing, idle unload, persisted `core` provenance in
  `group-models.json`, gateway hooks), ComfyUI/auxiliary services, Quiet Hours,
  Astrolabe benchmarks (`output_dir`, sandboxed artifact downloads, per-request
  `timings`), catalogs/downloads (including offline
  `POST /api/catalog/cores/describe` with `reasoning_effort`), single- and
  multi-node Ignition (with Protocol 7 ephemeral `0600`
  `--checkpoint-token-file` staging), fleet maintenance, scoped API keys,
  validated Settings + webhook hooks + draft/saved `ntfy` testing + safe
  `POST /api/system/restart`, `last_crash` TTL/dismiss, self-metrics, TLS, and
  doctor/init/config with pre-existing config visibility.
- **Aurora:** server-side `/api` and SSE proxy (with attachment/security header
  forwarding), single-admin auth (plus `AURORA_DISABLE_AUTH`), all 9 Corona
  themes, Overview (including Request Latency & Pressure and `Video-In`/Vision
  capability markers), Models (`--core-parameter`, `--allow-origin`, and
  single-host **Preview Plan** in Command Builder, `Video-In`/Vision markers,
  wake-before-routing visibility), Services, Benchmarks (`timings` view &
  artifact downloads), Catalog (including offline local core **Specs** for
  `reasoning_effort`, deployments, and speech metadata), System (Settings with
  left-side TOC navigation, collapsed-by-default drawers, webhook
  `[[gateway_hook]]` editor, draft/saved `ntfy` test, and Save & Restart
  Uplink), de-boxed single-border UI hierarchy across Overview/Models/Services/
  Catalog/System/Benchmarks, dismissible/auto-expiring alert banners &
  `last_crash` dismissal, mock mode, and Docker Compose.
- **Verification:** automated suites cover the Rust workspace (`chaldea-prism`,
  `gateway`, `uplink`) and Aurora (unit, mock-contract, server supervision, and
  Playwright smoke) via `cargo fmt --all -- --check`,
  `cargo clippy --workspace --all-targets --locked -- -D warnings`,
  `cargo test --workspace --locked`, `pnpm --dir aurora check`,
  `pnpm --dir aurora test`, `pnpm --dir aurora format:check`,
  `pnpm --dir aurora build`, `./.github/scripts/check-release-metadata.sh`, and
  `pnpm --dir aurora test:e2e`.
- **Hardware status:** core Uplink control/telemetry/TLS/cache/benchmark paths
  are verified on a 4-Spark GB10 cluster. The hardware paths still awaiting a
  physical Spark pass are listed in [Testing](#testing).
- **Release status:** v1.4.0 shipped (see
  [docs/release-notes/v1.4.0.md](docs/release-notes/v1.4.0.md)), with
  physical-Spark hardware qualification items tracked under [Testing](#testing).
  Aurora has a single-admin trust model; see [Security](#security).

## Complete Milestones

- [x] **Uplink foundation:** foreground/`--detach` service, config/keys, health,
  cluster/group lifecycle, operation serialization/cancellation, audit log,
  live logs, `pre_start`, TLS, cache purge, and `chaldea doctor`/`init`/`config`/
  `uninstall`.
- [x] **Telemetry and TUI:** Flare `/v1/models` + Prometheus enrichment, host/
  NVML/SSH peer metrics, ConnectX-7 RDMA, NUT UPS, dynamic Engram/KV-codec
  telemetry, and the 9-theme `chaldea top` cockpit.
- [x] **Aurora cockpit:** SvelteKit + Tailwind + uPlot UI, single-admin auth,
  Overview, Models, Services, Benchmarks, Catalog, System/Maintenance,
  Settings, mobile view, and Docker Compose deployment.
- [x] **OpenAI router and model lifecycle:** `:7979` inference router, API-key
  auth, `active_model_alias`, dormant hotswap, persisted model registry,
  standalone idle auto-unload, video routing, gateway hooks, and `:7979`
  listener isolation.
- [x] **Catalog, downloads, and Ignition:** recipe/core catalogs, HF link
  inspection, safe downloads/deletes/relocation, core fingerprinting, single-
  and multi-node Ignition validation/build/cancel, and Aurora catalog UIs.
- [x] **Fleet operations:** fleet HyperFlare build/update/parity, OS/firmware
  updates, reboots/shutdowns, Quiet Hours, auxiliary service registry, ComfyUI
  lifecycle, and bundled power/UPS controls.
- [x] **v1.1.0:** init/doctor/config expansion, `orca-server` version/upgrade,
  active-model routing, continuous attach logs, core fingerprinting, scoped
  keys, SSE streams, maintenance UI, and RDMA/power telemetry.
- [x] **v1.1.1:** model pins/hidden rows, uPlot cursor tooltips, rich download
  progress, provider links, Fleet HyperFlare updates alongside auxiliary
  services, and catalog/group hardening.
- [x] **v1.2.0 implementation:** TTS/voice routes, `/tokenize`, Helios sleep/
  wake, Orbit fabric checks, native Diffusers Ignition matching, Admin Settings
  UI/API, comment/row-order-preserving writes, core status verification, log
  sequencing/reconnect handling, and hardening fixes.
- [x] **v1.3.0 implementation:** HyperFlare v0.7.7 request histograms and
  pressure counters, stateful HTTP `/v1/responses` chaining/`GET`/`DELETE` and
  `Cache-Control: no-store` pass-through, `--core-parameter` Command Builder,
  multi-model TTS `/v1/audio/voices` routing, opt-in Uplink-managed
  wake-before-routing, webhook `[[gateway_hook]]` Settings editing, draft/saved
  `ntfy` testing, safe Save & Restart Uplink, configurable
  `[astrolabe].output_dir` + sandboxed artifact downloads & `timings` parsing,
  dismissible/auto-expiring banners & `last_crash` lifecycle, pre-existing
  config visibility in `init`/`doctor --fix`, power-path fault-injection
  matrices, and Aurora mock contract-shape tests.
- [x] **v1.4.0 implementation:** Aurora 80-20 UI visual declutter across every
  route and sub-component, Settings sticky left TOC and collapsed-by-default
  drawers, sidebar version changelog link, global `:focus-visible` outlines,
  Uplink `:7979` HTTP/2 (`h2c`) gRPC `flare.continuations.v1` multiplexing,
  browser `Origin`/`Sec-Fetch-*` stripping and `--allow-origin`, multi-host
  Ignition `PROTOCOL 7` ephemeral `0600` `--checkpoint-token-file` staging,
  single-host `POST /api/groups/plan` preview and `POST /api/catalog/cores/describe`
  offline `Specs` (`reasoning_effort` + `--unverified` multi-deployment
  fallback), `video_url` `Video-In` capability badges, saved-group `core`
  provenance in `group-models.json`, `ntfy` topic-path/token validation and
  redacted JSON error surfacing, Node 24 LTS upgrade, `rustls` `0.23.49` with
  explicit `ring` provider, Dependabot grouping, and step-by-step operator
  setup guides under `docs/guides/`.
- [x] **4-Spark hardware validation:** Uplink control/SSE, TP4 launch and MTP/
  Engram metrics, TLS, cache purge, benchmarks, native Orbit wire, ComfyUI +
  full-stack control, hotswap/idle unload, Bifrost gateway sync, `orca-server`
  TCP service, Spark OS/firmware reboot flow, and live `ntfy` alerts.

## Testing

### Automated Coverage

- [x] **Fault-injection and negative-assertion matrix for power paths**
      (`ups.rs`, `quiet_hours.rs`, `services.rs`): inject a clock/state matrix
      proving shutdown/unload never fires on stale NUT data, flickers, active
      inference, lease contention, or malformed NUT variables; exhaustively
      cover `services::lifecycle_words` across all drivers and local/remote
      nodes.
- [x] **Mock contract-shape assertions:** assert sturdy shape/value parity
      between `aurora/src/lib/server/mock.ts`, `aurora/src/lib/types.ts`, and
      Uplink wire payloads.

### 4-Spark Hardware Qualification (open)

- [ ] **Ignition Core Builder:** validate a recipe, run a single-node remote
      peer build while other Sparks serve, exercise stacked parallel
      `IgnitionPool` slots (`2× TP2` / `TP2 + TP1`), and selective cancel.
- [ ] **HyperFlare `/v1/videos` (Flare `v0.7.5` / `#1019`):** verify sticky
      create/list/`Range` content/delete routing and the v0.7.5 metrics counters
      in Aurora and `chaldea top`.
- [ ] **HyperFlare AR TTS and voice cloning (Flare `v0.7.6` / `#1140`):**
      launch with `--audio-voices-dir`; verify buffered/streamed WAV/PCM/FLAC,
      `stream_format: "sse"`, `X-Audio-Sample-Rate` / `X-Audio-Channels`,
      omitted-model/alias routing, voice upload/list/delete, and TTS/Audio
      badges.
- [ ] **HyperFlare sleep/wake (Flare `v0.7.6` / `#996`, `#977` + `v0.7.9` / `#1268`, `#1314`):**
      verify level-2 sleep/wake memory reclaim and CUDA graph preservation,
      sleep/level status, manual API/UI controls, `--wake-on-request`,
      `--sleep-on-idle`, multi-host `Execution.async_transfers` tiered-MoE
      sleep/wake (`#1268`), pure-diffusion idle sleep and wake-on-request
      (`#1314`), and rejection of level 1 on unified memory.
- [ ] **Orbit fabric, v0.7.5 metrics, and native Diffusers Ignition:** run
      read-only `chaldea doctor --fabric ring` and `--fabric chain,proxy`;
      confirm `discover`/`check` do not modify `orbit.toml`; verify KV-page and
      `process_*` gauges; validate a Diffusers repository by pipeline class; and
      build a multi-host unified `--tp` export with `--ranks`/`--rendezvous`
      plus per-request `timings` pass-through.
- [ ] **RoCE ring/chain symmetry and link-local routing (Flare v0.7.7 / `#1152`):**
      on multi-host ConnectX-7 hardware verify both ends agree on device pairing
      and rail order in ring/open-chain modes, `ring` + `ring_open` is rejected,
      missing-link errors name global ranks, and IPv4 link-local ports are used
      only for LLDP-adjacent pairs. The upstream PR was not hardware-tested.

## Security

- [ ] **Release binary signature verification** (`self_update.rs` and
      `.github/workflows/release.yml`): sign GitHub Release tarballs with an
      Ed25519/`minisign` key and verify against an embedded public key before
      extraction. Install-destination UID ownership checking is already
      implemented and tested.
- **Single-admin trust model:** Aurora currently has one authenticated admin
  level. Every signed-in session can reach Admin-scoped Uplink endpoints through
  Aurora's server proxy, including Settings writes. There are no per-role
  settings permissions; executable paths and environment-variable selectors
  remain config-file-only. Multi-user roles and per-role settings authority are
  future work in [Nice to haves](#nice-to-haves).
- **Hardening shipped:** scoped/expiring Uplink API keys, Admin-only settings
  whitelist with write-only secrets, config-file-only listener/TLS/command
  fields, service log path traversal guard, HTTP service field restrictions,
  atomic `0600` state/config writes, secret redaction, safe subprocess/SSH
  execution, opt-in proxy header trust, and release metadata guards.

## Release Items

### v1.5.0

Ship `chaldea-gateway` — a dedicated Rust HTTP/1.1 + HTTP/2 `h2c` gRPC
inference gateway (`:3001`, sharing `crates/chaldea-prism` in a root Cargo
workspace with `uplink/`) with `rusqlite` WAL persistence, virtual keys,
model-ID prefixing, request/KV-reuse logging, and Prometheus observability —
supervised alongside SvelteKit/Node 24 Aurora (`:3000`) over a loopback admin
API while Uplink stays the stateless Spark-side router (no Uplink gateway
database or key store), paired with advisory placement previews and HyperFlare
`v0.8.0` integrations.

- [x] **Root Cargo workspace, `crates/chaldea-prism`, and `rusqlite` gateway store**
      (`/Cargo.toml`, `crates/chaldea-prism/`, `gateway/`, `aurora/package.json`):
      establish a root virtual Cargo workspace (`crates/chaldea-prism`, `uplink`,
      `gateway`) moving `[profile.release]` (`panic = "unwind"`) to root
      `/Cargo.toml` and updating CI, Release, Dependabot, `self_update.rs`, and
      release-metadata scripts while keeping `rusqlite` out of `uplink/` Spark
      builds. Extract pure synchronous gRPC framing, generalized protobuf
      wire-field peeking, binary-safe multipart `model` scanning, and split
      header classifiers into `crates/chaldea-prism`. Implement `chaldea-gateway`
      storage using bundled `rusqlite` (`umask(0o077)` at startup, `0700` data
      dir, `0600` DB/`-wal`/`-shm` enforced before WAL, `PRAGMA auto_vacuum =
      INCREMENTAL` before `PRAGMA journal_mode = WAL`, `synchronous=NORMAL`,
      `busy_timeout`, `foreign_keys=ON`, bounded page cache, and numbered
      `PRAGMA user_version` migrations) split across `gateway.db` (virtual keys
      and settings on a dedicated admin writer thread), `gateway-logs.db`
      (authenticated request rows and hourly rollups with forward-compatible
      `cluster_id TEXT NOT NULL DEFAULT 'default'` and non-null `model`
      sentinel on a dedicated batched `mpsc(4096)` writer thread + read-only
      WAL query pool), and `gateway-audit.jsonl`; expose `chaldea-gateway
      backup` via `rusqlite::backup::Backup` with `integrity_check` and
      SHA-256 manifest; remove obsolete `aurora/gateway/runtime.ts`
      `node:sqlite` probe and rename `tsconfig.gateway.json` to
      `tsconfig.server.json`.
- [x] **Dedicated Rust HTTP/1.1 + HTTP/2 `h2c` gRPC listener (`:3001`), model-ID prefixing, and Aurora supervision**
      (`gateway/`, `aurora/server.ts`, `aurora/Dockerfile`,
      `aurora/docker-compose.yml`, `aurora/.env.example`, `/.dockerignore`):
      run `chaldea-gateway` on `:3001` (`hyper-util` `server-auto` with HTTP/2
      stream/header/read bounds, serving only `/health`, `/v1/*`, `/models*`,
      `/model/info`, `/tokenize`, `/v1/tokenize`, `/rerank`,
      `/flare.continuations.v1.ContinuationService/*`, and `/metrics` when
      enabled; `/api/*` returns `404`; Axum `{*id}` wildcards for slash model
      IDs; server-authoritative `x-chaldea-request-id`; separate HTTP/1.1 and
      `h2c` upstream pools to `UPLINK_INFERENCE_URL` using
      `UPLINK_INFERENCE_KEY` only and honoring `CHALDEA_GATEWAY_CA_CERT` /
      `NODE_EXTRA_CA_CERTS`). Support `CHALDEA_GATEWAY_MODEL_PREFIX` /
      `AURORA_GATEWAY_MODEL_PREFIX` across JSON bodies, multipart `model`
      fields, `/v1/audio/voices?model=`, `x-chaldea-model` (forwarded
      prefix-stripped to Uplink), `/v1/models/{*id}`, and outgoing OpenAI /
      Anthropic / Responses SSE & JSON `model` fields. Supervise
      `chaldea-gateway` from `aurora/server.ts` under `tini` (static `musl`
      cross-compiled via `tonistiigi/xx` in `aurora/Dockerfile` with repo-root
      context and `/.dockerignore`, graceful standby when
      `UPLINK_INFERENCE_URL` is unset, `127.0.0.1:0` loopback admin bridge +
      32-byte per-boot token + `fd 3` readiness + `stdin`-EOF orphan lifeline,
      startup fail-closed, post-boot crash backoff without killing `:3000` UPS
      orchestration, coordinated `SIGTERM` drain, and `CHALDEA_GATEWAY_ADMIN_URL`
      escape hatch for `vite dev`), bridged by session-authenticated SvelteKit
      `/api/inference/*` routes.
- [x] **Per-client virtual key minting and lifecycle** (`gateway/`,
      `aurora/src/routes/api/inference/keys/`): mint inference-only virtual keys
      (`sk-chaldea-vk_<id>_<secret>`) storing only a 32-byte SHA-256 secret
      digest verified in constant time (`ring::constant_time`) against an
      in-memory `RwLock<Arc<KeyMap>>` cache (zero SQL on the inference request
      path, zero locks held across `.await`) across both HTTP `/v1/*` and gRPC
      `flare.continuations.v1`. Accept `Authorization: Bearer` or `x-api-key`
      with fail-closed multi-header consistency (rejecting duplicate or
      conflicting `Authorization` and `x-api-key` headers with `401` /
      `grpc-status: 16` `UNAUTHENTICATED`; `401`/`404` probes counted in
      Prometheus only and never queued to SQLite), reject Uplink static
      inference keys and control keys on `:3001`, support list/create (secret
      displayed once)/update/
      rotate/enable-disable/revoke, batch `last_used` updates in memory, and
      append every mutation to `gateway-audit.jsonl`.
- [x] **Two-body zero-delay request/gRPC KV-reuse logging, Prometheus `/metrics`, and core Gateway UI**
      (`gateway/`, `aurora/src/routes/gateway/`, `aurora/src/lib/types.ts`,
      `aurora/src/lib/server/mock.ts`): strip `Accept-Encoding` (JSON/SSE/
      catalog) and `grpc-accept-encoding` (`ContinuationService`) upstream,
      using zero-copy `PassthroughTapBody` for media/errors/gRPC and 256 KiB
      line-framed `SseTransformBody` (zero timer delay) for `200 OK` SSE, both
      guarded by RAII `Drop` `RequestLogFinalizer` + `ActiveStreamGuard`. Record
      exact request and token/KV-reuse telemetry across Chat Completions
      (safely injecting `stream_options.include_usage = true` and stripping the
      synthetic empty-`choices` usage chunk when not requested by the client),
      Completions, Anthropic Messages (`message_start`/`message_delta`),
      Responses (`response.completed`/`response.incomplete`), live per-turn
      gRPC `ContinuationService` (`TurnCompleted` / `AppendResponse` exact
      `prompt_tokens`, `reused_tokens`, `output_tokens`, `ttft_ms`, and KV
      prefix reuse rate), Embeddings, and bounded non-stream JSON (`<= 2 MiB`
      non-destructive spill); maintain hourly rollups and raw-log retention
      pruning (`CHALDEA_GATEWAY_REQUEST_RETENTION_DAYS`). Expose authenticated
      Prometheus `/metrics` on `:3001` (`CHALDEA_GATEWAY_METRICS_TOKEN` /
      `AURORA_METRICS_TOKEN`, disabled when unset) with bounded labels. Ship
      initial **Gateway** UI pages (**Keys**, **Requests** with filters and
      keyset pagination, and **Overview / Usage** uPlot charts) in `v1.4.0`'s
      decluttered visual style with `AURORA_MOCK=1` parity and tests.
- [x] **Gateway cutover, remote `flare code` validation, and Uplink `:7979` isolation**
      (`docs/gateways.md`, `docs/operations.md`, `aurora/README.md`): document
      reverse-proxy routing (`/v1/*` and gRPC `h2c`
      `/flare.continuations.v1.ContinuationService/*` to `:3001` with
      `X-Accel-Buffering: no`, long hotswap/media read timeouts, `Range`/`206`
      pass-through, and `>32 MiB` body limit; `/` and `/api/*` to `:3000`),
      verify remote `flare code` end-to-end through reverse-proxy TLS ->
      Aurora `:3001` -> Uplink `:7979` -> Helios across cold hotswap,
      wake-before-routing, multi-replica sticky forks, and post-hotswap
      `NOT_FOUND` continuation re-hydration, rotate Uplink's static inference
      key into Aurora only, document firewalling Uplink `:7979` to the Aurora
      host (keeping `:7979` as operator break-glass only), and retire external
      inference gateway requirements.
- [ ] **Protected groups and hard-conflict guards**
      (`uplink/src/control/ops.rs`, `uplink/src/openai/hotswap.rs`,
      `uplink/src/settings.rs`, `aurora/src/lib/types.ts`,
      `aurora/src/lib/server/mock.ts`, `docs/api.md`): add an opt-in
      `protected_groups` policy guaranteeing always-on groups (such as a 24/7
      TP2 background model) cannot be displaced by automatic hotswap (both
      overlapping holders and LRU victims), automatic `idle_unload` (`stop` and
      `idle_unload_action = "sleep"`), or `idle_return`. Validate the complete
      `stops` union atomically inside `request_inner` under `FleetLease` before
      draining or stopping any holder/victim; return `409 Conflict`
      (`hotswap_protected_conflict`, non-retryable) vs. `503 Service
      Unavailable` + `Retry-After` for transient busy states; document Quiet
      Hours handling while preserving explicit operator override and emergency
      UPS shutdown; cover `max_loaded_groups = 0/1/2`, mixed protected +
      unprotected plans, stale-state rechecks, empty `saved.nodes` fleet
      overlap, and exact `fake-flare` command assertions.
- [ ] **Placement preview and explicit wait reasons**
      (`uplink/src/control/ops.rs`, `uplink/src/openai/hotswap.rs`,
      `uplink/src/api/`, `aurora/src/routes/models/`, `aurora/src/lib/types.ts`,
      `aurora/src/lib/server/mock.ts`, `docs/api.md`): add a Read-scoped
      advisory placement preview endpoint and Aurora Models/Services indicators
      showing which node(s) would be selected and why, which holders/victims
      would be affected and how much memory could be reclaimed, and what is
      blocking or delaying a queued/rejected request (always rechecked
      atomically against fresh `ls` under `FleetLease` at execution time).
- [x] **Orbit `Hello` version & identity telemetry (HyperFlare `#1398`)**
      (`uplink/src/orbit.rs`): parse optional `cli_version`, `self_update`,
      `roce_transport`, `os`, `arch`, and `instance_id` fields in `OrbitHello`
      for zero-SSH live per-node HyperFlare version parity, RoCE build checks,
      and agent restart detection.
- [x] **Fast binary upgrades via `flare orbit update` (HyperFlare `#1398`, `#1409`)**
      (`uplink/src/flare_update/`): add an optional Release-binary channel
      alongside source builds so routine `flare` upgrades pull signed
      `flare-linux-arm64.tgz` + `SHA256SUMS` in seconds (`flare selene` is
      built into `flare` on `v0.8.0+`) while keeping source builds for
      `hyperflare-recipes` and `main`.
- [x] **Published core discovery via `flare models search --json` (HyperFlare `v0.8.0`, `#1383`)**
      (`uplink/src/catalog/`, `aurora/src/routes/catalog/`): add hardware- and
      TP-aware Hugging Face core search in Catalog backed by
      `flare models search --json`.

### v1.6.0

Harden the Aurora gateway with per-key governance, opt-in content capture,
catalog overrides, and Prometheus observability while integrating the
machine-readable Hyperflare Core Catalogue and evaluating hardware-proven
multi-model Spark coexistence and prepared core rebuilds.

- [ ] **Per-key governance, allowlists, and quotas** (`gateway/`,
      `aurora/src/routes/api/inference/keys/`): enforce per-key **model
      allowlists** (rejecting dynamic aliases such as the active alias,
      `model_map` aliases, or group names for restricted keys unless explicitly
      allowlisted) and **endpoint category allowlists** (chat, responses,
      messages, count-tokens, continuations, embeddings, images, videos, audio;
      denying unknown paths for restricted keys). Enforce fixed UTC minute/day/month **request
      and token quotas** (warm-started from hourly rollups and settled in memory
      on completion with documented concurrent overshoot) and per-key
      **concurrency limits**, returning protocol-shaped `401`/`403`/`429` errors
      (OpenAI shape, Anthropic shape on `/v1/messages`, or gRPC status codes on
      `ContinuationService`) with `Retry-After` without contacting Uplink.
- [ ] **Opt-in content capture and privacy controls** (`gateway/`,
      `aurora/src/routes/api/inference/requests/`): default off globally
      (`AURORA_GATEWAY_CONTENT_LOGGING=false`) with per-key policy override
      (`inherit`, `on`, `off`, or `zero-retention`). Store zlib-compressed text
      request/response payloads up to `AURORA_GATEWAY_MAX_CAPTURE_BYTES`
      (`1 MiB`/side) with explicit truncation markers in a dedicated content
      table and shorter retention (`AURORA_GATEWAY_CONTENT_RETENTION_DAYS`),
      skipping auth headers and binary media parts by default. Gate content
      reads behind the admin session on `/api/inference/requests/{id}/content`,
      audit every content view in `gateway-audit.jsonl`, and surface a content
      tab in the Request detail drawer (optional FTS5 search later).
- [ ] **Three-tier log retention and daily per-model/service speed heuristics**
      (`gateway/src/store/`, `gateway/src/admin.rs`,
      `aurora/src/routes/gateway/`, `aurora/src/lib/types.ts`,
      `aurora/src/lib/server/mock-gateway.ts`, `docs/api.md`): decouple
      `gateway-logs.db` (`PRAGMA auto_vacuum = INCREMENTAL`) into three
      independently pruned retention tiers—opt-in saved message payloads
      (`request_content`, shortest retention such as `3–7` days or per-key
      `zero-retention`), per-request trace metadata (`request_logs`, medium
      retention via `CHALDEA_GATEWAY_REQUEST_RETENTION_DAYS`, default `30` days,
      without prompt/response bodies), and compact long-horizon rollups
      (`usage_hourly` + `usage_daily`, multi-year or unlimited retention via
      `CHALDEA_GATEWAY_USAGE_RETENTION_DAYS` at a few megabytes per year).
      Extend rollups with `chaldea_group` (from Uplink's `x-chaldea-group`,
      covering both Orbit groups/cores and proxied `[[service]]` backends,
      coalescing unrouted failures into `_unknown`) and dedicated ingest-time
      throughput accumulators so daily per-model and per-service token-speed
      statistics remain exact after raw `request_logs` rows age out:
      - **Streaming decode speed (`tok/s`):** accumulate `decode_tokens_sum`
        (`completion_tokens - 1` on streamed responses with valid `ttft_ms` and
        `duration_ms > ttft_ms`), `decode_duration_sum_ms`
        (`duration_ms - ttft_ms`), `peak_decode_tps`, and bounded speed/latency
        quantile buckets (`p50`/`p95`) separately from total `duration_ms`.
      - **Single-stream (`c=1`) vs. concurrent (`c > 1`) attribution:** bucket
        or tag gateway-observed stream throughput by active in-flight
        concurrency on the target `(cluster_id, chaldea_group)` window so
        concurrent batched streams neither depress isolated `c=1` per-stream
        `tok/s` trends nor get conflated with aggregate engine batch `tok/s`.
      - **Prefill, non-streaming, and reasoning heuristics:** track
        `ttft_sum_ms`, `ttft_count`, `ttft_min_ms`, `ttft_max_ms`, and uncached
        prompt tokens (`MAX(prompt_tokens - cached_tokens, 0)`) alongside KV
        prefix-cache reuse, separate `e2e_tokens_sum` / `e2e_duration_sum_ms`
        for non-streaming calls (`ttft_ms IS NULL`), and `reasoning_tokens`
        share per model, surfaced in daily/model/service views on
        `GET /api/inference/usage` and Aurora `/gateway`.
- [ ] **Model metadata overrides and provenance** (`gateway/`,
      `aurora/src/routes/models/`, `aurora/src/routes/api/inference/model-overrides/`):
      merge model metadata in strict precedence (`manual override` ->
      `observed/remembered` from Uplink `/v1/models` and `state/group-models.json`
      with `core` persisted since `v1.4.0` -> `catalogue` from Hyperflare Core
      Catalogue -> `recipe-inferred` -> `unknown`, never inventing context
      limits) and add override editing with provenance indicators on the Models
      page.
- [ ] **Pi and DeepSeek Harness (`dsh`) client extensions** (`extensions/pi/`,
      `extensions/dsh/`, `gateway/`, `docs/guides/`): ship lightweight Chaldea
      provider/extension packages for **Pi** and **DeepSeek Harness (`dsh`)**
      backed by `chaldea-gateway`'s enriched model metadata (`/v1/models`,
      `/v1/model/info`, and merged provenance/overrides)—supporting automatic
      model-list discovery (live + dormant hotswap-eligible groups, context
      windows, vision/`Video-In`, and tool capabilities), pulling each model's
      declared `reasoning_effort` vocabulary and default level automatically
      (avoiding manual per-model config files), virtual-key authentication,
      cold-hotswap/wake retry handling (`Retry-After`), `x-chaldea-group`
      visibility, and optional `Cache-Control: no-store` for one-shot tasks.
- [ ] **Gateway `ntfy` alerting and operator test playground**
      (`gateway/`, `aurora/src/routes/gateway/`): add optional `ntfy`
      webhook alerts for gateway 5xx spikes, store/drop failures, and quota
      exhaustion, plus a simple **Prompt Library** and lightweight single-turn
      **Test Playground** routed server-side over loopback with an
      auto-provisioned internal virtual key and dormant-model hotswap
      confirmation (kept as an operator test console rather than a full
      multi-branch chat client).
- [ ] **End-to-end request correlation across Gateway and Uplink** (`gateway/`,
      `uplink/src/openai/`, `uplink/src/audit.rs`): propagate the
      server-authoritative `x-chaldea-request-id` generated by
      `chaldea-gateway` through Uplink `:7979` request handling and hotswap
      audit log entries so operators can trace a single client call across
      gateway logs, hotswap events, and backend errors.
- [ ] **Read-only gateway routing and policy explain endpoint** (`gateway/`,
      `aurora/src/lib/server/gateway.ts`, `aurora/src/routes/gateway/`): add a
      session-authenticated `GET /api/inference/explain?model=...&path=...`
      endpoint paired with per-key allowlists and quotas that reports prefix
      stripping, upstream route resolution, and policy verdict without
      forwarding traffic or triggering hotswaps.
- [ ] **Gateway manual restart control and boot-mode exit classification**
      (`aurora/server.ts`, `aurora/src/lib/server/gateway.ts`,
      `aurora/src/routes/gateway/`, `gateway/`): add a cooldown-gated manual
      **Restart Gateway Now** action on `/gateway` and distinguish fatal
      configuration exit codes from transient runtime crashes in Aurora's
      supervision loop so broken configuration stops backoff churn and surfaces
      an actionable configuration error.
- [ ] **Differential mock-vs-backend CI contract test harness** (`aurora/`,
      `gateway/`, `uplink/`): replay a shared HTTP/SSE request matrix against
      both `AURORA_MOCK=1` and live `FAKE_FLARE_STATE` Uplink plus
      `chaldea-gateway` in CI to catch response-schema, status-code, and
      error-shape drift automatically.
- [ ] **MCP gateway evaluation spike (off critical path)** (`docs/`): prototype
      either a single remote Streamable-HTTP MCP server proxied behind Aurora
      `/mcp` with per-key tool allowlists and audit logging, or a narrow
      admin-authorized Chaldea operations MCP server, to measure protocol,
      session, and SSRF scope before committing MCP to a release.
- [ ] **Hyperflare Core Catalogue integration** (`uplink/src/catalog/`,
      `uplink/src/config.rs`, `uplink/src/settings.rs`, `gateway/`,
      `aurora/src/routes/catalog/`, `aurora/src/lib/components/catalog/`):
      ingest the machine-readable `hyperflare-core-catalogue` `/catalogue.json`
      index under `[catalog.catalogue]` (HTTPS with conditional `ETag` +
      `0600` offline disk cache, `16 MiB` response cap, SSRF guards, and
      config-file-only `local_path` for air-gapped clusters; non-HF hosts marked
      `downloadable: false` and zero shell scraping from catalogue prose).
      Expose `GET /api/catalog/catalogue` (`Read`) evaluating every core against
      live cluster GPU die (`gb10`/`gb10b` equivalence), TP/CX-7 fabric
      placement, advisory `staticVramBytes`/`packageBytes` memory and NVMe disk
      fit (marking absent manifest footprints `unknown_memory`), `protected_groups`
      conflicts, and Orbit local cache/saved-group state; `POST /api/catalog/catalogue/plan`
      (`Read`) producing a validated `DownloadRequest` + `OrbitRunSpec` (plus
      optional single-host `flare plan` preview); and `POST /api/catalog/catalogue/stage`
      (`Control`) delegating to the existing single-flight download slot while
      reusing `POST /api/groups/launch` (`Admin`) so inference traffic on
      `:7979`/`:3001` never auto-provisions untrusted weights. Add a de-boxed
      Aurora **Core Catalogue** view with specialist type tabs
      (`All | LLM | OCR | Diffusion | TTS`), compatibility/quant/capability
      filters, and a **Plan & Deploy** modal handing off to Downloads and Models
      Command Builder; propagate matched catalogue metadata into Gateway's
      model-metadata provenance chain so dormant specialists advertise task
      type, capabilities, context window, and static footprint to agents, Pi/
      `dsh` extensions, and future MCP clients; and optionally expose
      `/recommendations.json` + a zero-auth Benchmarks metrics-export payload.
- [ ] **Per-node swap usage telemetry** (`uplink/src/sys.rs`,
      `uplink/src/ssh.rs`, `uplink/src/tui/render/nodes.rs`,
      `aurora/src/lib/components/NodeCard.svelte`, `aurora/src/lib/types.ts`,
      `aurora/src/lib/server/mock.ts`, `docs/api.md`): parse `SwapTotal` and
      `SwapFree` from `/proc/meminfo` on the local controller and SSH peers into
      `host.swap_used_bytes` / `host.swap_total_bytes`, and surface swap usage
      (highlighting active swapping/pressure) on Aurora node cards and in
      `chaldea top` node cards when swap is configured.
- [ ] **Prepared core rebuild (`ignition rebuild`, Flare `v0.7.10` / `#1278` + `v0.8.1` / `#1350`, `#833`, `#1561`)**
      (`uplink/src/catalog/`, `aurora/src/lib/components/catalog/CoresTab.svelte`):
      expose single-host and multi-host/multi-TP **Rebuild Core** actions for
      signed payload cores carrying `PreparedWeightCatalog` (reusing verified
      peer checkpoints and streaming tuned artifacts across hosts) so operators
      can re-target serving-profile parameters (`--max-concurrency`,
      `--prefill-chunk-size`, etc.) directly from the signed core without
      retaining the original HF source checkpoint, gated on upstream
      `hyperflare-recipes` implementing `Recipe.rebuild` callbacks.
- [ ] **HyperFlare `v0.8.0` / `v0.8.1` follow-ons** (`uplink/src/openai/responses.rs`,
      `uplink/src/services.rs`, `uplink/src/prom.rs`, `uplink/src/catalog/`,
      `uplink/src/api/groups.rs`, `uplink/src/init/doctor.rs`, `aurora/`):
      - **Multi-replica Codex Remote Compaction V2 affinity (`#1518`):** pin
        `cmp_<hex>` compaction item IDs alongside `resp_*` IDs in Uplink's
        `/v1/responses` affinity map so stateless turns replaying
        `flare-compaction-v1:` envelopes land on the replica holding the
        matching process-local HMAC key.
      - **Managed `flare selene` service auth (`#1422`, `#1515`):** add
        first-class `flare selene` (`flare cache-server`) service template
        support with `0600`-staged `--auth-token-file` and mTLS
        (`--tls-client-ca` / `--tls-cert` / `--tls-key`) flags.
      - **Same-host disaggregated prefill/decode (`#1513`):** add optional
        multi-GPU P/D launch templates and scrape `selene_handoff_*` /
        `selene_ephemeral_*` Prometheus metrics.
      - **Ignition `--compile-gpus` (`#1390`):** expose optional local
        multi-GPU compile shard list in the Ignition advanced options panel
        (single-host multi-GPU only).
      - **Live KV cache resizing (`#1130`, `#1610`):** expose Control/Admin
        `GET`/`POST /api/groups/{name}/cache-capacity` on `:7575` (never on
        `:7979`/`:3001`) plus an Aurora control to shrink or grow live VMM KV
        cache capacity while keeping warm prefixes and active decoding across
        single- and multi-host deployments (failing closed cleanly on
        unsupported topologies).
      - **Opt-in progressive Host-VMM wake (`#971`):** expose optional sleep
        `backing` (`host_vmm`) and wake `mode` (`progressive`) controls for
        single-host discrete GPUs supporting CUDA Host-VMM while preserving the
        safe default `host_ram`/`blocking` path for Spark unified memory and
        multi-host groups.
      - **Orbit RDMA `FABRIC_CHECK` (`#1184`) and `flare doctor` THP preflight
        (`#1433`):** surface one-shot RC queue-pair RDMA checks in
        `chaldea doctor --fabric` and Transparent HugePages preflight checks
        alongside `chaldea-drop-caches` compaction.
- [ ] **Empirical 2-Spark TP2 coexistence hardware report** (`docs/`): measure
      an always-on TP2 background LLM across `spark-0`/`spark-1` alongside
      on-demand single-Spark specialists (e.g., OCR, TTS, diffusion) launched
      with explicit `--memory-limit` (`flare plan --memory-limit`, Flare
      `v0.7.10` `#1348`/`#1359`), recording background latency/throughput impact,
      time to first output, peak unified memory per Spark, memory recovery after
      idle unload, and interference. Serves as the empirical gate before any
      co-resident process supervision enters Uplink.
- [ ] **Gated — Opt-in co-resident specialist supervision and internal scheduler reservations**
      (`uplink/src/control/`, `uplink/src/services.rs`, `uplink/src/openai/`):
      only if the 2-Spark coexistence report demonstrates acceptable GB10
      tail-latency behavior and upstream Orbit does not natively provide
      multi-group-per-node `--memory-limit` placement, evaluate opt-in
      supervision of co-resident single-Spark `flare run` specialists alongside
      an Orbit-managed TP2 group (preferring `systemd --user` / existing
      `services.rs` lifecycle primitives and Helios `--memory-limit` over raw
      detached SSH PID tracking) plus internal concurrency-safe memory
      reservations so concurrent cold starts cannot double-spend free memory
      (deferring client-held renewable lease APIs unless `min_dwell_seconds` +
      `idle_unload_minutes` prove insufficient).

### v1.7.0

Extend centralized Aurora from a single Uplink controller/router to a
multi-Uplink fleet spanning multiple independent Spark clusters or GPU nodes,
reusing `v1.5.0`'s `cluster_id`-tagged gateway schema and unified HTTP/gRPC
routing layer.

- [ ] **Multi-Uplink fleet support in centralized Aurora** (`gateway/`,
      `aurora/src/lib/server/uplink.ts`, `aurora/src/routes/`): extend Aurora
      from a single `UPLINK_URL` / `UPLINK_INFERENCE_URL` target to multiple
      named Uplink nodes/clusters, each with its own control and inference
      credentials, health/telemetry polling, and unified gateway model routing
      (aggregating `/v1/models*` and routing HTTP `/v1/*` and gRPC
      `flare.continuations.v1` traffic to the owning Uplink cluster with
      cluster-scoped cockpit switching and per-key cluster/model allowlists).

### v1.4.0

Shipped. Release notes: [docs/release-notes/v1.4.0.md](docs/release-notes/v1.4.0.md).

- Delivery includes the Aurora 80-20 UI visual declutter across every route and
  panel, Settings sticky left-side TOC navigation and collapsed-by-default
  drawers, sidebar version changelog link, global `:focus-visible` outlines,
  Uplink `:7979` HTTP/2 (`h2c`) gRPC `flare.continuations.v1` multiplexing for
  remote `flare code`, HyperFlare `v0.7.9`/`v0.7.10`/`v0.7.11` compatibility
  (browser `Origin`/`Sec-Fetch-*` stripping, `--allow-origin`, multi-host
  Ignition `PROTOCOL 7` ephemeral `0600` `--checkpoint-token-file` staging,
  single-host `POST /api/groups/plan` **Preview Plan**, offline
  `POST /api/catalog/cores/describe` **Specs** with `reasoning_effort` and
  `--unverified` multi-deployment discovery, `video_url` `Video-In` indicators,
  saved-group `core` provenance in `group-models.json`), `ntfy` topic-path and
  Bearer-prefix validation with redacted JSON error surfacing, Node 24 LTS
  upgrade, `rustls` `0.23.49` with explicit `ring` provider, grouped Dependabot
  updates, and step-by-step operator setup guides under `docs/guides/`.
- Outstanding qualification: complete the remaining physical-Spark items in
  [Testing](#testing).
- Trust boundary: single-admin Aurora; see [Security](#security).

### v1.3.0

Shipped. Release notes: [docs/release-notes/v1.3.0.md](docs/release-notes/v1.3.0.md).

- Delivery includes HyperFlare v0.7.7/v0.7.8 request histograms and pressure
  telemetry, stateful `/v1/responses` affinity and `Cache-Control: no-store`
  pass-through, `--core-parameter` Command Builder, multi-model TTS
  `/v1/audio/voices` routing, opt-in wake-before-routing, webhook
  `[[gateway_hook]]` editing in Settings, draft/saved `ntfy` testing, safe
  Save & Restart Uplink, configurable `[astrolabe].output_dir` + sandboxed
  artifact downloads and `timings`, dismissible Aurora banners and `last_crash`
  lifecycle, pre-existing config summaries in `init`/`doctor --fix`, power-path
  fault-injection hardening, and Aurora mock contract-shape tests.
- Outstanding qualification: complete the remaining physical-Spark items in
  [Testing](#testing).
- Trust boundary: single-admin Aurora; see [Security](#security).

### v1.2.0

Shipped. Release notes and upgrade instructions:
[docs/release-notes/v1.2.0.md](docs/release-notes/v1.2.0.md).

- Delivery includes TTS/voice routes, `/tokenize`, Helios sleep/wake, Orbit
  fabric diagnostics, native Diffusers Ignition matching, the Admin Settings
  API/UI, comment-preserving config writes, catalog verification state, and
  log clear/reconnect handling.
- Outstanding qualification: complete the physical-Spark items in
  [Testing](#testing); v1.2.0 shipped with those hardware caveats documented.
- Trust boundary: single-admin Aurora; see [Security](#security).

### v1.1.1

Shipped. Release notes: [docs/release-notes/v1.1.1.md](docs/release-notes/v1.1.1.md).
Highlights: model pins/hidden rows, uPlot cursor tooltips, rich download
progress, catalog links/errors, companion-tool upgrade UX, maintenance log/UI
polish, `origin`-aware HyperFlare updates, and auxiliary-service update gating.

### v1.1.0

Shipped. Release notes: [docs/release-notes/v1.1.0.md](docs/release-notes/v1.1.0.md).
Highlights: expanded init/doctor/config and OpenAI keygen, `orca-server` upgrade,
active-model alias, continuous launch logs, core fingerprinting, scoped keys,
SSE streams, RDMA/power telemetry, and maintenance UI.

### v1.0.0

Shipped. Release notes: [docs/release-notes/v1.0.0.md](docs/release-notes/v1.0.0.md).
Highlights: Uplink control/telemetry/TLS/cache/catalog foundations, Aurora
cockpit with themes and Docker deployment, `chaldea top`, ComfyUI/full-stack
control, OpenAI router, and initial 4-Spark hardware validation.

## Nice to haves

- [ ] **Quiet Hours deep-sleep mode:** graceful Spark fleet shutdown at window
      start plus scheduled UPS/WOL power-on at window end for hardware whose
      UPS/PSU tolerates daily power-cycling.
- [ ] **Multi-user Aurora accounts and scoped roles:** viewer/operator/admin
      sessions mapped to Uplink `read`/`control`/`admin` key scopes, replacing
      the single-admin `/data/auth.json` model. Until then, every authenticated
      Aurora session has full admin access through Aurora's proxy. Future roles
      should gate Settings writes by role (for example an
      `AURORA_ALLOW_SETTINGS_WRITE` allowlist or re-authentication before
      writes) rather than exposing Admin scope to lower-privileged sessions;
      config-file-only executable paths and env selectors stay unavailable
      regardless of role.
- [ ] **`POST /detokenize` passthrough:** add once upstream HyperFlare provides
      the endpoint.
- [ ] **Orbit `prepare`/`apply` integration:** keep in the CLI until an operator
      workflow needs Chaldea to drive it; doctor remains read-only.
- [ ] **Continuation-backed Chat WebUI (post-v1.7.0, placement TBD):** decide
      after v1.7.0 whether to build a standalone `flare-chat` WebUI targeting
      Aurora `:3001` or an Aurora-integrated `/chat` workspace. Either option
      consumes the same `flare.continuations.v1` gateway contract for branching
      conversation DAGs, `/btw` side drawers, zero-decode attachment/RAG
      pre-warming via streaming `Append`, zero-cache-bust per-turn tool toggles
      via `TOOL_CHOICE_ALLOWED`, mid-conversation model switching with
      on-demand hotswap, and transparent `NOT_FOUND` continuation re-hydration
      after hotswap or eviction.
- [ ] **Workflow-aware ComfyUI adapter (external `[[service]]`, out of core Uplink):**
      separate user presets, versioned ComfyUI workflow graphs, authorized file
      references, inpainting masks/negative prompts, isolated Python worker
      environments, and durable job ownership/reconnection for long renders
      behind an external HTTP `[[service]]` registered with Chaldea—keeping core
      Uplink focused on service lifecycle, health/busy probes, and routing while
      exposing validated media workflows cleanly to clients.
