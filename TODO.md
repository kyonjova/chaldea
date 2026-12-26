# Chaldea TODO

Design and the reasons behind it: [docs/design.md](docs/design.md). Uplink usage:
[uplink/README.md](uplink/README.md). Updated 2026-12-25.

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
  `last_crash` dismissal, mobile view, mock mode, and Docker Compose.
- **Verification:** **397 Rust tests** and **108 Aurora Node tests** pass
  (`cargo fmt`, `cargo clippy -D warnings`, `svelte-check`,
  `tsc -p tsconfig.gateway.json`, Vite build, Prettier, release-metadata
  checks, and the Playwright smoke test).
- **Hardware status:** core Uplink control/telemetry/TLS/cache/benchmark paths
  are verified on a 4-Spark GB10 cluster. The v1.2/v1.3 hardware paths still
  awaiting a physical Spark pass are listed in [Testing](#testing).
- **Release status:** v1.3.0 shipped (see
  [docs/release-notes/v1.3.0.md](docs/release-notes/v1.3.0.md)), with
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

### v1.4.0

UI visual declutter, Settings navigation overhaul, HyperFlare `v0.7.9`/`v0.7.10`
compatibility and planning features, protected-group scheduling guards, and
Node 24 / infrastructure groundwork for the Aurora inference gateway.

- [x] **Aurora UI visual declutter (80-20 hierarchy pass)**
      (`aurora/src/lib/components/FlareHeroCard.svelte`,
      `aurora/src/lib/components/NodeCard.svelte`,
      `aurora/src/routes/models/+page.svelte`,
      `aurora/src/routes/services/+page.svelte`,
      `aurora/src/lib/components/CommandBuilderModal.svelte`,
      `aurora/src/lib/components/system/SettingsPanel.svelte`,
      `aurora/src/lib/components/system/FlareUpdatePanel.svelte`,
      `aurora/src/lib/components/system/DoctorToolsPanel.svelte`,
      `aurora/src/lib/components/system/QuietHoursPanel.svelte`,
      `aurora/src/lib/components/system/FleetMaintTab.svelte`,
      `aurora/src/routes/system/+page.svelte`,
      `aurora/src/routes/catalog/+page.svelte`,
      `aurora/src/lib/components/catalog/`,
      `aurora/src/routes/benchmarks/+page.svelte`): eliminated nested rounded
      rectangles and colorful pill clutter while preserving every metric,
      control, and information hierarchy across all 9 Corona themes—capped card
      nesting at one outer container with hairline dividers/whitespace/
      typography inside, replaced decorative colored badge clusters with quiet
      inline metadata (`·`-separated tabular text), flattened canvas tab bars
      and router strips, and reserved saturated color strictly for live status
      indicators and primary actions.
- [x] **Aurora Settings navigation and collapsible drawers**
      (`aurora/src/lib/settingsNav.ts`, `aurora/src/lib/settingsNav.test.ts`,
      `aurora/src/lib/components/system/SettingsPanel.svelte`,
      `aurora/e2e/smoke.mjs`): replaced the long expanded settings wall with a
      sticky left-side table-of-contents browsing bar (section list, unsaved/
      error count indicators, quick filter, expand/collapse all, mobile jump
      bar) and hairline-separated collapsible settings drawers collapsed by
      default (auto-expanding on selection, validation errors, or search
      matches).
- [x] **Node 24 runtime and gateway TypeScript groundwork** (`aurora/Dockerfile`,
      `.github/workflows/ci.yml`, `.github/workflows/release.yml`,
      `aurora/package.json`, `aurora/tsconfig.gateway.json`,
      `aurora/gateway/runtime.ts`): Aurora's Docker, CI, Release, and TypeScript
      runtime (`@types/node` `^24`) target Node 24 LTS with
      `tsconfig.gateway.json` (`erasableSyntaxOnly: true`, `noEmit: true`) and
      `node:sqlite` runtime checks verified in `pnpm check`, `pnpm test`, and
      `pnpm format:check`, preparing for native TypeScript and built-in
      `node:sqlite` in `v1.5.0`.
- [x] **`x-chaldea-group` response header** (`uplink/src/openai/proxy.rs`,
      `uplink/src/openai/videos.rs`): emitted and unit-tested across all `:7979`
      routes (chat, completions, responses, images, videos, audio/voices,
      tokenize, and hotswap).
- [x] **`core` ID persistence in `state/group-models.json`**
      (`uplink/src/metrics.rs`, `uplink/src/openai/`): persist each saved
      group's `core` identifier (`core: Option<String>`) alongside remembered
      model records in `state/group-models.json` so dormant saved groups retain
      core provenance ahead of `v1.5.0`/`v1.6.0`.
- [x] **`ntfy` topic-path validation and error-body diagnostics**
      (`uplink/src/notify.rs`, `uplink/src/settings.rs`, `uplink/src/init/`,
      `uplink/src/api/system.rs`, `aurora/src/lib/settingsForm.ts`,
      `aurora/src/lib/components/system/SettingsPanel.svelte`, `docs/api.md`):
      validates `ntfy` topic URLs (requiring a valid topic path and rejecting
      bare server roots, trailing slashes, and empty/dot segments while
      permitting reverse-proxy subpaths, with `https://ntfy.example/chaldea`
      placeholders/help), rejects a leading `Bearer ` prefix on Settings/draft
      input while defensively normalizing hand-edited tokens at runtime, and
      parses/surfaces a sanitized, secret- and topic-redacted summary of
      `ntfy`'s JSON `error` field on non-2xx responses.
- [x] **`rustls` 0.23.49+ crypto provider & Dependabot grouping**
      (`uplink/Cargo.lock`, `uplink/src/http.rs`, `uplink/src/tls.rs`,
      `.github/dependabot.yml`): bumped `rustls` to `0.23.49` while retaining
      the explicit `ring` provider (avoiding `aws-lc-sys` C/CMake build
      dependencies on ARM64 Sparks and CI runners) and grouped weekly
      Dependabot updates per ecosystem (`cargo`, `npm`, `github-actions`).
- [x] **Strip browser `Origin` and `Sec-Fetch-Site` on OpenAI proxy (Flare `v0.7.10` / `#1326`, breaking compatibility fix)**
      (`uplink/src/openai/proxy.rs`,
      `aurora/src/lib/components/CommandBuilderModal.svelte`, `docs/api.md`):
      Helios `v0.7.10` enforces fail-closed `Origin` and `Sec-Fetch-Site` checks
      (`403 Forbidden`) on unauthenticated non-safe HTTP methods and all
      WebSocket upgrades. Because Uplink `:7979` terminates client auth and
      strips `Authorization` / `x-api-key` before forwarding to unauthenticated
      LAN Helios, forwarding browser `Origin` / `Sec-Fetch-Site` headers causes
      browser-based OpenAI clients (Open WebUI, playgrounds, etc.) to fail with
      `403`. Strip `origin` and `sec-fetch-site` in `is_hop_by_hop_or_stripped`
      on `:7979`, add regression tests, and optionally expose validated
      `--allow-origin` in Command Builder for direct Helios access.
- [x] **Multi-host Ignition rendezvous authentication (Flare `v0.7.10` / `#1324`, breaking compatibility fix)**
      (`uplink/src/catalog/ignition.rs`, `uplink/src/catalog/ignition_runner.rs`,
      `docs/operations.md`): Multi-host Ignition
      `v0.7.10` bumped `PROTOCOL` `6 -> 7` (requiring matching Ignition versions
      across all participating hosts) and requires a mode-`0600` >= 32-byte
      shared token file (`--checkpoint-token-file` / `[preparation]
      checkpoint_token_file`, default `~/.config/flare/agent.token`) on Rank 0
      and every peer before admitting `ignition export --ranks N --rendezvous
      ...` and `ignition join ...`. Generates an ephemeral 32-byte `0600` token
      per multi-node Ignition build, stages it atomically (`0600`) on Rank 0 and
      peer hosts over SSH `stdin` with guaranteed cleanup on completion/cancel/
      drop, passes `--checkpoint-token-file <path>` to both `ignition export`
      and `ignition join` (matching `flare orbit prepare`), and omits the flag
      when `--help` lacks it on older installations.
- [x] **`flare plan` single-host serving-plan preview (Flare `v0.7.10` / `#1348`)**
      (`uplink/src/api/groups.rs`, `uplink/src/control/topology.rs`,
      `aurora/src/lib/components/CommandBuilderModal.svelte`,
      `aurora/src/lib/server/mock.ts`, `docs/api.md`): Read-scoped
      `POST /api/groups/plan` endpoint wrapping
      `flare plan CORE --offline --json` with validated Command Builder
      placement, memory, and policy flags (rejecting launch-only/peer flags and
      leaving trust stores, downloads, and listeners untouched), paired with a
      single-host **Preview Plan** action in Aurora's Command Builder
      displaying the chosen deployment, rejected candidates with reasons,
      per-rank pool bytes, estimated concurrency, and device/host KV token
      budgets before launch.
- [x] **Native `video_url` input capability and badges (Flare `v0.7.9` / `#1316`)**
      (`uplink/src/prom.rs`, `uplink/src/openai/models.rs`,
      `uplink/src/tui/render/flare.rs`, `aurora/src/lib/types.ts`,
      `aurora/src/lib/components/FlareHeroCard.svelte`,
      `aurora/src/routes/models/+page.svelte`,
      `aurora/src/lib/server/mock.ts`, `docs/api.md`):
      `ModelMetadata::accepts_video()` alongside `accepts_image()` for cores
      declaring `input_modalities` containing `"video"` (keeping video input
      strictly distinct from `/v1/videos` generation via `produces_video()`),
      exposes `supports_video_input` on `/v1/model/info` and `input_modalities`
      on `GET /api/metrics`, and displays a quiet `Video-In` indicator in Aurora
      model cards/hero and `chaldea top` (existing `32 MiB`
      `openai.max_body_bytes` default matches Helios).
- [x] **Core metadata & `reasoning_effort` vocabulary inspection (Flare `v0.7.9` / `#1336`)**
      (`uplink/src/catalog/mod.rs`, `uplink/src/catalog/types.rs`,
      `uplink/src/api/cores.rs`,
      `aurora/src/lib/components/catalog/CoresTab.svelte`,
      `aurora/src/lib/server/mock.ts`, `docs/api.md`): Read-scoped
      `POST /api/catalog/cores/describe` endpoint wrapping offline
      `flare inspect CORE --frontend --json` so Catalog Cores displays declared
      `reasoning_effort` values and default level alongside reasoning parser,
      deployments, and speech metadata (OpenAI `/v1/models` remains unchanged
      and arbitrary `reasoning_effort` passes through `:7979` verbatim).
- [x] **Multi-host and diffusion VMM GPU sleep/wake docs refresh (Flare `v0.7.9` / `#1268`, `#1314`)**
      (`docs/`, `TODO.md`): updated docs and checklists that previously
      described multi-host `Execution.async_transfers` or pure-diffusion
      `--sleep-on-idle` / `--wake-on-request` as unsupported (Uplink
      `control/ops.rs` and Command Builder permit them while keeping Level 1
      blocked on unified memory); 4-Spark hardware qualification remains
      tracked as open under [4-Spark Hardware Qualification (open)](#4-spark-hardware-qualification-open).
- [x] **Uplink `:7979` HTTP/2 gRPC Continuations (`flare.continuations.v1` for `flare code`, Flare `v0.7.9` / `#1294`, `#1336`, `v0.7.10` / `#1358`)**
      (`uplink/Cargo.toml`, `uplink/src/main.rs`, `uplink/src/openai/`):
      multiplex HTTP/1.1 and HTTP/2 (`h2c`) gRPC
      `flare.continuations.v1.ContinuationService` (`GetCapabilities`,
      `CreateContinuation`, `GetContinuation`, `DeleteContinuation`, streaming
      `Append`, and bidirectional `Session`) onto Uplink's `:7979` listener
      via `hyper-util` `server-auto` and opaque gRPC frame pass-through with
      minimal protobuf wire-tag peeking (zero `protoc` build dependency, full
      forward-compatibility with future proto fields, preserving `:7979`
      listener isolation and returning `grpc-status: 16` `UNAUTHENTICATED` on
      bad Bearer keys). Route `GetCapabilities`, `CreateContinuation`, and root
      `StartTurn` via optional `x-chaldea-model` gRPC metadata (falling back to
      `active_model_alias` or the sole active text group so unmodified remote
      `flare code` works out of the box) through `rank_targets`, opt-in
      wake-before-routing, and single-flight hotswap. Add a bounded,
      TTL-evicted in-memory `ContinuationRegistry` (never locked across
      `.await`) pinning follow-up `Append`, `StartTurn(parent_continuation_id)`,
      `GetContinuation`, and `DeleteContinuation` to the owning rank-0 replica
      (returning gRPC `NOT_FOUND` on restart/hotswap for transparent client
      re-hydration) and hold `ActiveStreamGuard` / `InflightGuard` across open
      `Session` and `Append` streams so idle unload and `fleet_down` cannot
      interrupt active turns or background prefills.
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

### v1.5.0

Ship `chaldea-gateway` — a dedicated Rust HTTP/1.1 + HTTP/2 `h2c` gRPC
inference gateway (`:3001`, sharing `crates/chaldea-prism` in a root Cargo
workspace with `uplink/`) with `rusqlite` WAL persistence, virtual keys,
model-ID prefixing, request/KV-reuse logging, and Prometheus observability —
supervised alongside SvelteKit/Node 24 Aurora (`:3000`) over a loopback admin
API while Uplink stays the stateless Spark-side router (no Uplink gateway
database or key store), paired with advisory placement previews and HyperFlare
`v0.7.11`/main integrations.

- [ ] **Root Cargo workspace, `crates/chaldea-prism`, and `rusqlite` gateway store**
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
- [ ] **Dedicated Rust HTTP/1.1 + HTTP/2 `h2c` gRPC listener (`:3001`), model-ID prefixing, and Aurora supervision**
      (`gateway/`, `aurora/server.ts`, `aurora/Dockerfile`,
      `aurora/docker-compose.yml`, `aurora/.env.example`, `/.dockerignore`):
      run `chaldea-gateway` on `:3001` (`hyper-util` `server-auto` with HTTP/2
      stream/header/read bounds, serving only `/health`, `/v1/*`, `/models*`,
      `/model/info`, `/tokenize`, `/v1/tokenize`,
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
- [ ] **Per-client virtual key minting and lifecycle** (`gateway/`,
      `aurora/src/routes/api/inference/keys/`): mint inference-only virtual keys
      (`sk-chaldea-vk_<id>_<secret>`) storing only a 32-byte SHA-256 secret
      digest verified in constant time (`ring::constant_time`) against an
      in-memory `RwLock<Arc<KeyMap>>` cache (zero SQL on the inference request
      path, zero locks held across `.await`) across both HTTP `/v1/*` and gRPC
      `flare.continuations.v1`. Accept `Authorization: Bearer` or `x-api-key`
      (Bearer takes precedence; gRPC returns `grpc-status: 16`
      `UNAUTHENTICATED`; `401`/`404` probes counted in Prometheus only and
      never queued to SQLite), reject Uplink static inference keys and control
      keys on `:3001`, support list/create (secret displayed once)/update/
      rotate/enable-disable/revoke, batch `last_used` updates in memory, and
      append every mutation to `gateway-audit.jsonl`.
- [ ] **Two-body zero-delay request/gRPC KV-reuse logging, Prometheus `/metrics`, and core Gateway UI**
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
- [ ] **Gateway cutover, remote `flare code` validation, and Uplink `:7979` isolation**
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
- [ ] **Placement preview and explicit wait reasons**
      (`uplink/src/control/ops.rs`, `uplink/src/openai/hotswap.rs`,
      `uplink/src/api/`, `aurora/src/routes/models/`, `aurora/src/lib/types.ts`,
      `aurora/src/lib/server/mock.ts`, `docs/api.md`): add a Read-scoped
      advisory placement preview endpoint and Aurora Models/Services indicators
      showing which node(s) would be selected and why, which holders/victims
      would be affected and how much memory could be reclaimed, and what is
      blocking or delaying a queued/rejected request (always rechecked
      atomically against fresh `ls` under `FleetLease` at execution time).
- [ ] **Orbit `Hello` version & identity telemetry (HyperFlare `#1398`)**
      (`uplink/src/orbit.rs`): parse optional `cli_version`, `self_update`,
      `roce_transport`, `os`, `arch`, and `instance_id` fields in `OrbitHello`
      for zero-SSH live per-node HyperFlare version parity, RoCE build checks,
      and agent restart detection.
- [ ] **Fast binary upgrades via `flare orbit update` (HyperFlare `#1398`, `#1409`)**
      (`uplink/src/flare_update/`): add an optional Release-binary channel
      alongside source builds so routine `flare` upgrades pull signed
      `flare-linux-arm64.tgz` + `SHA256SUMS` in seconds while keeping source
      builds for `selene`, `hyperflare-recipes`, and `main`.
- [ ] **Published core discovery via `flare models search --json` (HyperFlare `v0.7.11`, `#1383`)**
      (`uplink/src/catalog/`, `aurora/src/routes/catalog/`): add hardware- and
      TP-aware Hugging Face core search in Catalog backed by
      `flare models search --json`.

### v1.6.0

Harden the Aurora gateway with per-key governance, opt-in content capture,
catalog overrides, and Prometheus observability while evaluating hardware-proven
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
- [ ] **Model metadata overrides and provenance** (`gateway/`,
      `aurora/src/routes/models/`, `aurora/src/routes/api/inference/model-overrides/`):
      merge model metadata in strict precedence (`manual override` ->
      `observed/remembered` from Uplink `/v1/models` and `state/group-models.json`
      with `core` persisted since `v1.4.0` -> `recipe-inferred` -> `unknown`,
      never inventing context limits) and add override editing with provenance
      indicators on the Models page.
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
- [ ] **MCP gateway evaluation spike (off critical path)** (`docs/`): prototype
      either a single remote Streamable-HTTP MCP server proxied behind Aurora
      `/mcp` with per-key tool allowlists and audit logging, or a narrow
      admin-authorized Chaldea operations MCP server, to measure protocol,
      session, and SSRF scope before committing MCP to a release.
- [ ] **Prepared core rebuild (`ignition rebuild`, Flare `v0.7.10` / `#1278`)**
      (`uplink/src/catalog/`, `aurora/src/lib/components/catalog/CoresTab.svelte`):
      expose a single-host **Rebuild Core** action for signed payload cores
      carrying `PreparedWeightCatalog` so operators can re-target serving-profile
      parameters (`--max-concurrency`, `--prefill-chunk-size`, etc.) directly
      from the signed core without retaining the original HF source checkpoint,
      gated on upstream `hyperflare-recipes` implementing `Recipe.rebuild`
      callbacks.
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
