# Chaldea TODO

Design and the reasons behind it: [docs/design.md](docs/design.md). Uplink usage:
[uplink/README.md](uplink/README.md). Updated 2026-12-23.

## State

Chaldea is a single-operator Orbit control plane for Spark clusters: Uplink
(`uplink/`, Rust) owns cluster control, telemetry, OpenAI routing, catalogs,
Ignition, maintenance, and diagnostics; Aurora (`aurora/`, SvelteKit) is the
browser cockpit; `chaldea top` is the terminal cockpit.

- **Uplink:** health/ready (with process-unique `instance_id`), cluster/group
  control, start/stop/sleep/wake/switch/fleet-down, telemetry (Flare v0.7.5/v0.7.7
  Prometheus histograms & pressure counters, host/NVML, SSH peers, NUT UPS,
  native Orbit v7/v6 wire), OpenAI `:7979` router (LLM, stateful `/v1/responses`
  chaining/`GET`/`DELETE`, `Cache-Control: no-store`, images, videos,
  multi-model TTS/voices, tokenize, active-alias, hotswap, opt-in
  wake-before-routing, idle unload, gateway hooks), ComfyUI/auxiliary services,
  Quiet Hours, Astrolabe benchmarks (`output_dir`, sandboxed artifact downloads,
  per-request `timings`), catalogs/downloads, single- and multi-node Ignition,
  fleet maintenance, scoped API keys, validated Settings + webhook hooks +
  draft/saved `ntfy` testing + safe `POST /api/system/restart`, `last_crash`
  TTL/dismiss, self-metrics, TLS, and doctor/init/config with pre-existing
  config visibility.
- **Aurora:** server-side `/api` and SSE proxy (with attachment/security header
  forwarding), single-admin auth (plus `AURORA_DISABLE_AUTH`), all 9 Corona
  themes, Overview (including Request Latency & Pressure), Models (`--core-parameter`
  Command Builder, wake-before-routing visibility), Services, Benchmarks
  (`timings` view & artifact downloads), Catalog, System (Settings with webhook
  `[[gateway_hook]]` editor, draft/saved `ntfy` test, and Save & Restart Uplink),
  dismissible/auto-expiring alert banners & `last_crash` dismissal, mobile view,
  mock mode, and Docker Compose.
- **Verification:** **364 Rust tests** and **92 Aurora Node tests** pass
  (`cargo fmt`, `cargo clippy -D warnings`, `svelte-check`, Vite build,
  Prettier, release-metadata checks, and the Playwright smoke test).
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

- [ ] **Aurora UI visual declutter (80-20 hierarchy pass)**
      (`aurora/src/lib/components/FlareHeroCard.svelte`,
      `aurora/src/routes/models/+page.svelte`,
      `aurora/src/routes/services/+page.svelte`,
      `aurora/src/lib/components/CommandBuilderModal.svelte`,
      `aurora/src/lib/components/system/SettingsPanel.svelte`,
      `aurora/src/lib/components/system/FlareUpdatePanel.svelte`,
      `aurora/src/routes/catalog/+page.svelte`): eliminate nested rounded
      rectangles and colorful pill clutter while preserving every metric,
      control, and information hierarchy across all 9 Corona themes—cap card
      nesting at one outer container with hairline dividers/whitespace/
      typography inside, replace decorative colored badge clusters with quiet
      inline metadata (`·`-separated tabular text), and reserve saturated color
      strictly for live status indicators and primary actions.
- [ ] **Aurora Settings navigation and collapsible drawers**
      (`aurora/src/lib/components/system/SettingsPanel.svelte`): replace the
      long expanded settings wall with a left-side table-of-contents browsing
      bar (section list, unsaved/error count badges, quick jump/filter) and
      collapsible settings drawers collapsed by default (auto-expanding on
      selection, validation errors, or search matches).
- [ ] **Node 24 runtime and gateway TypeScript groundwork** (`aurora/Dockerfile`,
      `.github/workflows/ci.yml`, `.github/workflows/release.yml`,
      `aurora/package.json`, `aurora/tsconfig.gateway.json`): upgrade Aurora's
      Docker, CI, and TypeScript runtime (`@types/node` `^24`) to Node 24 LTS
      and add `tsconfig.gateway.json` (`erasableSyntaxOnly: true`,
      `noEmit: true`) verified in `pnpm check`, preparing for native TypeScript
      and built-in `node:sqlite` in `v1.5.0`.
- [ ] **`x-chaldea-group` response header on `:7979`** (`uplink/src/openai/`):
      emit the resolved serving Orbit group name in `x-chaldea-group` on proxied
      `:7979` responses so downstream gateways (including Aurora `:3001` in
      `v1.5.0`) record exact group attribution without guessing from aliases.
- [ ] **`ntfy` topic-path validation and error-body diagnostics**
      (`uplink/src/notify.rs`, `uplink/src/settings.rs`, `uplink/src/init/`):
      require a valid single-segment topic path on `notify.ntfy_url` (rejecting
      bare server-root URLs and trailing slashes, with a clear
      `https://ntfy.example/topic` placeholder/help hint), guard against an
      accidental leading `Bearer ` prefix in `notify.token`, and parse/surface
      a sanitized summary of `ntfy`'s JSON `error` field on non-2xx responses
      instead of discarding the response body.
- [ ] **`rustls` 0.23.49+ crypto provider & Dependabot grouping** (`#24`,
      `.github/dependabot.yml`): decide whether to migrate Uplink TLS from
      `rustls::crypto::ring::default_provider` (deprecated in `rustls 0.23.49`)
      to `aws-lc-rs` or keep `ring` explicitly; add Dependabot update `groups`
      in `.github/dependabot.yml` so lockfile PRs don't pile up individually.
- [ ] **Strip browser `Origin` and `Sec-Fetch-Site` on OpenAI proxy (Flare `v0.7.10` / `#1326`, breaking compatibility fix)**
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
- [ ] **Multi-host Ignition rendezvous authentication (Flare `v0.7.10` / `#1324`, breaking compatibility fix)**
      (`uplink/src/catalog/ignition.rs`, `uplink/src/catalog/ignition_runner.rs`,
      `uplink/src/init/doctor.rs`, `docs/operations.md`): Multi-host Ignition
      `v0.7.10` bumped `PROTOCOL` `6 -> 7` (requiring matching Ignition versions
      across all participating hosts) and requires a mode-`0600` >= 32-byte
      shared token file (`--checkpoint-token-file` / `[preparation]
      checkpoint_token_file`, default `~/.config/flare/agent.token`) on Rank 0
      and every peer before admitting `ignition export --ranks N --rendezvous
      ...` and `ignition join ...`. Generate an ephemeral 32-byte `0600` token
      per multi-node Ignition build, stage it atomically (`0600`) on Rank 0 and
      peer hosts with guaranteed cleanup on completion/cancel/drop, pass
      `--checkpoint-token-file <path>` to both `ignition export` and
      `ignition join` (matching `flare orbit prepare`), and add unit/fixture
      tests.
- [ ] **`flare plan` single-host serving-plan preview (Flare `v0.7.10` / `#1348`)**
      (`uplink/src/api/`, `uplink/src/control/`,
      `aurora/src/lib/components/CommandBuilderModal.svelte`,
      `aurora/src/lib/components/catalog/CoresTab.svelte`,
      `aurora/src/lib/server/mock.ts`, `docs/api.md`): add a Read-scoped
      `POST /api/groups/plan` (or `/api/catalog/cores/plan`) endpoint wrapping
      `flare plan CORE --offline --json` with validated Command Builder
      placement, memory, and policy flags (rejecting launch-only/peer flags and
      leaving trust stores, downloads, and listeners untouched), and add a
      **Preview Plan** action in Aurora's Command Builder (and/or Catalog Cores)
      displaying the chosen deployment, rejected candidates with reasons,
      per-rank pool bytes, estimated concurrency, and device KV token budget
      before launch (clearly scoped to single-host previews).
- [ ] **Native `video_url` input capability and badges (Flare `v0.7.9` / `#1316`)**
      (`uplink/src/prom.rs`, `uplink/src/openai/models.rs`, `uplink/src/tui/`,
      `aurora/src/lib/types.ts`, `aurora/src/routes/models/`,
      `aurora/src/lib/server/mock.ts`, `docs/api.md`): add
      `ModelMetadata::accepts_video()` alongside `accepts_image()` for cores
      declaring `input_modalities` containing `"video"` (keeping video input
      strictly distinct from `/v1/videos` generation via `produces_video()`),
      expose `supports_video_input` / `video_input` in `/v1/model/info` and
      `GET /api/metrics`, and display a `Video-In` badge in Aurora model cards
      and `chaldea top` (existing `32 MiB` `openai.max_body_bytes` default
      already matches Helios).
- [ ] **Core metadata & `reasoning_effort` vocabulary inspection (Flare `v0.7.9` / `#1336`)**
      (`uplink/src/catalog/`, `uplink/src/api/`,
      `aurora/src/lib/components/catalog/CoresTab.svelte`,
      `aurora/src/lib/server/mock.ts`, `docs/api.md`): add read-only local core
      metadata inspection wrapping `flare core describe` / `flare inspect` so
      Catalog Cores (and Command Builder) can display declared `reasoning_effort`
      values and default level alongside core capabilities for cores that declare
      them (OpenAI `/v1/models` remains unchanged and arbitrary
      `reasoning_effort` already passes through `:7979` verbatim).
- [ ] **Multi-host and diffusion VMM GPU sleep/wake docs & qualification refresh (Flare `v0.7.9` / `#1268`, `#1314`)**
      (`docs/`, `TODO.md`): update docs and checklists that still describe
      multi-host `Execution.async_transfers` or pure-diffusion `--sleep-on-idle`
      / `--wake-on-request` as unsupported (Uplink `control/ops.rs` and Command
      Builder already permit them while keeping Level 1 blocked on unified
      memory), and qualify both paths on 4-Spark hardware.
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

Aurora becomes the single HTTP inference gateway with virtual keys, optional
model-ID prefixing, and persistent SQLite request/usage logging while Uplink
stays the stateless Spark-side router (no Uplink gateway database or key store),
paired with advisory placement previews in Uplink and Aurora.

- [ ] **SQLite gateway store (`node:sqlite` + worker-thread writer)**
      (`aurora/gateway/`, `aurora/package.json`): adopt Node 24's built-in
      `node:sqlite` (zero native npm database dependencies) with WAL,
      `synchronous=NORMAL`, `busy_timeout`, `foreign_keys=ON`, a bounded page
      cache, incremental auto-vacuum, and numbered `PRAGMA user_version`
      migrations. Split `/data` (`AURORA_DATA_DIR`, mode `0700`; database and
      audit files `0600`) into `gateway.db` (virtual keys, settings),
      `gateway-logs.db` (request rows, hourly rollups), and
      `gateway-audit.jsonl`. Own writable database connections inside a
      dedicated `node:worker_threads` writer with a bounded queue and drop
      counter so inference never waits on logging; fail closed on startup if
      gateway is configured and database open or migration fails; document and
      verify WAL-safe online backup/restore using `node:sqlite` `backup()` or
      `VACUUM INTO`.
- [ ] **Dedicated raw HTTP inference listener (`:3001`) and model-ID prefixing**
      (`aurora/server.ts`, `aurora/gateway/`, `aurora/Dockerfile`,
      `aurora/docker-compose.yml`, `aurora/.env.example`): add a Node 24
      entrypoint running SvelteKit (`:3000`) and a separate raw `node:http`
      inference listener (`AURORA_INFERENCE_PORT`, default `3001`, outside
      SvelteKit session/CSRF/512 KiB limits; serving only `/v1/*`, `/models*`,
      `/model/info`, `/tokenize`, and `/health`, with `/api/*` returning `404`;
      graceful standby when `UPLINK_INFERENCE_URL` is unset) with coordinated
      graceful shutdown that drains active streams and flushes SQLite cleanly.
      Forward all `/v1/*` routes (Chat Completions, Completions, Embeddings,
      stateful Responses, Anthropic `/v1/messages` and `count_tokens`, Images,
      Videos with `Range`/`206` pass-through, Audio/TTS/voices, and
      `POST /v1/{*path}`) to `UPLINK_INFERENCE_URL` using a dedicated
      `UPLINK_INFERENCE_KEY` (never `UPLINK_API_KEY`), preserving safe client
      headers (`anthropic-version`, `anthropic-beta`, `range`, `if-range`,
      `content-type`, `accept`, `cache-control`, `x-chaldea-model`) and
      stripping `origin`/`sec-fetch-site` under a bounded `32 MiB` body ceiling
      (`AURORA_GATEWAY_MAX_BODY_BYTES`). Support configurable
      `AURORA_GATEWAY_MODEL_PREFIX` published on `/v1/models*` and
      `/v1/model/info`, accepting both prefixed and bare IDs on input (stripping
      one prefix before Uplink) and echoing the client's prefix form on JSON/SSE
      response `model` fields. Expose a loopback-only per-boot-token admin API
      bridged by session-authenticated SvelteKit `/api/inference/*` routes.
- [ ] **Per-client virtual key minting and lifecycle** (`aurora/gateway/`,
      `aurora/src/routes/api/inference/keys/`): mint inference-only virtual keys
      (`sk-chaldea-vk_<id>_<secret>`) storing only a SHA-256 secret digest
      verified in constant time against an in-memory key cache (zero SQL on the
      inference request path). Accept `Authorization: Bearer` or `x-api-key`
      (Bearer takes precedence), reject Uplink static inference keys and control
      keys on `:3001`, support list/create (secret displayed once)/update/
      rotate/enable-disable/revoke, batch `last_used` updates in memory, and
      append every mutation to `gateway-audit.jsonl`.
- [ ] **Persistent request logging, usage accounting, and core Gateway UI**
      (`aurora/gateway/`, `aurora/src/routes/gateway/`, `aurora/src/lib/types.ts`,
      `aurora/src/lib/server/mock.ts`): tee upstream responses without buffering
      or delaying streams to record request rows (`x-chaldea-request-id`,
      start/end timestamps, key snapshot, endpoint, protocol, requested/served
      model, `x-chaldea-group`, streaming flag, status/error code, duration,
      TTFT, prompt/completion/total/cached/reasoning tokens, byte counts, and
      media metadata) across Chat Completions (safely injecting
      `stream_options.include_usage = true` upstream and stripping the synthetic
      usage chunk when the client did not request it), Completions, Anthropic
      Messages (`message_start`/`message_delta`), Responses (`response.completed`
      / `response.incomplete`), Embeddings, and bounded non-stream JSON;
      maintain hourly rollups and raw-log retention pruning
      (`AURORA_GATEWAY_REQUEST_RETENTION_DAYS`). Ship initial **Gateway** UI
      pages (**Keys**, **Requests** with filters and keyset pagination, and
      **Overview / Usage** uPlot charts) in `v1.4.0`'s decluttered visual style
      with `AURORA_MOCK=1` parity and tests.
- [ ] **Gateway cutover and Uplink `:7979` isolation** (`docs/gateways.md`,
      `docs/operations.md`, `aurora/README.md`): document reverse-proxy routing
      (`/v1/*` to `:3001` with `X-Accel-Buffering: no`, long hotswap/media read
      timeouts, `Range`/`206` pass-through, and `>32 MiB` body limit; `/` and
      `/api/*` to `:3000`), rotate Uplink's static inference key into Aurora
      only, document firewalling Uplink `:7979` to the Aurora host (keeping
      `:7979` as operator break-glass only), and retire external inference
      gateway requirements.
- [ ] **Placement preview and explicit wait reasons**
      (`uplink/src/control/ops.rs`, `uplink/src/openai/hotswap.rs`,
      `uplink/src/api/`, `aurora/src/routes/models/`, `aurora/src/lib/types.ts`,
      `aurora/src/lib/server/mock.ts`, `docs/api.md`): add a Read-scoped
      advisory placement preview endpoint and Aurora Models/Services indicators
      showing which node(s) would be selected and why, which holders/victims
      would be affected and how much memory could be reclaimed, and what is
      blocking or delaying a queued/rejected request (always rechecked
      atomically against fresh `ls` under `FleetLease` at execution time).

### v1.6.0

Harden the Aurora gateway with per-key governance, opt-in content capture,
catalog overrides, and Prometheus observability while evaluating hardware-proven
multi-model Spark coexistence and prepared core rebuilds.

- [ ] **Per-key governance, allowlists, and quotas** (`aurora/gateway/`,
      `aurora/src/routes/api/inference/keys/`): enforce per-key **model
      allowlists** (rejecting dynamic aliases such as the active alias,
      `model_map` aliases, or group names for restricted keys unless explicitly
      allowlisted) and **endpoint category allowlists** (chat, responses,
      messages, count-tokens, embeddings, images, videos, audio; denying unknown
      paths for restricted keys). Enforce fixed UTC minute/day/month **request
      and token quotas** (warm-started from hourly rollups and settled in memory
      on completion with documented concurrent overshoot) and per-key
      **concurrency limits**, returning protocol-shaped `401`/`403`/`429` errors
      (OpenAI shape, or Anthropic shape on `/v1/messages`) with `Retry-After`
      without contacting Uplink.
- [ ] **Opt-in content capture and privacy controls** (`aurora/gateway/`,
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
- [ ] **Model metadata overrides and provenance** (`aurora/gateway/`,
      `aurora/src/routes/models/`, `aurora/src/routes/api/inference/model-overrides/`,
      optional `uplink/src/openai/`): merge model metadata in strict precedence
      (`manual override` -> `observed/remembered` from Uplink `/v1/models` and
      `state/group-models.json` -> `recipe-inferred` -> `unknown`, never
      inventing context limits), add override editing with provenance indicators
      on the Models page, and optionally persist the saved-group `core`
      identifier alongside Uplink's remembered model records so never-observed
      dormant groups can infer modality from recipes.
- [ ] **Gateway Prometheus metrics, alerting, and operator test playground**
      (`aurora/gateway/`, `aurora/src/routes/gateway/`): expose authenticated
      `/metrics` on `:3001` (`AURORA_METRICS_TOKEN`, disabled when unset) with
      bounded labels (`chaldea_gateway_requests_total`,
      `chaldea_gateway_request_duration_seconds`,
      `chaldea_gateway_ttft_seconds`, `chaldea_gateway_tokens_total`,
      `chaldea_gateway_media_requests_total`, `chaldea_gateway_active_streams`,
      `chaldea_gateway_log_dropped_total`, `chaldea_gateway_store_errors_total`)
      while keeping per-key breakdowns in SQLite. Add optional `ntfy` webhook
      alerts for gateway 5xx spikes, store/drop failures, and quota exhaustion.
      Add a simple **Prompt Library** and lightweight single-turn **Test
      Playground** routed server-side over loopback with an auto-provisioned
      internal virtual key and dormant-model hotswap confirmation (kept as an
      operator test console rather than a full multi-branch chat client).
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

Route HyperFlare's HTTP/2 gRPC transactional continuation service
(`flare.continuations.v1.ContinuationService`, landed in Flare `v0.7.9` /
`NVIDIA/hyperflare-inference#1294`, with `reasoning_effort` vocabulary on
`GetCapabilities` in `#1336` and ephemeral branch VRAM eviction in `v0.7.10` /
`#1358`) through Uplink and Aurora so remote coding agents (`flare code`) and
future continuation-backed chat clients gain virtual keys, model routing,
hotswapping, sticky replica pinning, and KV-reuse accounting.

- [ ] **Uplink `:7979` HTTP/2 gRPC multiplexing and model routing**
      (`uplink/Cargo.toml`, `uplink/src/openai/`): multiplex
      `flare.continuations.v1.ContinuationService` (`GetCapabilities`,
      `CreateContinuation`, `GetContinuation`, `DeleteContinuation`, streaming
      `Append`, and bidirectional `Session`) onto Uplink's `:7979` `axum`
      listener via `tonic` + `prost` over HTTP/2 (`h2c`), preserving Uplink's
      zero-SQLite router design and `:7979` listener isolation. Route
      `GetCapabilities`, `CreateContinuation`, and root `StartTurn` via an
      `x-chaldea-model` gRPC metadata header through `rank_targets`, opt-in
      wake-before-routing, and single-flight `ensure_hotswapped_group`, falling
      back to `active_model_alias` (or the sole active text group) when omitted
      so unmodified remote `flare code` clients work out of the box.
- [ ] **Uplink sticky `ContinuationRegistry` and lifecycle protection**
      (`uplink/src/openai/`): add a bounded, TTL-evicted in-memory
      `ContinuationRegistry` (mirroring `VideoJobRegistry` and `/v1/responses`
      affinity, never locked across `.await`) mapping `continuation_id` to
      `(group, rank0_url, instance_epoch)` so follow-up `Append`,
      `StartTurn(parent_continuation_id)`, `GetContinuation`, and
      `DeleteContinuation` always pin to the owning rank-0 Helios replica
      across `TP2 + TP2` or multi-group launches. Fail fast with gRPC
      `NOT_FOUND` when a continuation's recorded group has restarted or been
      hotswapped out so clients can transparently re-hydrate via
      `CreateContinuation`. Hold `ActiveStreamGuard` and `InflightGuard` across
      open `Session` and `Append` streams so `idle_unload_minutes`,
      `idle_return_group`, and `fleet_down` cannot interrupt an in-flight turn
      or background prefill.
- [ ] **Aurora `:3001` gRPC continuation gateway and KV-reuse telemetry**
      (`aurora/gateway/`, `aurora/src/routes/gateway/`, `docs/gateways.md`):
      expose and proxy `flare.continuations.v1.ContinuationService` over HTTP/2
      (`node:http2` / `@grpc/grpc-js`) on `:3001` with reverse-proxy `h2c`
      configuration guidance. Enforce Aurora virtual keys,
      `AURORA_GATEWAY_MODEL_PREFIX` stripping on `x-chaldea-model`,
      model/endpoint allowlists (`continuations` endpoint category), quotas,
      and concurrency limits. Record exact structured usage (`prompt_tokens`,
      `reused_tokens`, `output_tokens`, `ttft_ms`, and KV prefix reuse rate)
      directly from `TurnCompleted` and `AppendResponse` into `gateway-logs.db`,
      Prometheus metrics, and Gateway Overview/Requests views.
- [ ] **Remote continuation validation across hotswap and multi-replica clusters**:
      verify remote `flare code` running on a separate host through reverse-proxy
      TLS -> Aurora `:3001` -> Uplink `:7979` -> Helios on Spark nodes across
      cold hotswap, wake-before-routing, multi-replica sticky forks, and
      post-hotswap `NOT_FOUND` continuation re-hydration. Defer the chat WebUI
      placement decision (standalone `flare-chat` vs. Aurora-integrated `/chat`)
      until this gateway contract is live.
- [ ] **Multi-Uplink fleet support in centralized Aurora** (`aurora/gateway/`,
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
