# Chaldea TODO

Design and the reasons behind it: [docs/design.md](docs/design.md). Uplink usage:
[uplink/README.md](uplink/README.md). Updated 2026-12-21.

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
- [ ] **HyperFlare sleep/wake (Flare `v0.7.6` / `#996`, `#977`):** verify
      level-2 sleep/wake memory reclaim and CUDA graph preservation, sleep/level
      status, manual API/UI controls, `--wake-on-request`, `--sleep-on-idle`,
      pure-diffusion sleep/wake, and rejection of level 1/multi-host transfers.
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

- [ ] **`ntfy` topic-path validation and error-body diagnostics**
      (`uplink/src/notify.rs`, `uplink/src/settings.rs`, `uplink/src/init/`):
      require a valid single-segment topic path on `notify.ntfy_url` (rejecting
      bare server-root URLs and trailing slashes, with a clear
      `https://ntfy.example/topic` placeholder/help hint), guard against an
      accidental leading `Bearer ` prefix in `notify.token`, and parse/surface
      a sanitized summary of `ntfy`'s JSON `error` field on non-2xx responses
      instead of discarding the response body.
- [ ] **Aurora Settings navigation and collapsible drawers**
      (`aurora/src/lib/components/system/SettingsPanel.svelte`): replace the
      long expanded settings wall with a left-side table-of-contents browsing
      bar (section list, unsaved/error count badges, quick jump/filter) and
      collapsible settings drawers collapsed by default (auto-expanding on
      selection, validation errors, or search matches).
- [ ] **`rustls` 0.23.49+ crypto provider & Dependabot grouping** (`#24`,
      `.github/dependabot.yml`): decide whether to migrate Uplink TLS from
      `rustls::crypto::ring::default_provider` (deprecated in `rustls 0.23.49`)
      to `aws-lc-rs` or keep `ring` explicitly; add Dependabot update `groups`
      in `.github/dependabot.yml` so lockfile PRs don't pile up individually.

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
