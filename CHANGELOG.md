# Changelog

All notable changes to Chaldea are documented in this file. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Release-specific upgrade notices and short highlights live under
[docs/release-notes/](docs/release-notes/). The release workflow injects the
matching `docs/release-notes/<tag>.md` file into the GitHub Release body when a
tag is published.

## [1.4.0] - 2026-12-26

### Added

- **Uplink `:7979` HTTP/2 (`h2c`) gRPC Continuations (`flare.continuations.v1`):**
  multiplexes HTTP/1.1 `/v1/*` and HTTP/2 cleartext (`h2c`) gRPC
  `ContinuationService` (`GetCapabilities`, `CreateContinuation`,
  `GetContinuation`, `DeleteContinuation`, streaming `Append`, and
  bidirectional `Session`) onto `:7979` via `hyper-util` `server-auto` with
  opaque 5-byte gRPC frame pass-through and minimal protobuf wire-tag peeking
  (zero `protoc` dependency), `x-chaldea-model` metadata routing (falling back
  to `active_model_alias` or the sole active text group), a bounded TTL-evicted
  `ContinuationRegistry` pinning follow-up calls to the owning rank-0 replica,
  `ActiveStreamGuard`/`InflightGuard` protection across open streams,
  `x-chaldea-group` response metadata, and HTTP/2 concurrency (`256`), header
  (`64 KiB`), and initial-read (`30s`) limits.
- **Single-host `flare plan` serving-plan preview (`POST /api/groups/plan`):**
  Read-scoped endpoint wrapping offline `flare plan CORE --offline --json` with
  local and remote path-containment enforcement, parsing upstream
  `deployment_candidates`, `ranks[].estimated_cache_and_pool_bytes`,
  `estimates.cache.device_pools`, `memory_class`, and `concurrency_reason`,
  paired with Aurora Command Builder's **Preview Plan** panel and
  `--memory-limit` hints (`96G`, `-16G`, `0.85`, `greedy`).
- **Offline core metadata & `reasoning_effort` inspection (`POST /api/catalog/cores/describe`):**
  Read-scoped endpoint wrapping offline `flare inspect CORE --frontend --json`
  with local/remote path containment and `--unverified` multi-deployment
  fallback discovery, exposed via the **Specs** action in Aurora Catalog Cores
  to display declared `reasoning_effort` levels, default level, deployments,
  reasoning parser, and speech metadata without loading weights into VRAM.
- **Native `video_url` input capability (`Video-In`):** `ModelMetadata::accepts_video()`
  exposes `supports_video_input` on `/v1/model/info` and `input_modalities` on
  `GET /api/metrics`, displaying quiet `Video-In` indicators in Aurora
  Overview/Models and `chaldea top` distinct from `/v1/videos` generation.
- **Aurora Settings left-side TOC & collapsed-by-default drawers:** replaces the
  expanded Settings scroll wall with a sticky left-side section TOC
  (`Filter settings…`, unsaved/error indicators, `Expand all`/`Collapse all`,
  mobile search + section jump bar) and hairline-separated collapsible drawers
  collapsed by default that auto-expand on selection, validation errors, or
  search matches.
- **Saved-group `core` provenance in `state/group-models.json`:** persists
  `core: Option<String>` alongside remembered model records so dormant saved
  groups retain core provenance across restarts.
- **Operator setup guides (`docs/guides/`):** step-by-step walkthroughs for
  Getting Started, Inference Clients & remote `flare code`, Models / Preview
  Plan / Ignition, Alerts / Quiet Hours / UPS, and Fleet Maintenance / Services
  / Backups, linked directly from `README.md`.
- **Aurora sidebar changelog link and global keyboard focus outlines:** the
  sidebar version badge opens `CHANGELOG.md` on `main` in a new tab while
  keeping its version-mismatch highlight and tooltip; global `:focus-visible`
  outlines cover links, buttons, and form controls (with crimson focus cues for
  `aria-invalid="true"` fields).

### Changed

- **Aurora 80-20 UI visual declutter across all routes:** eliminates nested
  rounded rectangles and decorative pill clusters across Overview
  (`FlareHeroCard`, `NodeCard`, header action bar), Models (flat canvas OpenAI
  Router strip, hidden disabled gateway hooks, single-border group cards, flat
  `CommandBuilderModal`), Services, Catalog (`CoresTab`, `RecipesTab`,
  `DownloadsStorageTab`, `CoreInspectorCard`, `IgnitionValidatorCard`,
  `IgniteSlotCard`), System (underline tabs, scoped Fleet Liveness Strip,
  `SettingsPanel`, `FlareUpdatePanel`, `DoctorToolsPanel`, `QuietHoursPanel`,
  `FleetMaintTab`, `StandalonePowerCard`, `PowerUpsPanel`, `AuditConfigPanel`),
  Benchmarks (`BenchmarkReportView`), `PaginationBar`, `UPlotChart` empty
  state, and sticky desktop sidebar (`+layout.svelte`), preserving all metrics,
  controls, and 9-theme Corona parity.
- **Node 24 LTS runtime & Dependabot grouping:** upgraded Aurora Docker, CI,
  Release, and `@types/node` to Node 24 LTS, bumped `rustls` to `0.23.49` with
  explicit `ring` provider (avoiding `aws-lc-sys` C/CMake dependencies on ARM64
  Sparks), and grouped weekly Dependabot updates per ecosystem in
  `.github/dependabot.yml`.
- **HyperFlare `v0.7.9`/`v0.7.10`/`v0.7.11` documentation refresh:** updated
  multi-host/diffusion VMM GPU sleep/wake docs, `flare code --url` mDNS-only
  discovery notes, post-`v0.7.11` chat-template mark patch notes, and
  `[updates] auto = false` guidance for `install.sh`-managed Sparks.

### Fixed

- **HyperFlare `v0.7.10` browser `Origin` / `Sec-Fetch-*` compatibility:**
  strips `origin` and `sec-fetch-*` headers on `:7979` before forwarding HTTP
  requests to LAN Helios (preventing fail-closed `403 Forbidden` responses for
  browser-based OpenAI clients), and adds validated `--allow-origin` support in
  Command Builder for direct Helios access.
- **Multi-host Ignition `PROTOCOL 7` rendezvous authentication:** generates an
  ephemeral 32-byte mode-`0600` checkpoint token per multi-node Ignition build,
  stages it via private `mktemp` (`0700` dir / `0600` file) over SSH `stdin` on
  Rank 0 and peer Sparks with guaranteed cleanup on completion/cancel/drop, and
  passes `--checkpoint-token-file` when supported by the installed `ignition`
  binary.
- **`ntfy` topic-path & Bearer-prefix validation and error diagnostics:**
  rejects bare server roots, trailing slashes, and leading `Bearer ` prefixes
  in Settings/draft input (while normalizing hand-edited tokens at runtime),
  and parses/surfaces a sanitized, secret- and topic-redacted summary of
  `ntfy`'s JSON `error` field on non-2xx responses.
- **Rust 1.101 Clippy compatibility:** resolved `clippy::unnecessary_lazy_evaluations`
  on float-division `.then(...)` calls in `uplink/src/bench/report.rs`.

## [1.3.0] - 2026-12-21

### Added

- **End-to-end `ntfy` configuration testing:** Admin-scoped
  `POST /api/settings/notify/test` tests `draft`, `saved` (`uplink.toml` +
  `uplink.env`), or `runtime` notification settings without restarting Uplink,
  reporting redacted target URLs, tested source, and latency with audit
  logging. Aurora's Settings **Send Test** button automatically tests unsaved
  form drafts or saved settings; `chaldea init`, `chaldea config`, and
  `chaldea doctor --test-notify` expose the same test-push workflow.
- **Safe Uplink restart and reconnect from Aurora Settings:** `GET /api/health`
  and `GET /api/ready` expose a process-unique `instance_id`; Admin-scoped
  `POST /api/system/restart` gates on active `FleetLease` holders, `:7979`
  streams, video jobs, and hotswaps (`409` with `busy` details unless
  `force: true`) and restarts supervised systemd or detached daemons (`202`).
  Aurora Settings adds **Save & Restart Uplink**, **Restart Uplink Now**,
  busy-workload force confirmation, automatic `/api/health` reconnection
  polling, and a post-restart one-click **Send Test Notification** action when
  notification keys changed.
- **Webhook `[[gateway_hook]]` editing in Settings:** `GET`/`POST /api/settings`
  and Aurora **System → Settings** expose a dedicated **Gateway Hooks** editor
  for `kind = "webhook"` hooks (`name`, `enabled`, `url`, `method`, `payload`,
  `timeout_seconds`, write-only `token`/clear) while keeping `kind = "command"`
  hooks, `token_env`, `headers`, and `header_envs` config-file-only, displaying
  read-only badges, and preserving them automatically on save.
- **Pre-existing config visibility in `chaldea init` and `chaldea doctor --fix`:**
  rerunning `chaldea init` (upgrade, `--yes`, `--force`) or `chaldea doctor --fix`
  prints a secret-redacted summary of existing non-default `uplink.toml`
  settings before prompting or writing, and interactive `chaldea init --force`
  requires explicit overwrite confirmation.
- **Configurable Astrolabe artifact directory and safe downloads:**
  `[astrolabe].output_dir` (exposed alongside `astrolabe.timeout_seconds` in
  Settings; `astrolabe.program` remains config-file-only) defaults to
  `<state_dir>/benchmarks/artifacts` and isolates `astrolabe` execution via
  `Command::current_dir`. Generated artifacts are recorded on benchmark runs,
  pruned under `retention.benchmark_*` for the default directory, downloadable
  as sandboxed attachments via `GET /api/benchmark/artifacts/{name}` (with
  Aurora proxy attachment/security header forwarding and compact download
  buttons in Aurora Benchmarks), and detectable/movable from `$HOME` via
  `chaldea doctor` / `doctor --fix`.
- **Optional per-request benchmark `timings`:** Astrolabe reports carrying
  per-request `timings` objects populate `parsed.timings` (sample count plus
  prefill/decode mean, p50, p95 ms and tok/s) across `/api/benchmark`, Aurora's
  benchmark report view, and `chaldea top`.
- **Dismissible and auto-expiring Aurora banners & `last_crash` lifecycle:**
  shared `AlertBanner` component with hover/focus-paused auto-hide, manual
  dismiss across Aurora panels/toasts, signature-keyed dismissal for
  backend-state errors, 24-hour TTL and auto-clear on group restart for
  `last_crash`, and Control-scoped `POST /api/groups/crash/dismiss`.
- **HyperFlare v0.7.7 vLLM-parity request histograms & pressure telemetry:**
  parse and summarize queue/prefill/decode/inference/E2E latency, TTFT/TPOT/ITL,
  prompt/computed/generated/`max_tokens`/choice sizes, preemptions, output-limited
  completions, prefix-cache token lookup/reuse hit rates (cumulative and live
  delta), parked requests, and per-reason admission rejections on
  `GET /api/metrics` (`detail.request_metrics`), `GET /api/metrics/prometheus`
  (`chaldea_flare_request_*`, `chaldea_flare_parked_requests`,
  `chaldea_flare_admission_rejections_total`,
  `chaldea_flare_prefix_cache_token_hit_rate`), Aurora's `FlareHeroCard`
  (**Request Latency & Pressure**), and `chaldea top`.
- **Stateful HTTP `/v1/responses` affinity & `Cache-Control: no-store` pass-through:**
  bounded process-local response-ID affinity registry (`1024` entries, `3600`s
  idle TTL) capturing IDs from both buffered JSON and zero-delay SSE streams on
  `POST /v1/responses`, pinning `previous_response_id` chains (including
  model-less chaining and `active_model_alias` rewriting) plus authenticated
  `GET`/`DELETE /v1/responses/{id}` to the owning rank-0 replica, with
  verbatim `Cache-Control: no-store` forwarding across `:7979` inference routes.
- **Structured `--core-parameter` Command Builder support:** validated
  `core_parameters` (`[{ name, value }]`, max 64 entries, safe ASCII names,
  finite FP32 values, last-wins sorted deduplication) on `OrbitRunSpec`,
  `POST /api/groups/build-command`, `POST /api/groups/launch`, Aurora's
  Command Builder modal, and the mock backend (while blocking
  `--core-parameter` in `extra_args`).
- **Multi-model TTS `/v1/audio/voices` routing:** select the target TTS
  endpoint via `?model=<model-or-group>` (stripped upstream),
  `X-Chaldea-Model` header (stripped upstream), or multipart `model` form field
  on `POST /v1/audio/voices`, preserving single-endpoint omitted-model fallback
  and clear `404`/`400` diagnostics across multiple replicas.
- **Opt-in Uplink-managed wake-before-routing (`[openai.hotswap].wake_sleeping_groups`):**
  prefers awake replicas first and coordinates single-flight per-group
  `flare orbit wake` with caller coalescing and Quiet Hours/UPS/`max_waiters`/
  `FleetLease` guards before forwarding `:7979` inference requests (excluding
  non-mutating `/tokenize`), exposed in Settings, `GET /api/gateway`, and
  `/api/self-metrics` (`wakes_succeeded`, `wakes_failed`, `wakes_coalesced`).
- **Expanded endpoint & fault-injection test coverage:** injectable Hugging Face
  probe tests verifying `POST /api/catalog/ignition/validate` returns
  `architecture_match` and `ambiguous_architecture` with `ignitable: false`; a
  dual same-name launch `fake-flare` fixture verifying `GET /api/groups` reads
  `sleeping` and `sleep_level` strictly from the selected launch ID;
  deterministic power-path fault-injection and negative-assertion matrices
  across `ups.rs`, `quiet_hours.rs`, and `services.rs` (stale NUT data, power
  flickers, malformed/non-finite NUT variables, active inference, lease
  contention, and exhaustive `lifecycle_words` / local-and-remote node wrapping
  across all drivers); and Aurora mock contract-shape tests verifying payload
  parity across `aurora/src/lib/server/mock.ts`, `aurora/src/lib/types.ts`, and
  Uplink wire schemas.

### Changed

- **Single-pass settings validation:** `save_with_comments` distinguishes
  configuration validation errors (`400`) from I/O write failures (`500`) and
  returns the parsed config report directly, eliminating duplicate pre-render
  serialization and parsing in `POST /api/settings`.
- **Aurora mock & type tightening:** made `OpenAiRouterStatus.hotswap`
  non-optional in `aurora/src/lib/types.ts`, unified the Aurora mock's parallel
  log subscriber/closer maps, and parsed each mock HTTP request body once
  instead of cloning and re-parsing.
- **`orca-update-server` release links:** `uplink/examples/orca-mgmt/orca-update-server`
  now prints the GitHub release-notes URL when `orca-server` is already up to
  date and includes both the release-notes URL and a GitHub tag-compare URL
  (`v<current>...<latest>`) in the upgrade summary before prompting to install.

### Fixed

- **Power-path safety hardening:** `ups.rs` rejects non-finite or out-of-range
  NUT numeric variables (`battery.charge`, `ups.load`, `battery.runtime`,
  `ups.realpower.nominal`, voltages) instead of saturating to `0`/`100`,
  preventing false low-battery triggers on corrupted telemetry;
  `quiet_hours.rs` defers unattended scheduled unloads of running Flare groups
  when `force_after_drain = false` and the live metrics stream is stale or
  offline so active inference is not interrupted blindly; `services.rs` rejects
  blank `argv[0]` values in `command` service validation, `lifecycle_words`,
  and local/remote command and log wrappers.
- **Aurora mock wire-contract parity:** aligned mock `/api/health`,
  `/api/groups`, `/api/metrics`, and `/api/gateway` payloads with Uplink's live
  wire schema (including `saved`, `retained`, `unreachable`, `uptime_seconds`,
  `comfy`/`services` metrics fields, and strict health fields).

## [1.2.0] - 2026-12-18

### Added

- **Streaming TTS and voice cloning on the `:7979` OpenAI router:**
  `POST /v1/audio/speech`, `GET`/`POST /v1/audio/voices`, and
  `DELETE /v1/audio/voices/{id}` with omitted-model auto-routing, active alias
  and dormant hotswap routing, WAV/PCM/FLAC and `stream_format: "sse"`
  pass-through, `X-Audio-Sample-Rate` / `X-Audio-Channels` preservation, and
  multipart voice uploads. Capability metadata exposes `audio_speech` and
  `mode: "audio_speech"`; Aurora and `chaldea top` show `TTS`/`Audio` badges;
  the Command Builder emits `--audio-voices-dir`.
- **vLLM-compatible `POST /tokenize` proxy:** root-level tokenizer passthrough
  with router auth, raw `prompt` or chat `messages`, `return_token_strs` and
  chat prompt options, explicit model/alias routing, sole-active-text
  auto-selection, and no cold hotswap for dormant models.
- **Helios GPU sleep and wake:** Control-scoped
  `POST /api/groups/{name}/sleep` (`auto|1|2`, `timeout_seconds`) and
  `POST /api/groups/{name}/wake` on `:7575`, with GB10 unified-memory level-2
  selection, `flare_sleeping` / Orbit `sleeping` / `sleep_level` telemetry,
  `SLEEPING` badges and controls in Aurora and `chaldea top`, Command Builder
  `--sleep-on-idle`, `--sleep-on-idle-level`, and `--wake-on-request` flags,
  and `[openai.hotswap].idle_unload_action = "sleep"`.
- **Orbit fabric diagnostics:** opt-in read-only `chaldea doctor --fabric
  [MODE]` (`ring|chain`, optionally with `proxy` and/or `switch-only`) and
  Control-scoped, single-flight `POST /api/doctor/fabric` for `flare orbit
  discover` / `check`; Chaldea never passes `--write`.
- **HyperFlare v0.7.5 metrics:** parse and display request/reserved KV-page
  gauges, KV cache usage ratio, cached pinned/idle KV pages, and Linux
  `process_*` series in `/api/metrics`, Aurora Overview, and `chaldea top`.
- **Native Diffusers Ignition validation:** match `model_index.json`
  `_class_name` against recipe checkpoint pipeline classes (not text
  `architectures`), report ambiguous matches without allowing Ignition, and
  verify per-request `timings` pass-through on the OpenAI router.
- **Validated settings surface:** Admin-scoped `GET/POST /api/settings` and
  Aurora **System → Settings** with a grouped `uplink.toml` whitelist
  (OpenAI router/hotswap, notifications, Quiet Hours, UPS, retention, catalog
  paths and editable recipe/core source tables, SSH telemetry, cluster
  settings), type/range/enum/path validation, write-only secrets, redacted
  responses, comment-preserving atomic `0600` writes plus `.bak`, audit entries
  naming only changed keys, restart notices, and a test notification action.
  Executable paths and environment-variable selectors (`notify.token_env`,
  `catalog.hf_program`) remain config-file-only.
- **Comment-preserving `chaldea init` feature groups:** optional OpenAI Router
  & Hotswap, Notifications, Quiet Hours, UPS, Flare Update, and Retention
  groups with recommended defaults and overrides. Upgrades merge through
  `toml_edit` without losing comments or formatting and keep the `0600`
  `.bak`; `notify.token_env = "CHALDEA_NTFY_TOKEN"` is backed by `uplink.env`.
- **Live persisted idle-unload override:** `POST /api/gateway/idle-unload`
  stores `idle_unload_minutes` under `state/openai-idle-unload.json` (`0600`)
  or clears it, applies on the next watchdog tick without restart, and is
  exposed on the Models gateway bar.
- **Aurora sidebar version badge:** shows the running Chaldea version and
  highlights a mismatch between Aurora and Uplink with a tooltip.
- **Companion tool self-updaters and links:** native `hf update` and
  `astrolabe update` support with `uv`/`pipx`/`cargo` fallbacks, project
  repository hyperlinks, and disabled upgrade actions when already current.
- **Flare update log lifecycle:** finished `JOB #N LOGS` panes auto-collapse
  five minutes after completion; `POST /api/flare-update/clear` and the Clear
  button remove finished job logs while preserving the job id counter and
  parity report.
- **Catalog core update state:** FLARE core variants record downloaded commit
  hashes and render green `up_to_date` or amber `update_available` states with
  an Update action.
- **Live Logs drawer Clear button:** operation-log clearing uses the monotonic
  `log_seq` cursor; group/service reconnect filtering is best effort: after the
  replay goes quiet (no new line for 500 ms, or at most 3 s after its first
  line), lines up to the last cleared lines are dropped; if those lines are no
  longer in the replay, the replay is shown in full.
- **Release-note injection:** the release workflow prepends
  `docs/release-notes/<tag>.md` to generated GitHub Release notes.
- **Path-migration warning in `chaldea update`:** post-update hints detect
  legacy HyperFlare, FLARE-core, or ComfyUI paths in `uplink.toml`, persisted
  Flare-update state, on-disk checkouts, or an outdated
  `chaldea-flare-update` helper and print the new default locations with the
  `chaldea doctor --fix` refresh step. `chaldea doctor` also reports a
  `path_migration` check so first-hop upgrades surface the same warning.
- **Release metadata guard:** CI and the release workflow verify matching
  versions in `uplink/Cargo.toml`, `uplink/Cargo.lock`, and
  `aurora/package.json`, a matching `CHANGELOG.md` section, and (on tags) a
  matching `v<version>` tag plus non-empty `docs/release-notes/<tag>.md`.
- **Aurora mock doctor parity:** `POST /api/doctor/fabric` now returns mock
  `fabric-discover` / `fabric-check` rows and warns on invalid modes.

### Changed

- **Default paths moved:** `[flare_update].core_dir` / `recipes_dir` /
  `diffusion_recipes_dir` now default under `~/hyperflare/repos/` (was
  `~/data/projects/`), `[catalog].cores_dir` defaults to
  `~/hyperflare/flare-cores` (was `~/flare-cores`), and ComfyUI docs/examples
  use `~/ComfyUI` (was `~/data/projects/ComfyUI`). See the v1.2.0 upgrade
  notice for migration details.
- **Core fingerprinting:** `model.safetensors.index.json` is stream-hashed in
  full and validated with a streaming JSON parser; `.cache/huggingface`
  metadata and lock entries no longer count toward completeness; cross-Spark
  mismatch diagnostics include exact byte counts when rounded labels collide.
- **Companion tool upgrades:** `hf` uses native `hf update` when the binary is
  v2.0.0+ from the standalone installer, and `astrolabe` uses native
  `astrolabe update` when v0.1.2+, falling back to existing package-manager
  commands where applicable.
- **Dependency updates:** `toml` 1.2, `sha2` 0.11.3, `rcgen` 0.14.12, `clap`
  4.6.10, and `rustls-pki-types` 1.16.0 (with the config parser adapted to the
  `toml` 1.2 deserializer).
- **Test and mock maintainability:** the Aurora mock server and OpenAI router
  tests are split into focused modules, including the audio speech/voice suite;
  the Aurora settings fixture is checked against the Uplink view by a parity
  test. A Playwright smoke test covers Aurora Settings validation, sleep/wake,
  group-log replay filtering (cleared lines stay absent and fresh output stays
  visible after reconnect), and finished Flare-update log auto-hide against the
  mock server, and a Prettier gate covers Aurora `src`/`e2e` files (legacy
  files are listed in `.prettierignore`).

### Fixed

- Large NVFP4/MoE `model.safetensors.index.json` files no longer hit a 32 MiB
  failure cap or trigger false `Incomplete` / `scan truncated` diagnostics.
- Healthy cores whose `.cache/huggingface/download/` exceeds the entry scan
  budget are no longer flagged incomplete; only `.incomplete` / `.part`
  markers count.
- Cross-Spark size mismatches no longer hide byte differences when GiB labels
  round to the same value.

### Upgrade notes

v1.2.0 changes default HyperFlare, FLARE-core, and ComfyUI paths. Deployments
that rely on the previous defaults must move directories or set explicit paths
before upgrading. See [docs/release-notes/v1.2.0.md](docs/release-notes/v1.2.0.md)
for the full table and migration guidance.

Aurora's single-admin trust model is unchanged: every authenticated Aurora
session can use the server proxy for Admin-scoped Uplink endpoints, including
Settings writes. See the v1.2.0 release notes for the multi-user follow-up.

## [1.1.1] - 2026-12-15

### Added

- **Models page favorites and compact rows:** persisted star/pin ordering and
  a slim hidden-card row toggled with an eye button while keeping `:7979`
  hotswap active.
- **uPlot cursor tooltip:** cursor-following timestamp and per-series values on
  all Aurora charts, with edge auto-flipping.
- **Rich download progress:** active repository/revision/path header, parsed
  files/percent/ETA/throughput progress bar, collapsible raw log, five-minute
  post-completion visibility with manual dismiss, and an active-download pill.
- **Catalog UX:** Hugging Face model-card hyperlinks, dismissible inspector
  errors, and local NVMe core path resolution with steering-sidecar filtering
  and an empty default Group Name.
- **Better diagnostics:** cross-Spark mismatch reports resolve deployment
  paths to parent model/core names and include per-node byte sizes.
- **Companion tools upgrade state:** Upgrade buttons are hidden/disabled for
  already-current tools.

### Changed

- Fleet HyperFlare updates can run while auxiliary services such as
  `orca-server` are active; only running Flare models, active Ignition builds,
  and benchmarks block them.
- Matching upstream HyperFlare update URLs fetch from `origin` directly so
  `git status` stays current instead of reporting ahead/behind drift.
- Controller-only `hf download` / local `flare download` jobs no longer hold
  `FleetLease` for their lifetime, keeping start/stop/switch/hotswap and
  benchmarks available during downloads; `orbit push` and relocation still
  hold the lease.
- Raised the MoE `model.safetensors.index.json` metadata cap from 2 MiB to
  32 MiB and stopped `.cache/huggingface/download/` metadata counts from
  exceeding the scan budget.

### Fixed

- Overview hero card ignores stopped groups and follows the actively
  starting/serving group during hotswap and switch.
- Launch logs continue past `--detach` through `flare orbit attach` during
  loading.
- Hardened tool upgrade routes, download exclusion and race handling,
  maintenance lease re-checks, Ignition active-download guards,
  `chaldea-flare-update` refspec fetching, and helper origin tracking.
- Service `log` paths reject traversal, non-absolute paths, and sensitive
  credential/secret locations; HTTP service registration rejects `log`,
  `start`, `stop`, and `pid_file` fields.
- Self-update checks install ownership before fetching or merging while
  preserving the up-to-date no-op path.
- Aurora download progress parsing, single SSE stream, dismissal state, uPlot
  tooltip coordinates/lifecycle, and mock parity corrected.
- Aurora arm64 Docker builds run the SvelteKit stage on `BUILDPLATFORM` to
  avoid a QEMU Rolldown deadlock.

## [1.1.0] - 2026-12-14

### Added

- **CLI conveniences:** `chaldea restart`, `chaldea logs [-f] [-n N]`, and
  `chaldea openai keygen [--write-env]`.
- **OpenAI router controls:** `[openai].active_model_alias` for routing
  background clients to the currently loaded model without triggering
  hotswap, hotswap caller provenance (`client_ip`, `forwarded_for`,
  `user_agent`, `path`) in logs and audit records, `[gateway_hook.header_envs]`
  loaded from `uplink.env`, quieter routine `GET` request logs, and
  serving-first `/v1/models` ordering.
- **Expanded onboarding and diagnostics:** `chaldea init`, `chaldea doctor`,
  and `chaldea config` cover `[openai]`, `[openai.hotswap]`,
  `[[gateway_hook]]`, `[quiet_hours]`, `[ups]`, `[flare_update]`, and
  `[[service]]`; generated systemd units bake in
  `EnvironmentFile=-%h/.config/chaldea/uplink.env`; re-running `chaldea init`
  preserves valid TLS certificates and directs operators to `chaldea restart`
  plus Aurora CA refresh when rotating them.
- **First-class `orca-server` management:** installed vs. latest release
  detection, one-click upgrade, and existing stopped/restarted state handling.
- **Aurora filtering, sorting, and pagination:** search, filter chips, sort
  controls, and a reusable `PaginationBar` across Models, Catalog, and
  Services.
- **Continuous launch logs:** live `flare orbit attach` output during loading
  until serving, failure, or cancellation.
- **Live SSE streams and audit filters:** `/api/operation/stream`,
  `/api/benchmark/stream`, `/api/audit/stream`, and category/event filtering
  on `/api/audit`.
- **Fleet operations:** on-demand `POST /api/cluster/purge`,
  `POST /api/notify/test`, additional ntfy triggers (download complete/failed,
  maintenance ready, debounced thermal throttling), ConnectX-7 RDMA link
  state/speed in host telemetry, and `GET /api/cores/local`,
  `POST /api/cores/remove`, `POST /api/cores/gc` for official Flare core-cache
  cleanup.
- **Maintenance UI polish:** four-Spark liveness strip, upgrade logs placed
  below the active updater with auto-collapse and clear action, post-reboot
  `boot_id` clearing of stale `needs_reboot`, verify defaults covering recipe
  and diffusion SHAs, and collapsed repeated parity mismatch warnings.

### Changed

- Core fingerprinting handles HF Hub cache directories (`blobs`, `xet`, `tmp`)
  and `models--<org>--repo/snapshots/<rev>/` with contained symlink
  resolution and `.incomplete` blob detection.
- Overview hero card excludes stopped groups and tracks the active group.

### Fixed

- HF cache symlink handling, `uplink.env` loading, detached `orca-server`
  upgrade cleanup, and Aurora UI/mock parity.

## [1.0.0] - 2026-12-14

Initial public release.

### Added

- **Uplink (`chaldea` binary):** Axum HTTP/SSE API over HyperFlare Orbit with
  health/readiness, cluster/groups/metrics, start/stop/switch/fleet-down,
  operation status and cancellation, audit trail, scoped and expiring API
  keys, native TLS, and native encrypted Orbit v7/v6 wire-protocol fallback
  for stock upstream HyperFlare.
- **Telemetry:** direct rank-0 `/v1/models` and Prometheus `/metrics`
  scraping (step latency, MTP depths, CUDA graphs, prefix cache, dynamic
  Engram/PLE and KV-codec metrics), local `/proc`/`hwmon`/NVML/RDMA sampling,
  multiplexed SSH peer telemetry, NUT UPS monitoring, and the authenticated
  `GET /api/metrics/prometheus` exporter.
- **Unified `:7979` OpenAI router:** LLM completions/embeddings/responses,
  diffusion `/v1/images/*`, async `/v1/videos*` with sticky rank-0 routing,
  multipart I2V and HTTP `Range` streaming, multi-replica load balancing and
  failover, on-demand dormant-model hotswap, persisted model registry, idle
  auto-unload, and outbound gateway sync hooks.
- **Topology-aware placement and auxiliary services:** ring/chain/switched
  placement solver, multi-node services (`docker`, `systemd`, `command`,
  `monitor`; `comfy`, `http`, `tcp` kinds), ComfyUI/full-stack control, and
  on-demand `orca-server` TCP service support.
- **Catalog, downloads, and Ignition builder:** static recipe parsing,
  HF FLARE core discovery and inspector, two-tier cold/hot storage, allowlisted
  `hf download` / `flare download` / `orbit push` jobs with SSE progress,
  dry-run destructive-operation previews, and single-node, multi-node, and
  parallel stacked Ignition core builds.
- **Fleet maintenance, power, and backup:** parallel OS/firmware updates with
  reboot gate and `boot_id` verification, two-stage Fleet HyperFlare updates
  with parity verification, decoupled node/fleet reboot and shutdown, Quiet
  Hours scheduling, UPS protection with Aurora server-side power controls,
  `chaldea backup`/`restore`, Astrolabe benchmarks, and `ntfy` alerts.
- **Aurora web cockpit:** SvelteKit 2 / Svelte 5 / Tailwind CSS v4 / uPlot
  shell with single-admin auth, 9 Corona themes, responsive desktop/mobile
  layouts, Docker Compose, and a built-in 4-Spark mock backend.
- **`chaldea top`:** Corona-inspired terminal cockpit with multi-node cards,
  interactive model switching, services modal, benchmarks, themes, and live
  logs.
- **Release tooling:** multi-arch release workflow with tarballs and
  checksums, self-update support, and multi-arch Aurora container images.

### Security

- Redacted secrets and private paths in config, logs, and errors; enforced
  `0700`/`0600` state and credential file modes; explicit route scope
  classification; strict HTTP service registration boundaries; safe
  subprocess/SSH argument handling; and RFC 5737 documentation addressing in
  docs and tests.
