# Chaldea TODO

Design and the reasons behind it: [docs/design.md](docs/design.md). Uplink
usage: [uplink/README.md](uplink/README.md). Updated 2026-12-18.

## State

Uplink reads the cluster and controls it: health/ready, cluster, cores (with
async cancellable relocation & trust inspection), groups, metrics (including
direct rank-0 Flare `/v1/models` + Prometheus `/metrics` enrichment, local
controller host/NVML readings, optional SSH peer-node telemetry, NUT UPS wall
power & emergency unload/shutdown protection, and native encrypted Orbit v7/v6
wire-protocol fallback for stock upstream HyperFlare), the unified `:7979`
OpenAI router (LLM + diffusion/omni + on-demand dormant model hotswap +
gateway webhooks), the event stream, start/stop/switch/fleet-down, operation
status/cancellation, ComfyUI/auxiliary services and full-stack control,
`astrolabe` benchmarks (including NVIDIA SPEED-Bench), recipe/core catalog +
downloads + single- and multi-node parallel Ignition core builder, fleet OS & HyperFlare maintenance, Quiet Hours, and a launch's log
stream. `chaldea top` provides a Corona-inspired multi-node terminal cockpit
over Uplink with interactive model switching, auxiliary services, benchmarks,
theme picker, cancellation, and live log streaming.

303 Rust unit/integration tests and 46 Aurora Node server/client tests pass on the
development machine (control tests against `uplink/tests/fake-flare` with
`FAKE_FLARE_STATE`). Core Uplink routes,
TLS, 4-node NVML/SSH/RDMA telemetry, 4-node passwordless cache purge, TP4
launch + live Engram/MTP Prometheus + ping + busy-stop/graceful-drain guards,
`chaldea doctor --fix` helper sync, `/api/tools?check_updates=1`, HTTPS
`/api/services`, memory-aware `/api/catalog/cores/inspect`, Astrolabe `0.1.6`
`smoke` + `speed-bench`, and `chaldea top` are all verified live on a 4-node
DGX Spark GB10 ring.

**Aurora (`aurora/`)** is implemented (SvelteKit + Tailwind CSS v4 + uPlot,
first-run single-admin registration + `AURORA_DISABLE_AUTH`, server-side `/api`
& SSE proxy, Corona 9-theme desktop + mobile-responsive web shell, Overview, Models +
Command Builder, Services/ComfyUI + `/api/full/*`, Astrolabe Benchmarks +
SPEED-Bench, Catalog + Paste-HF-Link Inspector + Downloads, 3-pane synced-scroll
Fleet Maintenance + Doctor/Tools/Audit/Config, and `Dockerfile` +
`docker-compose.yml`). Ready for Docker deployment against the live cluster.

## Completed Milestones

- [x] Verify core Uplink control, telemetry, TLS, cache purge, catalog
      inspection, tools, services, and Astrolabe benchmarks on the 4-Spark
      cluster.
- [x] Build Aurora web cockpit (`aurora/`) with desktop Firefox + mobile-responsive
      web support, all 9 Corona themes, and Docker Compose deployment.

## Testing

### Automated Test Coverage

- [ ] **Fault-injection & negative-assertion matrix for power-disrupting paths
      (`ups.rs`, `quiet_hours.rs`, `services.rs`):** Expand unit tests with an
      injected clock/state matrix asserting shutdown/unload is **never**
      triggered across stale NUT data, flickers, active inference, lease
      contention, and malformed NUT variables, plus exhaustive unit tests for
      `services::lifecycle_words` across all drivers (`docker`, `systemd`
      user/system, `command`, `monitor`) and local/remote nodes.
- [ ] **Mock contract-shape assertions (`aurora/src/lib/server/mock.ts`,
      `uplink/src/openai/tests.rs`):** Keep `mock.ts` aligned with `types.ts`
      and Uplink wire payloads with contract-shape assertions.

### End-to-End Test Checklist (4-Spark cluster)

- [x] **Cache purge & RAM check:** Installed `uplink/examples/purge` on all 4
      nodes (`chaldea doctor --fix`), verified passwordless 4-node cache drop
      and low Uplink RSS (~20–28 MiB steady-state).
- [x] **Telemetry & `chaldea top`:** Verified live Prometheus `/metrics` (MTP
      depths, step ms, host cache), dynamic **Engram/PLE** + **KV-codec**
      telemetry, local + SSH peer-node NVML/CPU/disk/RDMA telemetry across all
      4 Sparks (16×200G ConnectX-7 ports), and `chaldea top`.
- [x] **TLS & Diagnostics:** Generated cert via `chaldea tls init`, verified
      HTTPS + `--ca-cert`, Bearer auth 401/200 + secret redaction,
      `chaldea doctor` + `--fix` helper sync, `/api/tools?check_updates=1`, and
      HTTPS dynamic `/api/services` probe.
- [x] **Benchmarks (`astrolabe` 0.1.6):** Verified `smoke` (`15/15 PASS`) and
      `speed-bench` (`POST /api/benchmark`) with parsed metrics & headline.
- [x] **Core control spot-checks:** Verified `POST /api/switch` + SSE between
      saved groups, `409 holders` plain-start refusal, `POST /api/operation/cancel`
      (409 idle, 202 mid-load → cancelled), `409 busy`, graceful drain, logs,
      and `audit.jsonl`.
- [x] **Native Orbit wire protocol:** Verified `orbit_backend = "wire"` end to
      end (`orbit_wire_available: true`, `metrics_stream.alive: true`,
      `/api/cluster`, `/api/groups`, `/api/cores`, `/api/metrics` across all 4
      Sparks).
- [x] **ComfyUI & Full Stack:** Verified ComfyUI start/stop, `/api/comfy/logs`
      SSE, KV-overlap warning on Flare start while ComfyUI runs, and
      `/api/full/{start,restart,stop}` in order.
- [x] **Catalog & group lifecycle spot-checks:** Verified `POST /api/downloads`
      + SSE + `.chaldea-source.json`, `POST /api/models/delete` (`confirm`
      guard), `POST /api/groups/launch` (`dry_run` + `--persistent`),
      `DELETE /api/groups/{name}` (`409` running → `200` stopped), simultaneous
      dual-TP2 launches, third-party `publisher.json` trust approval, and core
      relocation (`POST /api/cores/relocate`).
- [x] **Unified OpenAI Router (`:7979`) & Auth:** Verify `[openai]` +
      `EnvironmentFile=-%h/.config/chaldea/uplink.env` (`CHALDEA_OPENAI_API_KEY`),
      `GET :7979/health`, `GET :7979/v1/models`, `GET :7979/v1/model/info`,
      401 rejection on bad/missing keys, and streaming chat completions.
- [x] **On-Demand Model Hotswap & Idle Auto-Unload (`[openai.hotswap]`):**
      Verify `include_saved_groups = true` dormant model listing, cold-load
      hotswap + concurrent waiter coalescing, `state/group-models.json`
      persistence across Uplink restarts, standalone per-group
      `idle_unload_minutes` drain/stop (with active sibling groups staying hot),
      and `idle_return_group` exemption behavior.
- [x] **Bifrost Migration & Gateway Hook (`[[gateway_hook]]`):** Verify
      Bifrost custom provider pointed at `:7979` (API key under **Configured
      keys**), live chat completions through Bifrost, and `POST /api/gateway/sync`
      triggering `/api/providers/<provider>/refresh-models`.
- [x] **On-Demand `orca-server` (`kind = "tcp"`):** Install ARM64 archive +
      disabled-at-boot `orca-server.service` + `loginctl enable-linger` on
      `spark-0`, register via Aurora `/services`, verify TCP readiness probe,
      live `journalctl` log drawer, KV-overlap warning, `stop_on_quiet_hours`
      behavior, and one-time `orca pair` reconnect across stop/start.
- [ ] **Ignition Core Builder (Single- & Multi-Node Parallel):** Validate a
      recipe (`POST /api/catalog/ignition/validate`), run a single-node remote
      peer build while other Sparks keep serving, and test stacked parallel
      `IgnitionPool` slots (`2× TP2` or `TP2 + TP1`) + selective cancel.
- [ ] **HyperFlare `/v1/videos` Hardware Pass (Flare `v0.7.5` / `#1019`):**
      Validate Chaldea's existing `/v1/videos*` sticky routing on physical
      Sparks: async `POST /v1/videos` creation, listing, sticky rank-0
      `GET /{id}/content` HTTP `Range` streaming, and `DELETE /{id}`; also
      verify the v0.7.5 `/metrics` counters (swapped requests, finish reasons,
      speculative draft depth, sampling clamps) in Aurora's Overview hero card
      and `chaldea top`.
- [ ] **HyperFlare AR TTS & Voice Cloning (Flare `v0.7.6` / `#1140`):** On
      physical Sparks, launch a TTS core with `--audio-voices-dir`, verify
      `/v1/audio/speech` buffered WAV/FLAC/PCM and `stream_format: "sse"` plus
      `X-Audio-Sample-Rate` / `X-Audio-Channels`, omitted-model and alias
      routing, `/v1/audio/voices` multipart upload/list/delete, and TTS/Audio
      badges in Aurora and `chaldea top`.
- [ ] **HyperFlare Sleep & Wake (Flare `v0.7.6` / `#996`, `#977`):** On
      physical Sparks verify level-2 `flare orbit sleep/wake` reclaims unified
      memory and preserves CUDA graphs, sleep/level status reporting, manual
      API/UI controls, `--wake-on-request`, `--sleep-on-idle` on an LLM core,
      pure-diffusion manual sleep/wake, and rejection of level 1 and multi-host
      async-transfer sleep.
- [ ] **Orbit Fabric, v0.7.5 Metrics & Native Diffusers Ignition:** On physical
      Sparks run read-only `chaldea doctor --fabric ring` and
      `--fabric chain,proxy` (confirm `discover` lists agents and `check` probes
      rails without modifying `orbit.toml`), verify the new KV-page and
      `process_*` gauges in Aurora Overview and `chaldea top`, validate a native
      Diffusers `model_index.json` repository against a recipe by pipeline class,
      and build a multi-host unified `--tp` export with `--ranks`/`--rendezvous`
      plus pass-through per-request `timings`.
- [x] **Aurora `v1.0.0` Docker Deployment:** Pull public
      `ghcr.io/kyonjova/chaldea-aurora:1.0.0`, verify SvelteKit 3 production
      boot with explicit `ORIGIN` and updated `ca.crt` mount, and smoke-test
      Overview, Models, Services, Catalog, Benchmarks, System, and `/mobile`.
- [x] **Spark OS/firmware updates (live reboot):** `chaldea-spark-update check`
      + live `POST /api/maintenance/update` + SSE + `awaiting_reboot` →
      full 4-Spark reboot & `boot_id` verification confirmed live on cluster.
- [ ] **`ntfy` alerts:** Trigger a live `POST /api/notify/test` once
      `[notify].ntfy_url` is configured via `chaldea config`.

## Open points

### `v1.2.0` Upstream HyperFlare & Next-Wave Plans

- [x] **Expanded `chaldea init` onboarding with group prompts:** Fresh init and
      in-place upgrades offer selectable optional groups (OpenAI Router &
      Hotswap, Notifications, Quiet Hours, UPS, Flare Update, Retention), each
      with recommended defaults and an override path. Upgrades preserve existing
      comments/formatting via `toml_edit`, keep the `0600` `.bak` backup, and
      leave SSH/catalog-source/gateway-hook/service settings in advanced CLI/file
      surfaces. Notification tokens use `notify.token_env = "CHALDEA_NTFY_TOKEN"`
      backed by `uplink.env`.
- [x] **HyperFlare AR Streaming TTS, Voice Cloning & `/v1/audio/*` (upstream
      `#1140` + `#1019` merged):**
      - OpenAI router: add explicit `POST /v1/audio/speech` and
        `GET`/`POST`/`DELETE /v1/audio/voices` routes; omitted-model
        auto-routing for the sole active `text->audio` model, active-alias and
        dormant-hotswap routing; preserve streaming WAV/PCM/FLAC binary and
        `stream_format: "sse"` pass-through plus `X-Audio-Sample-Rate` /
        `X-Audio-Channels`; accept multipart voice uploads without a `model`
        field.
      - Capability metadata: detect `audio_speech` from `/v1/models` audio
        output, advertise `/v1/audio/speech` + `/v1/audio/voices` and
        `mode: "audio_speech"` on `/v1/model/info`, expose audio capabilities on
        `/v1/models`, and show `TTS` / `Audio` badges in Aurora Overview and
        `chaldea top`.
      - Command Builder: add optional `--audio-voices-dir`; add docs, mock
        parity, and router/voice tests. Live Spark validation is tracked in the
        end-to-end checklist.
      - Voice routes intentionally require exactly one active audio-speech
        endpoint (single-model voice state); multi-model voice routing remains
        open.
- [x] **HyperFlare vLLM-Compatible Tokenizer Proxy (`POST /tokenize`, upstream
      `#1037` merged):**
      - Proxy root-level `POST /tokenize` on `:7979` with OpenAI-router auth,
        accepting raw `prompt` or chat `messages`, preserving `return_token_strs`
        and chat prompt options, and passing through upstream `tokens`, `count`,
        `max_model_len`, and `token_strs`.
      - Route explicit `model` like chat (including `active_model_alias`);
        omitted `model` selects the sole active text-capable model. Dormant
        hotswap models are not cold-started for tokenization (`503
        model_not_loaded`).
      - Upstream `#1037` adds `/tokenize` only; `POST /detokenize` is not
        available and stays out of scope until upstream provides it.
- [x] **HyperFlare Sleep & Wake Controls, Telemetry & Command Builder Flags
      (upstream `#996`, `#977`, `#1025` merged):**
      - Expose Control-scoped `POST /api/groups/{name}/sleep` (`level`:
        `auto|1|2`, `timeout_seconds`; default `auto` selects level 2 when any
        target node is unified-memory and level 1 otherwise) and
        `POST /api/groups/{name}/wake` on `:7575`, backed by
        `flare orbit sleep/wake` and guarded by the existing control
        operation/lease path; never expose Sleep/Wake on `:7979`.
      - GB10 unified-memory behavior: level 1 is rejected by Helios because a
        host-RAM backup shares the same physical DRAM; use level 2, which
        unmaps fixed-address CUDA VMM physical backing (weights, KV/scratch,
        codec buffers) while preserving CUDA context, fixed virtual addresses,
        captured `CUgraphExec` instances, mapped host/RoCE buffers, and pinned
        pools, then reloads local core files on wake without graph recapture.
        Orbit permits single-host sleeping standby groups to share GPUs;
        multi-host groups remain non-shareable holders, and multi-host
        `Execution.async_transfers` cores reject sleep. Surface
        `reclaimed_bytes`/`kept_mapped_bytes` from sleep outcomes in operation
        logs/toasts.
      - Parse `flare_sleeping` (Prometheus) plus Orbit `sleeping`/`sleep_level`
        and keep sleeping groups as running-but-sleeping (not dormant); surface
        `SLEEPING`/level badges and sleep/wake controls in Aurora
        Overview/Models and `chaldea top`.
      - Command Builder: add optional `--sleep-on-idle`,
        `--sleep-on-idle-level` (`auto|1|2`), and `--wake-on-request` flags
        (Flare rejects idle-sleep flags on pure-diffusion cores).
- [x] **`[openai.hotswap]` Sleep-on-Idle Alternative:**
      - Add `idle_unload_action = "stop" | "sleep"` (default `stop`) and sleep
        level; sleep the group instead of stopping it when idle, skip groups
        already sleeping, and keep the `idle_return_group` exemption. Sleep-mode
        groups require `--wake-on-request` so Helios wakes on demand; Uplink-
        managed wake-before-routing is a later option if that flag cannot be
        required. Auxiliary services have no Helios sleep API and remain out of
        scope for this action.
- [x] **Orbit Fabric Checks, v0.7.5 Metrics & Ignition Compatibility (upstream
      `#826`, `#978`, `#1002`, `#1005`, `#997`, `#1128` merged):**
      - Add opt-in read-only `flare orbit discover` and `flare orbit check`
        reporting to `chaldea doctor` and Aurora **System → Doctor & Tools**
        (ring/chain/proxy/switch-only); doctor never uses `--write`. Orbit
        `prepare`/`apply` stay in the CLI until a Chaldea workflow needs them.
      - Parse `flare_request_kv_pages`, `flare_request_kv_tokens`,
        `flare_reserved_kv_pages`, `flare_kv_cache_usage_ratio`,
        `flare_cached_kv_pages_pinned`, and `flare_cached_kv_pages_idle`, plus
        the Linux `process_*` series, and display them in Aurora Overview and
        `chaldea top`. Per-request `timings` (`#1002`) are response-body fields,
        not `/metrics`; verify pass-through and optionally parse them for
        benchmarks.
      - Validate Ignition Builder with native Diffusers (`model_index.json`)
        recipes and multi-host unified `--tp` exports; Chaldea already synthesizes
        `--tp` with `--ranks`/`--rendezvous`, so cover recipe/HF probing and add
        end-to-end checks.
- [x] **Aurora Settings & Configuration Surface:**
      - Add an Admin-scoped settings API for whitelisted `uplink.toml` keys
        with type/range validation, atomic `0600` writes, audit entries naming
        changed keys only, and redacted responses; build grouped Settings forms
        under Aurora **System** alongside the existing read-only config view.
        Reuse and extend the existing `chaldea config` validation/write logic.
      - First-class candidates: OpenAI router/hotswap policy (allowlists,
        exclusions, model map, dwell/timeouts, idle return/unload, max loaded
        groups), notifications (ntfy URL/token/events plus test), catalog
        paths/sources, SSH telemetry, retention, and UPS thresholds. Keep
        `listen`, TLS, `flare`/`pre_start`, and maintenance command arrays
        config-file-only; secret values are write-only and settings that need a
        restart report that explicitly. Preserve dedicated live controls
        (Quiet Hours, idle unload, Flare update) and show which source is
        effective.
- [x] **Sidebar Chaldea Version Badge + Mismatch Indicator (Aurora `+layout.svelte`):**
      Display the running Chaldea version (e.g. `v1.1.1`) right-aligned on the
      cluster-name row next to `ring` in the sidebar header using the same
      subtle font and size as the footer user email; render it in crimson/red
      (with a hover tooltip showing both versions) whenever Aurora's version
      and Uplink's `/api/health` version diverge.
- [x] **Companion Tools Native Self-Updaters & Git Hyperlinks (`tools.rs`, `DoctorToolsPanel.svelte`):**
      - Support native `hf update` (`POST /api/tools/hf/upgrade`, e.g. standalone
        `~/.hf-cli` installs in addition to `uv`/`pipx`) and `astrolabe update`
        (`POST /api/tools/astrolabe/upgrade`) directly from Aurora's Companion
        Tools card.
      - Make each companion tool name (`flare`, `astrolabe`, `hf`, `corona`,
        `orca-server`) a clickable external hyperlink (`target="_blank"`) to its
        GitHub / project repository.
- [x] **Fleet HyperFlare Update Logs Auto-Hide (5 min) (`FlareUpdatePanel.svelte`):**
      Auto-collapse/hide finished `JOB #N LOGS` panes 5 minutes after
      `finished_at` (with `Show Logs` / `Clear` toggle matching OS Maintenance).
- [x] **Catalog FLARE Core Downloaded State & Update Button (`catalog/+page.svelte`, `catalog/cores.rs`):**
      Render downloaded FLARE core variant cards with a green border when
      `up_to_date` (avoiding redundant primary `Download` CTA), check remote HF
      branch SHA against local revision, and show an amber border + `Update`
      button when a newer revision is available.
- [x] **Core Fingerprinting Fix for Large FP4 Index Files & `.cache` Scan Budget (`catalog/inventory.rs`):**
      - Stream-hash `model.safetensors.index.json` without a 32 MiB failure cap
        so 40–100+ MiB NVFP4 MoE index files (`GLM-5.3-Flash-FP4-Local`,
        `Qwen3.8-Flash-Next-FP4-Local`) are never falsely flagged `Incomplete`.
      - Do not flag a healthy core `incomplete` merely because
        `.cache/huggingface/download/` has thousands of `.metadata`/`.lock`
        entries exceeding `FP_MAX_ENTRIES` (check only `.incomplete`/`.part`
        markers without failing completeness on cache metadata count).
      - When cross-Spark mismatch sizes round to the same GiB display string
        (e.g. `84.6 GiB` vs `84.6 GiB`), include exact byte counts or delta.
- [x] **Live Logs Drawer Clear Button (`LogDrawer.svelte`):** Add a trash-can
      (`Trash2`) button next to the `Follow` checkbox in the logs sidebar to
      clear the current log buffer cleanly.
- [x] **Optional Aurora Live `idle_unload_minutes` Control:** Add a persisted
      runtime override + quick toggle/selector on Aurora's Models gateway bar so
      `[openai.hotswap].idle_unload_minutes` can be adjusted without editing
      `uplink.toml` and restarting Uplink.

### `v1.3.0` Deferred Upstream HyperFlare Metrics

- [ ] **HyperFlare vLLM-Parity Latency Histograms & Pressure Counters (upstream
      `NVIDIA/hyperflare-inference#548`):** Once merged upstream, parse and
      expose p50/p95 TTFT, TPOT, ITL, and queue latency histograms, true
      token-level prefix-cache hit rate (`flare_cache_reused_tokens_total /
      flare_cache_lookup_tokens_total`), `flare_parked_requests`, and
      `flare_admission_rejections_total{reason}` in Aurora Overview,
      `chaldea top`, and `/api/metrics/prometheus`.

### Tracked Follow-Ups from `v1.2.0`

- [ ] **Multi-model TTS voice routing (`openai/audio.rs`):** Voice endpoints
      currently require exactly one active `audio-speech` endpoint. Add
      explicit model selection or routing when several TTS models are active.
- [ ] **Uplink-managed wake-before-routing for sleep-on-idle:** Sleep-mode
      groups require `--wake-on-request`; optionally let the `:7979` router wake
      a sleeping target group before forwarding a request so that flag is no
      longer mandatory.
- [ ] **`POST /detokenize` passthrough:** Expose a root-level detokenize proxy
      once upstream HyperFlare provides the endpoint (it currently does not).
- [ ] **Orbit `prepare`/`apply` integration:** Keep `flare orbit prepare/apply`
      in the CLI until an operator workflow needs Chaldea to drive it; doctor
      remains read-only `discover`/`check`.
- [ ] **Benchmark parsing of per-request `timings`:** Request `timings` are
      passed through unchanged; optionally parse prefill/decode timings into
      benchmark reports and telemetry.

### `v1.3.0` Review Follow-Ups

- [ ] **Ignition architecture-status endpoint assertions:** Add endpoint-level
      tests asserting `architecture_match` and `ambiguous_architecture` statuses
      with `ignitable: false`, using an injectable Hugging Face probe or a pure
      status helper.
- [ ] **Same-name launch sleep-selection fixture:** Add an API regression
      fixture with two same-name launches/ranks so `GET /api/groups` proves
      sleep fields come from the selected launch id.
- [ ] **Remove `update_settings` pre-render validation duplication:** Make
      `save_with_comments` distinguish validation errors from I/O failures (or
      return the parsed config) so the settings API validates only the rendered
      document while keeping `400` for bad config and `500` for write failures.

### `v1.1.1` Live-Cluster UX & Diagnostics Polish

- [x] **Pin favorite models & compact "hidden" eye toggle on `/models`:**
      - Add a star/pin toggle on each saved group card (persisted in
        `localStorage`) so pinned favorites always sort to the top.
      - Add a faded open/closed eye outline (`Eye` / `EyeOff`) to the right of
        the `HOTSWAP` badge that collapses a card into a slim single-line row
        (`group  STOPPED  Model-Name  TP2  ...  [eye] [trash]`, omitting the
        Start button and extra metadata while keeping `:7979` hotswap fully
        active).
- [x] **Floating cursor tooltip on all Aurora uPlot charts (`UPlotChart.svelte`):**
      Add a lightweight cursor-following tooltip box (`setCursor` uPlot hook)
      next to the crosshair displaying timestamp + each series' live value at
      the cursor position (auto-flipping near chart edges).
- [x] **Allow Fleet HyperFlare updates while auxiliary services run
      (`flare_update/runner.rs`):** Gate `[flare_update]` only on running Flare
      models / active Ignition / benchmarks — do **not** block HyperFlare builds
      and `flare-agent` restarts on unrelated auxiliary services like
      `orca-server` (OS reboot/shutdown still checks auxiliary services).
- [x] **Keep `origin` remote synced on matching upstream HyperFlare updates
      (`examples/flare-update/chaldea-flare-update`):** When the target URL
      matches `origin`'s normalized URL, fetch directly from `origin` (reserving
      the separate `chaldea-target` remote for fork overrides) so `git status`
      stays up to date with `origin/main` instead of reporting "ahead by N commits".
- [x] **Catalog Hugging Face model-card hyperlinks:** Make repository names on
      FLARE Cores and Ignition Recipes cards clickable `<a target="_blank" rel="noopener noreferrer">`
      links directly to `https://huggingface.co/<org>/<repo>`.
- [x] **Rich Download Progress Bar & Collapsible Raw Log:** Show the active
      downloading `repository` (+ `@revision` and target path/tier) prominently
      in the `Active Download / Push` card header, parse live progress (`files`,
      `%`, ETA, and throughput in MB/s for byte bars or files/s for file-count bars) into a visual progress bar
      with a collapsible raw-log dropdown underneath, show the card only while a
      download/push is running or within 5 minutes of completion (with a manual
      dismiss button), and surface a compact active-download progress pill when
      downloading.
- [x] **Dismissible Catalog Inspector Error (`catalog/+page.svelte`):** Clear
      the Paste-HF-Link Inspector error automatically when the user edits or
      clears the input box, and add an explicit `×` dismiss button so errors
      never stick until a hard refresh.
- [x] **MoE `model.safetensors.index.json` size cap & `scan truncated` fix
      (`catalog/inventory.rs`):** Raise the metadata hash cap for
      root `model.safetensors.index.json` (32 MiB instead of 2 MiB) so large MoE
      checkpoints (`DeepSeek-V4.1`, `MiMo-V2.6`, `GLM-5.3`, `Qwen3.8`) are no
      longer falsely marked `Incomplete`, and avoid hitting `FP_MAX_ENTRIES` on
      large `.cache/huggingface/download/` metadata trees.
- [x] **Human-readable cross-Spark Mismatch diagnostics (`catalog/inventory.rs`):**
      Resolve `deployments/<hash>/rank-N/graphs.safetensors` paths back to their
      parent model/core name where possible, and display exact per-node cached
      byte sizes (e.g., `spark-1: X MiB vs spark-3: Y MiB`) on mismatch alerts.
- [x] **Local NVMe core path resolution, steering-sidecar filtering & empty default
      group name (`CommandBuilderModal.svelte`, `control/topology.rs`,
      `catalog/inventory.rs`):**
      - Use `item.promotable_core_path || item.path` for `local_cores_dir`
        entries in `CommandBuilderModal` (matching `cold_storage`), and
        auto-append `/model.safetensors` in `topology.rs` when a bare core
        directory containing `model.safetensors` is passed.
      - Stop returning `promotable_core_path` for `"unknown"` cold-storage
        directories (such as 12 KB steering LoRAs/sidecars with a lone
        `.safetensors` file and no FLARE core markers/`deployments/`), and only
        list `item.kind === 'flare_core'` cold-storage entries in
        `CommandBuilderModal`.
      - Leave **Group Name** empty by default in `CommandBuilderModal` (instead
        of auto-filling truncated slugs like `glm-5-3-flash-fp4-local-`).
- [x] **Decouple plain `hf download` from `FleetLease` (`catalog/downloads.rs`):**
      Stop holding the global `FleetLease` during controller-only `hf download`
      jobs so operators can still `start`, `stop`, `switch`, `hotswap`, and run
      `astrolabe` benchmarks while models download to disk (keep `FleetLease` on
      fabric-saturating `flare orbit push` / `relocate`, and keep direct
      active-download guards on `maintenance` reboots and `models/delete` for
      the active target directory).
- [x] **Companion Tools upgrade UX (`DoctorToolsPanel` & `tools.rs`):** Hide or
      dim/disable the `Upgrade` button on `orca-server` when
      `update_available === false` (already up to date), and add optional
      allowlisted one-click upgrade support for `astrolabe` and `hf` (CLI).

### Security Hardening, Verification Honesty & Maintainability

- [x] **Hardware-verification honesty in `README.md`:** Add an explicit
      "Hardware Verification Status" note in `README.md` separating features
      validated on physical 4-Spark hardware from unit-tested features still
      awaiting a live hardware pass (Ignition Core Builder, `/v1/videos`
      streaming proxy, and the second NUT UPS), and keep test counts synced.
- [ ] **Release binary signature verification (`self_update.rs` & `.github/workflows/release.yml`):**
      Sign GitHub Release tarballs with an Ed25519 / `minisign` release key
      (verified using `ring` already in `Cargo.toml` against an embedded public
      key before extraction). (UID ownership check of `install_dest` before
      overwriting an existing binary is implemented and tested.)
- [x] **Defense-in-depth `[[service]]` `log` path guard (`services.rs`):**
      Reject `..` traversal segments, non-absolute paths, and sensitive paths
      (`~/.config/chaldea/`, `~/.ssh/`, `/etc/shadow`) in `ServiceConfig.log`,
      and reject `log`/`start`/`stop`/`pid_file` fields on HTTP `POST /api/services`
      (`allow_command_driver = false`).
- [x] **Split large mock and test modules for maintainability (`aurora/src/lib/server/mock.ts`,
      `uplink/src/openai/tests.rs`):** Split the mock server into focused modules
      (`mock-fixtures.ts`, `mock-http.ts`, `mock-command.ts`, `mock-settings.ts`,
      `mock-simulation.ts`, `mock-ignition.ts`, `mock-quiet-hours.ts`) and the OpenAI router tests into
      `openai/tests/{mod,routing,hotswap,idle,videos,audio,tokenize}.rs`.

### Shipped in `v1.1.0`

- [x] **`chaldea init` TLS preservation & restart guidance:** When re-running
      `chaldea init` on an existing installation with valid certificates in
      `~/.config/chaldea/tls/`, default to keeping the existing CA and leaf
      certificates (prompting explicitly before rotating them instead of
      unconditionally calling `generate_self_signed(..., force = true)`), and
      instruct the user to run `chaldea restart`
      (rather than `enable --now`, which leaves an already-active daemon
      serving the old in-memory cert) plus refresh Aurora's `ca.crt` mount
      whenever certificates are rotated.
- [x] **Expand `chaldea init`, `chaldea doctor`, and `chaldea config` for newer
      settings & `:7979` OpenAI keygen:** Add interactive setup, config-TUI
      editing, and doctor health/validation checks for `[openai]`,
      `[openai.hotswap]` (including `include_saved_groups`, `exclude_groups`,
      `idle_unload_minutes`, `max_loaded_groups`, `idle_return_group`),
      `[[gateway_hook]]`, `[quiet_hours]`, `[ups]`, `[flare_update]`, and
      `[[service]]` (`kind = "tcp"`, `stop_on_quiet_hours`), bake optional
      `EnvironmentFile=-%h/.config/chaldea/uplink.env` into the generated
      `chaldea-uplink.service` unit by default, and add a built-in inference
      key generator (`chaldea openai keygen [--write-env]` + `init` prompt)
      writing into `0600` `uplink.env`.
- [x] **First-class `orca-server` version check & one-click upgrade (`v1.1.0`):**
      Surface installed vs. latest `stablyai/orca` release version in
      `GET /api/tools?check_updates=1` and Aurora's System → Doctor & Tools
      card (`POST /api/tools/orca-server/upgrade`, backed by
      `uplink/examples/orca-mgmt/orca-update-server --yes`), preserving stopped
      on-demand state or safely restarting when running.
- [x] **Overview hero card stale group during hotswap/switch (`metrics.rs` &
      `FlareHeroCard`):** Exclude stopped groups from `runningGroupNames` and
      follow actively starting/serving groups on Overview (`Starting <group>…`
      + `View Logs`).
- [x] **Continuous launch logs past `--detach` (`control/` &
      `/api/operation/stream`):** Stream live `flare orbit attach <launch>`
      startup output into the operation log stream during `Loading` until
      serving, failure, or cancellation.
- [x] **Core Fingerprinting (`catalog/inventory.rs`) accuracy:** Skip internal
      HF Hub cache dirs (`blobs`, `xet`, `tmp`) and traverse
      `models--<org>--<repo>/snapshots/<rev>/` with contained symlink
      resolution and `.incomplete` blob detection.
- [x] **Aurora filtering, sorting & pagination (Models, Catalog, Services):**
      Search, filter chips, sort controls, and reusable `PaginationBar` across
      Saved Models & Groups, Catalog (Cores, Recipes), and Services.
- [x] **`chaldea restart` & `chaldea logs` CLI conveniences + `[[gateway_hook]]`
      env-backed headers:** Added `chaldea restart`, `chaldea logs [-f] [-n N]`,
      and `[gateway_hook.header_envs]` (env-var lookup for Basic/custom auth
      headers loaded from `uplink.env`).
- [x] **De-noise Uplink logs, trace `:7979` hotswap callers & smart `/v1/models`
      ordering:** Demoted routine `200 GET` polling requests to `DEBUG`,
      recorded `client_ip`/`forwarded_for`/`user_agent`/`path` on `:7979`
      hotswaps in `journalctl` and `audit.jsonl`, listed actively serving
      models first, and added optional non-hotswapping `[openai].active_model_alias`.
- [x] **Maintenance & System UI polish (`FleetMaintTab` & `flare_update`):**
      Added live per-Spark liveness status strip across Maintenance & System,
      moved upgrade logs directly beneath the active updater (above Fleet Power
      Controls) with auto-collapse + `POST /api/maintenance/clear`, cleared
      stale `needs_reboot` flags on verified post-reboot `boot_id`, defaulted
      standalone `chaldea-flare-update verify` to checking recipes & diffusion
      SHAs, and collapsed repeated parity mismatch warnings per repo.
- [x] Operation, benchmark, and audit live SSE streams (`GET /api/operation/stream`,
      `GET /api/benchmark/stream`, `GET /api/audit/stream?category=...`) plus
      `GET /api/audit` category/event filtering.
- [x] On-demand cluster cache purge (`POST /api/cluster/purge`), `POST /api/notify/test`
      + extra `ntfy` triggers (download complete/failed, maintenance ready for
      reboot, debounced GPU thermal throttling), ConnectX-7 RDMA link state/speed
      in `host.rdma_links`, and official `flare models list/remove/gc` core cache
      cleanup (`GET /api/cores/local`, `POST /api/cores/remove`, `POST /api/cores/gc`).

## Uplink

Done:
- [x] `chaldea` binary: `uplink` (foreground, `--detach`, `stop`, `status`),
      `top`, and `key` (`new`, `reset`, `list`, `revoke`).
- [x] `~/.config/chaldea/uplink.toml` (flare path, cluster, listen address,
      public host for URLs) and `keys.toml` (digests only, mode 0600).
- [x] Bearer key on every route but health; revocation followed while
      running.
- [x] `flare` adapter for `ls`, `status` and `metrics --watch`, tolerant of
      added fields.
- [x] Watch child supervised and restarted with backoff; stall detection;
      state in health.
- [x] One hour of history per group and node; rates over two seconds as the
      Flare dashboard computes them; peak prefill and generation rates per
      launch.
- [x] `GET /api/health`, `/api/cluster`, `/api/groups`, `/api/metrics`,
      `/api/metrics/stream`.

Control, done:
- [x] `POST /api/groups/{name}/start`, refused with the holders' names when
      other groups hold the nodes.
- [x] `POST /api/groups/{name}/stop` and `POST /api/switch`, refused while
      the group to stop works on requests unless `force` is set.
- [x] `GET /api/operation` and `POST /api/operation/cancel`; one operation at a
      time; no automatic restart; a failed start carries the launch's output.
- [x] Fallback to one-shot `flare orbit metrics` during a start when the
      `--watch` metrics stream is down.
- [x] `GET /api/groups/{name}/logs`, attached by launch identifier.
- [x] `pre_start` command before every start, with an example that drops the
      file cache on every node (`uplink/examples/purge`).
- [x] Audit log of starts, stops, switches and cancellations with the key name
      that asked.
- [x] Cores and cache disk use per node (`GET /api/cores` via
      `flare orbit cores --json`).
- [x] Rotate `~/.local/state/chaldea/uplink.log` at 10 MiB on `--detach`.
- [x] Systemd user unit example (`uplink/examples/systemd/`).

## Aurora

- [x] Confirm the stack (**SvelteKit** + TypeScript + `@sveltejs/adapter-node`,
      **Tailwind CSS v4**, **uPlot** Canvas charts), desktop Firefox + mobile-responsive
      layout, and Docker + reverse-proxy (NPM HTTPS / Tailscale)
      deployment layout.
- [x] Server side: `/api` proxy to Uplink using `UPLINK_URL`, `UPLINK_API_KEY`,
      and `NODE_EXTRA_CA_CERTS` (with `X-Accel-Buffering: no` for SSE through
      reverse proxies); first-run single-admin email & password registration
      persisted to `/data/auth.json` with `HttpOnly` session cookies + optional
      `AURORA_DISABLE_AUTH=true` escape hatch; built-in `AURORA_MOCK=1` 4-Spark
      simulator for local UI development.
- [x] Overview, models and metrics views, including the peak rates.
- [x] Start button on a stopped model while another runs: confirmation
      "Stop the current model to run this one?", then switch.
- [x] When the model to stop is busy (`active` or `pending` above zero in
      `/api/groups`, or a 409 with `busy`): a second, stronger confirmation
      naming the number of requests that would be cut off, then Drain vs Force.
      Show idle or active beside the running model.
- [x] Dockerfile and a compose example (`aurora/Dockerfile`,
      `aurora/docker-compose.yml`, `aurora/README.md`).
- [x] Benchmark panel handing off smoke/quick/c1/standard/SPEED-Bench runs to
      Uplink's `POST /api/benchmark` (`astrolabe`) with one-click Discord card
      copy and crash badge from `last_crash`.
- [x] Settings & companion-tool diagnostics in Uplink (`GET /api/tools`,
      `?check_updates=1`): extensible tool registry (defaulting to `flare`,
      `astrolabe`, `hf`, `corona`, expandable/contractible via `[[tools]]` in
      `uplink.toml`) with cached GitHub/PyPI update checks (skipping custom
      self-built `flare`).
- [x] **DGX Spark fleet OS & firmware updates in Uplink (`POST /api/maintenance/*`):**
      Runs `apt update`, `apt dist-upgrade`, `fwupdmgr refresh`, and `fwupdmgr update`
      via allowlisted `uplink/examples/spark-update/chaldea-spark-update` on
      peer Sparks (`3, 2, 1`) in parallel then controller (`0`), streams
      per-node SSE logs (`GET /api/maintenance/stream`), and pauses in
      `awaiting_reboot` for explicit operator confirmation (`POST /api/maintenance/reboot`
      or `dismiss`) so logs can always be reviewed before rebooting.
- [x] **Aurora Maintenance UI:** Side-by-side 3-pane peer log viewer (`3, 2, 1`)
      with a **synced scrollbar** that scrolls all 3 logs together by default
      and switches to **individual pane scroll** when hovering over a specific
      log, transitioning to node `0`'s log and a `"Reboot now?"` confirmation
      prompt once all nodes finish upgrading (with auto-reconnect after reboot).
- [x] **Ignition Recipe & Model Catalog (2 phases):**
      - **Phase 1 — Recipe / source checkpoint catalog (for Ignition) [done]:**
        - [x] Static safe parser (`catalog.rs`, zero untrusted Python execution)
              for `local-inference-lab/hyperflare-recipes` + user-configured
              forks/branches or local checkouts (`[[catalog.recipes]]`), diffing
              forks against `main` (`main` / `fork_new` / `fork_override` badges).
        - [x] Local `models_dir` (default `/mnt/models`) inspection via
              `.chaldea-source.json` sidecar + `config.json` SHA-256 matching
              (`up_to_date` / `update_available` / `present_unverified` /
              `not_downloaded`), disk free space, exact `hf download` commands,
              allowlisted `POST /api/downloads` + SSE progress + cancel, and
              safe `POST /api/models/delete`.
        - [x] Aurora Recipe Catalog UI (main vs fork icon/badges, update button,
              download progress drawer, and confirm-delete modal).
      - **Phase 2 — Published FLARE core catalog & HF link inspector [done]:**
        - [x] `GET /api/catalog/cores/inspect?url=...` dynamically inspects any
              Hugging Face FLARE link or `owner/repo[@rev]` and returns a
              pre-download confirmation report: hardware branches (`gb10`,
              `gb10-tp1/2/4`, `gb202`, `gb300`, `ga*`), file sizes + disk
              free-space check, Engram presence, live cluster compatibility,
              README-extracted recommended `gb10` run flags, suggested free
              cluster nodes sized to `tp_size`, and `flare download` /
              `hf download` commands.
        - [x] Structured `flare orbit run` builder (`POST /api/groups/build-command`),
              dry-run/launch (`POST /api/groups/launch` with dynamic `--nodes`
              assignment and `--persistent` toggle so Flare itself owns
              `orbit.toml`), and `DELETE /api/groups/{name}` (`flare orbit rm`).
        - [x] Live model inference ping (`POST /api/groups/{name}/ping`),
              activity timeline (`GET /api/audit`), and redacted config view
              (`GET /api/config`).
        - [x] `GET /api/catalog/cores` discovers `*-FLARE` repos across
              configured HF orgs/repos (`local-inference-lab`, `JMNI-Labs`,
              custom forks), and `POST /api/downloads` supports `mode: "flare"`
              (`flare download`) alongside `mode: "hf"`.
        - [x] Aurora Core Catalog, Paste-Link Pre-Download Report, Command
              Builder, Ping Probe, and Audit Timeline UI.
- [x] **Chaldea onboarding, configuration, preflight diagnostics & clean uninstall (`chaldea init`, `chaldea config`, `chaldea doctor [--fix]`, `chaldea uninstall`, `GET /api/doctor`):**
      Interactive (or `--yes` non-interactive) first-run wizard with Tab path
      completion, checkboxes, and batched helper installs that auto-detects
      `flare`, `orbit.toml`, cluster nodes & topology, LAN IP, companion tools,
      RDMA links, and `/mnt/models`, writes a validated `uplink.toml`, creates
      the first API key + owner-only local `top.key`, optionally runs
      `chaldea tls init` + installs the systemd user unit, and prints
      ready-to-copy Aurora env vars; `chaldea config` edits settings
      interactively or via `show`/`path`/`set`; `chaldea doctor [--json] [--fix]`
      and `GET /api/doctor` verify config, key/TLS permissions, Orbit, SSH peers,
      RDMA links, helper script drift (with `--fix` multi-node sync), models
      storage, tools, and registered services; `chaldea uninstall` cleanly
      stops Uplink and removes systemd unit/state (prompting to purge config, or
      `--purge-config`), and `[retention]` governs multi-generation size + age
      rotation across `audit.jsonl` (seamless cross-archive reads), timestamped
      `benchmarks/bench-*.json` reports, and `--detach` `uplink.log`.

### Corona integration

[corona](https://github.com/original-el8/corona) is Apache-2.0 (Copyright 2026
Jason Cook); see [THIRD_PARTY_LICENSES/APACHE-2.0.txt](THIRD_PARTY_LICENSES/APACHE-2.0.txt).

- [x] **Richer Flare & host telemetry in Uplink (feeds Aurora and TUI):**
      - Polls rank zero's `/v1/models` and Prometheus `/metrics` directly from
        Uplink (`prom.rs`) for step latency (`ms`), per-depth MTP acceptance
        (`d1..dN`), CUDA graph launches, prefix-cache hit rate, max concurrency /
        context / prefill chunk size, DRAM/NVMe host-cache bandwidth,
        dynamically detected **Engram / PLE** telemetry (`flare_engram_*`:
        disk/RAM storage mode, resident scales, row-cache fill & live hit rate,
        gather latency, direct-I/O NVMe bandwidth/IOPS/phase timings, advisory
        prefetch & errors), and lossless **KV-cache codec** compression ratio
        (`flare_kv_codec_*`).
      - Samples local controller `/proc` + `/sys/class/hwmon` + `/sys/class/infiniband`
        (`sys.rs`: CPU %, RAM, Grace/socket power, network RX/TX, ConnectX-7
        RDMA/RoCE RX/TX, physical disk read/write) and runtime `dlopen` NVML
        (`nvml.rs`: GPU power/limit, max clocks, throttle reasons, active compute
        processes) on the Uplink host (`spark-0`), plus the same host/RDMA/
        disk/NVML metrics on peer nodes over SSH (`ssh.rs`).
- [x] **Terminal operator console (`chaldea top`):**
      Multi-node Corona-style cockpit backed by Uplink's SSE/HTTP API with 9
      themes, side-by-side node/GPU cards, Flare engine panel, `[m]` interactive
      start/stop/switch modal with busy-force confirmation, and `[l]` live
      launch log viewer.
- [x] **Peer-node host/NVML (`spark-1`, `spark-2`, `spark-3`, ...):**
      Optional multiplexed OpenSSH `ControlMaster` telemetry (`[ssh]` in
      `uplink.toml`) auto-discovers every peer node from Orbit, resolves
      `[ssh.nodes]` aliases -> node name -> `orbit.toml` fabric IP, and feeds
      CPU %, RAM, Grace socket power, GPU power/clocks/throttling, and active
      compute processes into the same per-node store.
- [x] **Visual design & themes in Aurora:** Port `corona`'s cockpit pill-deck
      layout and 9 themes (`amber`, `midnight`, `obsidian`, `tokyo`,
      `synthwave`, `jade`, `nord`, `catppuccin`, `cyberpunk`) to CSS variables /
      Tailwind tokens with a theme switcher; match its node/GPU cards, KPI pills
      + peaks, stacked active + prefix-cached KV bar, and per-depth MTP meters.

## ComfyUI

Scoped in [docs/comfyui.md](docs/comfyui.md). ComfyUI runs on a Spark node and
shares its memory with the serving model. Uplink drives the configured `comfy`
start/stop script.

- [x] `[comfy]` configuration (including optional `default_group`), 2 s state
      poller (`/system_stats`, `/queue`, `pid_file`), `GET /api/comfy`, ComfyUI
      in the cluster view, event stream, and `chaldea top` header pill.
- [x] `POST /api/comfy/start` and `stop` (refused mid-generation unless
      forced), `GET /api/comfy/logs` SSE follower, and KV-cache warning on
      plain Flare start/switch while ComfyUI is running.
- [x] Combined operations: `POST /api/full/start` (Flare, then ComfyUI),
      `POST /api/full/stop` (ComfyUI, then Flare), `POST /api/full/restart`.
- [x] Aurora: ComfyUI tile, idle or active, the three combined buttons.

## Nice to Have

- [ ] *(Optional / hardware-dependent)* Quiet Hours deep-sleep mode (graceful
      Spark fleet shutdown at window start + scheduled UPS/WOL power-on at
      window end) for setups whose UPS/PSU tolerates daily power-cycling.
- [ ] *(Future)* Multi-user Aurora accounts & scoped roles (viewer / operator /
      admin sessions mapped to Uplink's `read` / `control` / `admin` API key
      scopes, replacing the single-admin `/data/auth.json` model).
      Until roles exist, Aurora has a single-admin trust model: every
      authenticated Aurora session can use Aurora's server proxy for
      Admin-scoped Uplink endpoints, including Settings writes. Per-role
      Settings write authority is not implemented; executable paths and
      environment-variable selectors remain config-file-only regardless of
      role. Future multi-user work should add per-role Settings write authority
      (for example an
      `AURORA_ALLOW_SETTINGS_WRITE` allowlist or re-authentication before
      writes) rather than exposing Admin scope to lower-privileged sessions.

## Later

- [x] TLS on Uplink: native optional `[tls]` via `tokio-rustls` + `ring`,
      `chaldea tls init --san ...` self-signed cert/key generator (`0600` key),
      HTTPS + `--ca-cert` verification in `chaldea top` / `chaldea uplink status`,
      and deployment examples under `uplink/examples/deploy/` (native LAN TLS
      for remote Aurora hosts, Caddy, and Tailscale).
- [x] `ntfy` notification (`[notify]` in `uplink.toml`) when a start fails or
      a serving group exits unexpectedly (`last_crash` surfaced in
      `/api/groups`).
- [x] Optional `astrolabe` CLI runner (`[astrolabe]` in `uplink.toml`,
      `GET/POST /api/benchmark`, `POST /api/benchmark/cancel`, and `[b]` in
      `chaldea top`) capturing JSON reports and Discord summary cards.
- [x] Run Uplink as a service (systemd user unit under `uplink/examples/systemd/`).
- [x] Host metrics Orbit does not carry: power, network, ConnectX-7 RDMA/RoCE,
      CPU, and physical disk I/O (both locally in `sys.rs` and on peer nodes in
      `ssh.rs`), plus dynamic Engram/PLE (`flare_engram_*`) and lossless KV
      codec (`flare_kv_codec_*`) telemetry in `prom.rs` and `chaldea top`.
- [x] Native Orbit encrypted wire-protocol read backend (`orbit.rs`, v7 with v6
      fallback, `orbit_backend = "auto" | "cli" | "wire"`) so Uplink works
      against stock upstream HyperFlare without needing `--json` CLI patches
      (upstream `--json` PR dropped; native wire fallback supersedes it).
- [x] **Dynamic LLM Group Hotswap, Persisted Model Registry & Idle Auto-Unload:**
      Persisted `state/group-models.json` (`0600` atomic write-on-change, pruned
      on `DELETE /api/groups/{name}`) so dormant saved groups retain accurate
      model IDs and `ModelMetadata` across restarts; opt-in
      `include_saved_groups` & `exclude_groups` in `[openai.hotswap]` for
      zero-config Open WebUI / OpenAI-compatible client model dropdowns; standalone per-group
      `idle_unload_minutes` watchdog (works independently of `hotswap.enabled`,
      respects `Store::alive()`, `min_dwell_seconds`, active router/Flare
      traffic, UPS, Quiet Hours, and `FleetLease`); optional `max_loaded_groups`
      atomic disjoint LRU eviction; and Aurora `/models` hotswap/idle-unload
      telemetry pills.
- [x] **Ignition Core Builder Pipeline — Single-Node (Validate → Estimate → Ignite):**
      1. *Compatibility validator (`POST /api/catalog/ignition/validate`):* checks
         any recipe alias, HF `org/repo[@sha]`, or HF URL across `main`,
         `diffusion`, and configured fork recipe sources, checking local
         `models_dir` weight readiness and falling back to HF API metadata for
         unknown repos.
      2. *Rough VRAM & TP placement estimator:* evaluates supported TP sizes
         against live cluster node memory (`Store` + GB10 headroom buffer),
         per-Spark idle status, and synthesizes single-node and copyable
         multi-node (`--ranks`/`--rendezvous` + peer `ignition join`) commands.
      3. *Managed single-node Ignition runner (`POST /api/catalog/ignition/build`,
         `/cancel`, `/help`, `/stream`):* targets any idle Spark locally or over
         SSH (saving directly to that Spark's `~/.cache/flare/cores` while other
         Sparks keep serving), persists state to `state/ignition-jobs.json`
         (`0600`), guards per-node exclusivity with `control`, exposes inline
         `ignition export MODEL --help`, and integrates into Aurora `/catalog`.
- [x] **Multi-Node & Stacked Parallel Ignition Slots:**
      Multi-slot durable `IgnitionPool` (`state/ignition-jobs.json`, migrating
      legacy `ignition-job.json`) supporting disjoint parallel builds across
      idle Sparks (`2× TP2`, `4× TP1`, `1× TP2 + 2× TP1`, scaling to larger
      clusters), coordinated multi-rank SSH orchestration (Rank 0 `export` +
      peer `join --rank R --ranks N ADDR:PORT` for both `ignition` and
      `ignition-diffusion`, automatic `--roce-ring`/`--roce-chain`/direct CX-7
      selection, `--transfer-streams`, fail-fast cross-rank teardown, and
      selective per-job or fleet-wide cancel), plus Aurora's stacked Ignition
      workspace modal with live cluster Spark capacity strip and dynamic gray
      `+` parallel slot card.
- [x] **HyperFlare Video Generation (`/v1/videos`, `NVIDIA/hyperflare-inference#1019`):**
      NVENC H.264 + co-emitted FLAC audio fast-start MP4 support: parses video/audio
      output modalities, `video_variants` (`size`/`frames`/`fps`/`seconds`/`has_audio`),
      and `video_i2v` capabilities in `prom.rs`; advertises `"/v1/videos"`,
      `video_generation`, `supported_video_sizes`, and `flare.video_*` in `/v1/models`
      & `/v1/model/info`; proxies `POST /v1/videos` (JSON + multipart I2V + model-less
      auto-routing/hotswap), merged `GET /v1/videos`, `GET /v1/videos/{id}`,
      zero-buffering HTTP `Range` (`206`/`416`) `GET /v1/videos/{id}/content`, and
      `DELETE /v1/videos/{id}` in `uplink/src/openai/videos.rs` with **sticky rank-0
      job routing** (plus post-restart fallback probing) and active video-job idle /
      hotswap eviction protection; surfaces `[VIDEO]`/`I2V`/`Audio` badges, variant
      specs, and clip telemetry in `chaldea top` and Aurora.
- [x] **Multi-model, multi-ComfyUI, and multi-AI-service topologies (Uplink complete):**
      Supports running multiple independent models and auxiliary AI services
      across arbitrary subsets of Spark nodes (e.g., on 2 nodes: 1 model on
      `spark-0` + 1 model on `spark-1` + 2 ComfyUI instances; on 4 nodes:
      `TP2 + TP2` running the same or different models; or 4+ independent
      single-node models alongside 4 ComfyUIs or other AI services):
      - [x] **Concurrent Orbit groups & fabric topology awareness (`[topology]`):**
        Physical `ring` / `chain` / `switched` placement solver (`GET /api/cluster/placements?tp=N`
        and core-inspect report integration) auto-selecting direct / `--roce-chain`
        (e.g. TP3 contiguous arcs on a 4-Spark ring) / `--roce-ring` (full ring),
        rejecting diagonal non-adjacent pairs, two-tier cold NFS vs local NVMe
        storage (`models_dir` vs `cores_dir` + `POST /api/cores/push` + opt-in
        `read_in_place` `<rank0>:` prefixing), full multi-group peer rank-0 URL &
        `orbit.toml` IP resolution in `prom.rs`, targetable `"group"` on
        `POST /api/benchmark`, and `Tab`/`[`/`]` multi-group switching +
        overlap-aware `[m]` modal in `chaldea top`.
      - [x] **Generalized multi-node service registry (`services.rs`, `[[service]]` + `services.json`):**
        Supports `docker`, `systemd`, `command`, and `monitor` drivers across any
        Spark node (local or SSH), `kind = "comfy"` (busy-queue aware),
        `kind = "http"` (`/health` + `/v1/models` model discovery), and
        `kind = "tcp"` (bounded TCP connect readiness probe on `tcp://<host>:<port>`,
        excluded from `:7979` OpenAI routing), per-service `stop_on_quiet_hours`
        opt-out (exempting selected services from Quiet Hours while preserving
        UPS, Down Fleet, and maintenance stop coverage), live
        `GET/POST/DELETE /api/services*`, `POST /api/services/{id}/{start,stop}`,
        `GET /api/services/{id}/logs` SSE, `chaldea service list|add|rm` CLI
        (including `--kind tcp` and `--no-quiet-hours-stop`),
        node-scoped KV-cache overlap warnings, backwards-compatible `[comfy]`
        shorthand, packaged `uplink/examples/comfyui/` + multi-node `chaldea init`
        installer, starter compose templates under `uplink/examples/services/`,
        and an on-demand `uplink/examples/systemd/orca-server.service` unit template.
      - [x] **Replicated `TP2 + TP2` serving & dynamic OpenAI pass-through router (`openai.rs`, `[openai]`):**
        Optional dedicated listener (default `0.0.0.0:7979`, zero `/api/*` control routes,
        dedicated inference Bearer auth) serving live `GET /v1/models` and zero-buffering
        streaming `POST /v1/{chat/completions,completions,embeddings,responses}` routed by
        `"model"` across active rank-0 endpoints (plus optional `kind = "http"` services)
        with least-loaded `(active + pending)` replica selection for replicated `TP2 + TP2`.
      - [x] **Dynamic OpenAI gateway / Bifrost sync hooks (`gateway.rs`, `[[gateway_hook]]`):**
        Debounced live model-change watcher + `GET /api/gateway` + `POST /api/gateway/sync`
        supporting outbound `webhook` (`POST`/`PUT`, `chaldea` JSON or `empty` payload,
        unified `reqwest`/`rustls` HTTP/HTTPS transport with Bearer auth) and `command` hooks, surfaced in Aurora's
        Models page (Unified Endpoint bar + Sync Gateways button) and System audit/config views.
      - [x] **Scheduled quiet hours / off-hours unload (`quiet_hours.rs`, `[quiet_hours]`):**
        User-configured day/hour schedules (e.g., 02:00–08:00 local time) to
        gracefully stop running Flare groups and controllable AI services plus
        optional OS page-cache purge to free unified RAM and lower Spark idle
        power draw — never deleting cores or model files on disk, deferring
        when active inference runs, with optional wake-up reload
        (`last_running` or `saved_groups`) and one-click Aurora snooze/run-now
        overrides.
      - [x] **Architectural hardening & config lifecycle:** Scoped & expiring API
        keys (`read < control < admin`, `chaldea key scope|expire`), typed domain
        enums + restart-safe operation reconciliation, structured `tracing` logs
        + `/api/self-metrics` (Prometheus & JSON), `schema_version = 1` +
        forward-compatible unknown-field warnings (`--strict-config`), unified
        `reqwest`/`rustls` HTTP client, modular `uplink/src/api/*` layout,
        non-destructive auto-upgrading `chaldea init`, `chaldea doctor`
        `config_features` check, and post-update reminders in `chaldea update`.
      - [x] **Decoupled fleet power controls & NUT UPS protection (`ups.rs`, `aurora/src/lib/server/power.ts`):**
        Standalone and post-upgrade fleet/node reboot & shutdown (`POST /api/maintenance/{reboot,shutdown}`,
        peers-first then controller, busy-workload guards), read-only NUT `upsd`
        monitor (`[ups]`, `GET /api/ups`, inert `ERR DATA-STALE`, debounce →
        immediate unload → timed/`LB`/`FSD`/`low_battery_pct` shutdown →
        configurable `stay_idle`/`resume_last` restore), and Aurora server-side
        NUT/webhook **Wake Fleet** & **Graceful Power-Cycle** (`AURORA_NUT_*`,
        `.env.example`, `/data/power.json`).
      - [x] **Fleet-wide HyperFlare updater & parity verifier (`flare_update.rs`, `[flare_update]`, `chaldea-flare-update`):**
        Pins one commit SHA via `git ls-remote`, builds `flare` (`helios` +
        `flare-cli`), optional `selene-manager` (shared target dir), and
        optional `hyperflare-recipes` `uv sync` + `heliopause`/`ignition`
        overlay in parallel across all Sparks, installs symlinks & runs
        `flare agent install` only if every Spark compiles cleanly
        (`agents_untouched` guarantee), and verifies fleet-wide SHA/version/agent
        parity with live Aurora SSE logs, fork/branch defaults editor, and
        `chaldea init` / `chaldea doctor --fix` helper sync.
