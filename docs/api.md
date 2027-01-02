# Chaldea HTTP & SSE API Reference

Chaldea exposes four distinct HTTP surfaces with separate authentication models
and listener boundaries:

- **Uplink Control API (`:7575`, default `127.0.0.1:7575`):**
  All routes except `GET /api/health` and `GET /api/ready` require
  `Authorization: Bearer <API_KEY>` created with
  `chaldea key new [NAME] [--scope read|control|admin] [--expires-in <DURATION>]`
  (`--scope` defaults to `admin` for backwards compatibility; manage existing
  keys via `chaldea key scope`, `chaldea key expire`, `chaldea key reset`,
  `chaldea key list`, and `chaldea key revoke`). Keys carry one of three
  ordered privilege scopes (`read < control < admin`; legacy entries in
  `keys.toml` without `scope` default to `admin`, while unknown fields fail
  parsing — refusing startup and keeping the prior in-memory keyring on live
  reload).
- **Uplink OpenAI Router (`:7979`, default `0.0.0.0:7979`, `enabled = false` by default):**
  Requires `Authorization: Bearer <OPENAI_KEY>` (or `x-api-key` with
  fail-closed multi-header consistency) when `[openai].require_auth = true`
  (default). `GET /health` is unauthenticated. Exposes zero `/api/*` control
  routes, blocks Helios control paths (`/v1/sleep`, `/v1/wake_up`,
  `/v1/is_sleeping`, `/v1/cache/*`, `/v1/worker`) with `404` before
  authentication, provides both `POST /tokenize` and `POST /v1/tokenize`, and
  multiplexes HTTP/2 (`h2c`) gRPC `ContinuationService` with `identity`-only
  encoding (non-`identity` `grpc-encoding` headers or compressed frames fail
  closed with Trailers-Only `grpc-status: 12` `UNIMPLEMENTED` and
  `grpc-accept-encoding: identity`).
- **Aurora Web Server (`:3000`):**
  Authenticates browser sessions with salted `scrypt`-backed session cookies
  (`/data/auth.json`, mode `0600`) and enforces CSRF validation (`Origin`
  matched against configured `ORIGIN` and `Sec-Fetch-Site` restricted to
  `same-origin` or `none`) on all state-changing `POST`, `PUT`, `PATCH`, and
  `DELETE` requests. Unauthenticated API routes are limited to the exact
  `PUBLIC_API_PATHS` allowlist: `/api/auth/login`, `/api/auth/logout`,
  `/api/auth/setup`, `/api/auth/status`, `/api/health`, `/api/ready`, and
  `/api/aurora/health`. All other `/api/*` routes require an authenticated
  session (unless `AURORA_DISABLE_AUTH=true`) and proxy server-side using
  `UPLINK_API_KEY` or the gateway's loopback `X-Chaldea-Admin-Token`.
- **Inference Gateway (`:3001`, `chaldea-gateway`):**
  Authenticates inference clients with SQLite-backed virtual keys
  (`sk-chaldea-vk_...`) supplied via `Authorization: Bearer` or `x-api-key`
  (enforcing fail-closed multi-header consistency and rejecting static Uplink
  keys). `GET /health` is unauthenticated, `GET /metrics` requires
  `Authorization: Bearer <CHALDEA_GATEWAY_METRICS_TOKEN>` (`404` when unset),
  and the loopback-only admin API (`127.0.0.1:0` or optional Unix socket,
  proxied by Aurora under `/api/inference/*`) requires an ephemeral per-boot
  `X-Chaldea-Admin-Token`. HTTP/2 (`h2c`) gRPC `ContinuationService` enforces
  `identity`-only encoding identically to Uplink `:7979` (`grpc-status: 12`
  `UNIMPLEMENTED` with `grpc-accept-encoding: identity`).

### Uplink Control API (`:7575`) Privilege Scopes

- **`read`** — Observation and diagnostic routes (cluster, telemetry, logs,
  catalog including offline `POST /api/catalog/cores/describe`, benchmark
  reports & sandboxed artifacts, audit, doctor, redacted config with secret URL
  paths redacted, `POST /api/groups/build-command`, and single-host
  `POST /api/groups/plan`). Note that opt-in query flags such as
  `?refresh=1`, `?check_updates=1`, and `?ssh=1` perform read-only network/SSH
  probes on demand.
- **`control`** — Everything in `read` plus serving lifecycle control (start,
  stop, sleep, wake, switch, ping, crash dismissal, cancel operation,
  services/ComfyUI start/stop, full-stack start/stop/restart, Down Fleet,
  benchmarks, gateway sync, cache purge, notify test, Orbit fabric probe,
  Quiet Hours snooze/run-now).
- **`admin`** — Full authority, adding validated settings & draft/saved notify
  tests (`/api/settings*`), safe Uplink restart (`/api/system/restart`), live
  idle-unload overrides (`/api/gateway/idle-unload`), fleet lease breaks,
  companion-tool upgrades, fleet OS updates/reboots/clear, fleet HyperFlare
  updates/clear, Ignition core builds, model/core deletion & GC, core
  push/relocate, downloads, group launch/rm, Quiet Hours schedule updates, and
  service registration/deregistration (fail-closed default for any unclassified
  route).

Missing, invalid, or expired Uplink control keys return `401 Unauthorized`; valid keys lacking
the route's required scope return `403 Forbidden` and record a rate-limited
(per-key, per-route 60 s dedupe) `auth_forbidden` entry in `audit.jsonl`. Responses are newline-terminated JSON
(`application/json`) or Server-Sent Events (`text/event-stream`). Timestamps are
Unix milliseconds; memory and disk sizes are bytes. Errors return
`{"error": "..."}` with an appropriate `4xx`/`5xx` status code.

---

## 1. Health, Config & Diagnostics

| Route | Method | Description |
|---|---|---|
| `/api/health` | `GET` | **Unauthenticated.** Liveness + honest subsystem summary (`200 OK` with `"status": "ok" \| "degraded"`, `"healthy": bool`, `"degraded_reasons"`, Uplink `version`, process-unique `instance_id`, TLS state, `flare` version, `orbit_backend`, wire availability, and `metrics_stream` health). |
| `/api/ready` | `GET` | **Unauthenticated.** Readiness probe returning the same payload as `/api/health` (including `instance_id`) with `200 OK` when healthy or `503 Service Unavailable` when degraded (metrics stream down or Flare/Orbit backend unavailable). |
| `/api/config` | `GET` | Active configuration (`schema_version`, forward-compatibility `warnings`, and redacted secrets: `notify.token` → `has_token`, `notify.token_env` sanitized, `notify.ntfy_url` and `gateway_hooks[*].url` userinfo/paths redacted to `/<redacted>`, TLS private key omitted, API keys and Orbit controller key never returned). |
| `/api/settings` | `GET` | **Admin scope.** Returns the editable settings whitelist grouped as `{settings_path, groups:[{name, fields:[{key, label, help, kind, value, configured, ...}]}], warnings, restart_required}` with effective values from `uplink.toml` (covering cluster, SSH, OpenAI router & hotswap including `openai.hotswap.wake_sleeping_groups`, webhook `gateway_hooks`, notifications, Quiet Hours, UPS, retention, `[astrolabe]` `output_dir`/`timeout_seconds`, and catalog paths/sources). `catalog.recipes` and `catalog.cores` use `kind: "table_list"` with per-column `columns` metadata (`text`, `optional_text`, `tri_state_bool`) and `max_items`; `gateway_hooks` uses `kind: "gateway_hooks"` returning redacted webhook and read-only command hook entries (`name`, `enabled`, `kind`, `readonly`, `url`, `method`, `payload`, `timeout_seconds`, `has_token`, `token_env`, `header_envs`, `inline_headers`, `command_summary`); other kinds are `bool`, `int`, `string`, `optional_string`, `string_list`, `string_map`, `enum`, and `secret`. `optional_string` fields with `format: "absolute_path"` (`catalog.cores_dir`, `astrolabe.output_dir`, `ssh.orbit_config`) require absolute paths when set; `notify.ntfy_url` uses `format: "ntfy_topic_url"` (requiring `http://`/`https://`, a host, no trailing slash or empty/dot segments, and a final `1..=64` ASCII `[A-Za-z0-9_-]` topic segment, permitting reverse-proxy subpaths); `notify.token` uses `format: "bearer_token"` (rejecting a leading `Bearer ` prefix); `astrolabe.timeout_seconds` accepts `10..=86400`. Secrets and non-whitelisted keys are never returned. Executable paths (`astrolabe.program`, `catalog.hf_program`), `kind = "command"` gateway hooks, and environment-variable selectors (`notify.token_env`, `gateway_hook.token_env`, `gateway_hook.header_envs`) are config-file-only and are not writable through this API. |
| `/api/settings` | `POST` | **Admin scope.** Body `{"changes": {"key.path": value}}`. Validates whitelisted keys by type/range/enum/format (including absolute paths, `ntfy_topic_url`, and raw `bearer_token` without a leading `Bearer ` prefix), normalizes lists, catalog source tables, and `gateway_hooks` webhook rows (`original_name`, `name`, `enabled`, `url`, `method`, `payload`, `timeout_seconds`, write-only `token`/`clear_token`; `name` rejects `#` while `original_name` accepts disambiguated `#N` names up to 72 bytes; preserves existing `token_env`, `headers`, `header_envs`, and all `kind = "command"` hooks untouched while rejecting unknown/command/env keys with `400`), writes `uplink.toml` atomically in a single validation pass with mode `0600` plus a `0600` `.bak` backup while preserving comments/formatting and unknown keys, and audits `settings_updated` with `changed_keys` names only (never values). Returns `{changed_keys, settings, restart_required}`; changes take effect after an Uplink restart. |
| `/api/settings/notify/test` | `POST` | **Admin scope.** Tests `[notify]` delivery against `"draft"` (unsaved form values layered over saved `uplink.toml`), `"saved"` (current `uplink.toml` + `uplink.env`), or `"runtime"` (in-memory startup config) without restarting Uplink. Body `{"source": "draft"\|"saved"\|"runtime", "ntfy_url"?: "...", "token"?: "...", "clear_token"?: bool, "title"?: "...", "message"?: "..."}` (defaults to `"draft"` when URL/token overrides are supplied, else `"saved"`). Validates `ntfy` topic URLs (including topic path and no trailing slash) and rejects leading `Bearer ` prefixes on draft tokens (`400`), returns `404` when no `ntfy_url` is configured, `502` on delivery error (including a sanitized, secret/topic-redacted summary of `ntfy`'s JSON `error` field when present), or `200 OK` `{ ok, source, ntfy_url, title, latency_ms }` (with `ntfy_url` redacted) and records a `notify_test_sent` audit entry. |
| `/api/system/restart` | `POST` | **Admin scope.** Safely restarts Uplink to apply saved `uplink.toml` settings. Body `{"force"?: bool}` (default `false`). Unless `force: true`, refuses with `409 Conflict` and `{"error": "...", "busy": {"lease": {owner, reason}\|null, "active_streams": N, "active_video_jobs": N, "hotswap_active": bool}}` while a `FleetLease`, active `:7979` streams, video jobs, or hotswaps are in flight. Returns `409` in unsupervised foreground mode; in systemd user-service or detached-daemon mode, audits `system_restart_requested` and returns `202 Accepted` `{ ok: true, mode: "systemd"\|"detached", previous_instance_id }` before restarting. Clients can poll `GET /api/health` until `healthy == true` and `instance_id != previous_instance_id`. |
| `/api/fleet/lease` | `GET` | Current holder of the unified fleet-wide exclusion lease (`{ "lease": { owner, reason, acquired_at } \| null }`, `read` scope). |
| `/api/fleet/lease/break` | `POST` | Admin escape hatch (`admin` scope) that forcibly clears a wedged fleet-wide exclusion lease and records a `fleet_lease_broken` audit event (`{ "broken": bool, "previous": ... }`). |
| `/api/fleet/down` | `POST` | Gracefully stops all idle Flare groups and controllable services across the fleet (`control` scope, holding `FleetLease` across probing and stopping). Returns `200` (`already_idle: true`) if all nodes are reachable and nothing runs, `202` (`operation`, `stopping_groups`, `stopping_services`) when unloading, or `409` (`fleet is busy` when `FleetLease` or another control operation is held, `active_workloads: [...]` when any workload / in-flight proxied OpenAI request / hotswap is active, or an unreachable-node error) without stopping anything. |
| `/api/doctor?ssh=1` | `GET` | Runs Chaldea's preflight diagnostic checks (config, API key/TLS perms, `flare`, `orbit.toml`, ConnectX-7 RDMA links, models dir, legacy path migration, stray `$HOME` Astrolabe Tetris HTML artifacts, tools, services; pass `ssh=1` to also probe peer SSH reachability). |
| `/api/doctor/fabric` | `POST` | **Control scope, single-flight (`409` while another fabric probe runs).** Opt-in read-only fabric diagnostics; body `{"mode": "ring"}` (default `ring`) or `chain`, optionally combined with `proxy` and/or `switch-only` (for example `{"mode":"chain,proxy"}`). Appends `flare orbit discover` and `flare orbit check` results; Chaldea never passes `--write`. |
| `/api/tools?check_updates=1` | `GET` | Companion tool inventory (`flare`, `astrolabe`, `hf`, `corona`, `orca-server`, plus custom `[[tools]]` overrides; each entry includes `repo` for building a project hyperlink, `upgradeable: bool`, and, when a newer version exists without an allowlisted updater, a one-line `upgrade_hint`). For `hf`, the inspected executable is always `catalog.hf_program` (a `[[tools]]` override may adjust metadata but cannot redirect it). `astrolabe` is upgradeable when it reports v0.1.2+ (native self-update) or resolves under `~/.cargo/bin`; a standalone-installer `hf` is upgradeable when it reports v2.0.0+. Passing `check_updates=1` runs 15-minute cached GitHub/PyPI update checks (skipping tools with `check = "none"`). |
| `/api/tools/orca-server/upgrade` | `POST` | Runs the allowlisted `orca-update-server --yes` helper from `~/.local/bin` or `PATH` (`Admin` scope, single-flight guarded, executed in a detached server task so HTTP/proxy disconnects cannot interrupt an in-flight install) to upgrade `orca-server` from `stablyai/orca` GitHub Releases while preserving stopped on-demand state or cleanly restarting if active. Returns `200 OK` with `{ tool, previous_version, new_version, output }`, or `400` (disabled in `[[tools]]`), `404` (helper missing), `409` (upgrade already in progress), `502` (helper failed), `504` (180s timeout). |
| `/api/tools/hf/upgrade` | `POST` | Runs the allowlisted non-interactive native `hf update` when the configured `hf` binary reports v2.0.0+ and resolves inside the official standalone installer venv (`~/.hf-cli/venv` or `$HF_HOME/cli/venv`), or `uv tool upgrade huggingface_hub` / `pipx upgrade huggingface_hub` for uv/pipx installs (`Admin` scope, single-flight guarded, detached server task). Returns `200 OK` `{ tool, previous_version, new_version, output }`, or `400` when the configured binary is outside those installs, too old for `hf update`, or the tool is disabled, `409` while a previous upgrade is in progress or an `hf download` is running, `502` on updater failure, `504` on timeout. |
| `/api/tools/astrolabe/upgrade` | `POST` | Runs the allowlisted native `astrolabe update` when the binary reports v0.1.2 or later, falling back to `cargo install --locked --git https://github.com/original-el8/astrolabe --force` for older cargo-installed binaries (`Admin` scope, single-flight guarded, detached server task). Returns `200 OK` `{ tool, previous_version, new_version, output }`, or `400` when cargo is missing or the binary is neither native-updatable nor cargo-installed, `409` while a previous upgrade is in progress, `502` on failure, `504` on timeout. |
| `/api/notify/test` | `POST` | Sends a test `ntfy` notification using `[notify]` (defensively stripping any redundant leading `Bearer ` prefix from hand-edited tokens). Optional body `{"title":"...","message":"..."}`. Returns `404` when `[notify].ntfy_url` is unset, or `502` with a sanitized, secret/topic-redacted summary of `ntfy`'s JSON `error` field on non-2xx responses. |
| `/api/gateway` | `GET` | Unified `:7979` OpenAI router status, active/dormant routes, hotswap policy/counters (including effective `idle_unload_minutes`, configured `idle_unload_minutes_config`, `idle_unload_minutes_override`, `wake_sleeping_groups`, and `wakes_succeeded`/`wakes_failed`/`wakes_coalesced` counters), and redacted `[[gateway_hook]]` sync status (`read` scope). |
| `/api/gateway/sync` | `POST` | Manually fires all enabled `[[gateway_hook]]` webhooks/commands (`control` scope). |
| `/api/gateway/idle-unload` | `POST` | Sets a live persisted override for `[openai.hotswap].idle_unload_minutes` (`admin` scope): body `{"idle_unload_minutes": N}` with `0..=10080` (`0` disables) or `{"reset": true}` to clear the override. Persists to `state_dir/openai-idle-unload.json` (mode `0600`; removed on reset) and applies on the next watchdog tick without editing `uplink.toml` or restarting Uplink. Returns `200 OK` with `{ "idle_unload_minutes", "idle_unload_minutes_config", "idle_unload_minutes_override" }`, or `400` on an invalid/contradictory body. |

---

## 2. Cluster, Placements & Cache Purge

| Route | Method | Description |
|---|---|---|
| `/api/cluster` | `GET` | Live per-node state: reachability, unified/discrete memory, GPU readings + NVML power/clocks/throttling/processes, core-cache `disk_free`, local + SSH `host` telemetry (CPU %, RAM, Grace socket power, net/disk/RDMA I/O, `rdma_links` state, Gb/s, lifetime `errors` counters, rolling 5-minute `errors_delta` for active alerting without stale false positives, and `last_error_at`), Orbit `agent` identity metadata (`cli_version`, `os`, `arch`, `instance_id`, `self_update`, `roce_transport` — populated from Orbit `HELLO` frames when reachable and cleared on unreachable transitions), plus `comfy` and `services` arrays when configured. |
| `/api/cluster/placements?tp=N` | `GET` | Computes all physically valid free node placements for `tp` ranks under `[topology]` (`ring`, `chain`, or `switched`), returning `free_nodes`, `busy_nodes`, `unreachable_nodes`, `rdma_degraded_nodes`, `used_ports`, and each valid option's `nodes`, `roce_flag` (`--roce-ring` / `--roce-chain` / `null`), `transport`, and `port_suggestion`. |
| `/api/cluster/purge` | `POST` | Runs the configured `pre_start` cache-purge command on demand through the operation serializer (`202`, live SSE logs via `/api/operation/stream`, audited; `404` if `pre_start` is empty). |

---

## 3. Model Groups, Command Builder & Inference Ping

| Route | Method | Description |
|---|---|---|
| `/api/groups` | `GET` | Saved groups (state, model, URL, core, nodes, active/pending requests, running launch & ranks, and launch `sleeping` / `sleep_level`), unsaved running launches, retained exited runs, unreachable nodes, active/last `operation`, and `last_crash` (including `likely_oom`, `reason`, and per-node `node_memory_free` at exit; expires automatically after 24 hours and auto-clears when the crashed group resumes serving). |
| `/api/groups/crash/dismiss` | `POST` | **Control scope.** Explicitly clears any recorded `last_crash` event across all connected clients (`200 OK` `{ "cleared": bool }`). |
| `/api/groups/build-command` | `POST` | Validates a structured `OrbitRunSpec` and returns `{ args, command, persistent, dry_run, nodes, roce_flag, transport, warnings }`. A local core path pointing at a directory containing `model.safetensors` is auto-resolved to that file. Automatically selects `--roce-chain`/`--roce-ring` (with optional `roce_proxy: true` -> `--roce-proxy`), rejects non-adjacent diagonals on `ring`/`chain` topologies, emits CX-7 RDMA link-down preflight warnings for multi-node targets, and keeps cold-storage paths local-NVMe staged by default (pass `read_in_place: true` to opt into `<rank0>:` prefixing under `topology.shared_models_mount`). Optional `audio_voices_dir` must be an absolute safe path and is emitted as `--audio-voices-dir` for uploaded TTS voices. Optional `sleep_on_idle` (`off` or a positive duration such as `30s`/`5m`/`1h`), `sleep_on_idle_level` (`auto|1|2`), and boolean `wake_on_request` emit `--sleep-on-idle`, `--sleep-on-idle-level`, and `--wake-on-request` for Helios idle sleep (HyperFlare `v0.7.9+` supports multi-host `Execution.async_transfers` tiered-MoE sleep/wake and pure-diffusion `--sleep-on-idle`/`--wake-on-request`, while level 1 remains unsupported on unified-memory nodes). Optional `core_parameters` (`[{ "name": "...", "value": 3.5 }]`, max 64 entries; names `1..=64` ASCII chars matching `[A-Za-z0-9_][A-Za-z0-9_.-]*`; finite FP32 values; last-wins deduplication sorted by name) emits `--core-parameter NAME=VALUE`; passing `--core-parameter` via `extra_args` is rejected with `400`. Optional `allow_origins` (`string[]`, max 16 unique canonical `http://host[:port]` or `https://host[:port]` entries; rejects wildcards, paths, queries, fragments, userinfo, port `0`, whitespace/control chars, and `"null"`) emits repeatable `--allow-origin <origin>` flags for direct Helios browser access; passing `--allow-origin` via `extra_args` is rejected with `400`. |
| `/api/groups/plan` | `POST` | **Read scope.** Runs single-host `flare plan <CORE> [--offline] --json` on the controller or a selected single peer Spark (`node` or 1-element `nodes`, optional `gpus`, optional `allow_remote` boolean defaulting to `false`, plus validated placement/memory/policy fields from `OrbitRunSpec`, including `--memory-limit` values such as `96G`, `-16G`, `0.85`, or `greedy`; filters out launch-only, peer, and trust flags and leaves trust stores, downloads, and listeners untouched). Local filesystem paths and requests with `allow_remote: false` (default) always pass `--offline` with zero network egress. When `allow_remote: true` is set for a validated remote Hugging Face repository reference (`ORG/REPO[@REV]`), `--offline` is omitted so HyperFlare `v0.8.1+` can inspect signed core metadata via bounded HTTP Range requests without downloading weights (emitting `source.download_bytes` / `source.download_files` in `raw` and optional top-level `download_bytes` / `download_files`). Rejects multi-node specs (`nodes.length > 1`) with `400` (pointing operators to `dry_run` for multi-host Orbit placement). Parses upstream `deployment_candidates` (`deployment` + `outcome`), `ranks[0].estimated_cache_and_pool_bytes` (falling back to `estimates.cache.device_pools[].bytes` and legacy `estimates.pool_bytes`), `ranks[0].memory_class`, and `estimates.concurrency_reason`. Returns `200 OK` `{ node, command, deployment, candidates: [{ id, selected, reason }], estimates: { pool_bytes, concurrency, device_kv_tokens, host_kv_tokens }, concurrency_reason?, memory_class?, download_bytes?, download_files?, raw }` (optional `concurrency_reason`, `memory_class`, `download_bytes`, and `download_files` are omitted when absent). Returns `422 Unprocessable Entity` with Flare's stderr when no candidate fits the requested memory budget, `501 Not Implemented` when the installed `flare` binary predates `v0.7.10` (`plan` subcommand absent), and `504 Gateway Timeout` if planning exceeds its bounded timeout (15 s local / 30 s remote). |
| `/api/groups/launch` | `POST` | Executes a structured `OrbitRunSpec` (including validated `core_parameters` -> `--core-parameter NAME=VALUE` and `allow_origins` -> `--allow-origin <origin>`). When `dry_run: true`, runs synchronously and returns `200` with placement output; otherwise launches asynchronously (`202` operation, respecting node-scoped `holders`). Setting `persistent: true` passes `--persistent` so **Flare itself** writes `orbit.toml`. |
| `/api/groups/{name}/start` | `POST` | Starts a saved group (`202`). Returns `409` with `{"holders": [...]}` when another running group holds any of its nodes; surfaces KV-overlap and CX-7 RDMA link-down warnings in `operation.warning`. |
| `/api/groups/{name}/stop` | `POST` | Stops a running group (`202`). Refuses with `409` and `{"busy": {"group","active","pending"}}` while requests are active/queued unless `{"force": true}` or `{"drain": true, "drain_timeout_seconds": 120}` (waits in phase `"draining"` until idle before stopping; add `"force": true` to fall through on timeout). |
| `/api/groups/{name}/sleep` | `POST` | Puts a running group into Helios GPU sleep (`202` operation, phase `"sleeping"`). Optional body `{"level": "auto" \| 1 \| 2 \| null, "timeout_seconds": 30}`; `null` or an omitted `level` means `auto`, which resolves to level 2 on unified-memory or unknown-memory nodes and level 1 only on verified discrete-GPU nodes, while an explicit `1`/`2` overrides it. Refuses already-sleeping or stopped groups (`409`), `1` when any node is unified-memory or its memory kind is unknown (`400`), and timeout outside `1..=3600` (`400`). HyperFlare `v0.7.9+` supports multi-host `Execution.async_transfers` tiered-MoE sleep/wake and pure-diffusion sleep/wake, while level 1 remains unsupported on unified-memory nodes. The operation runs `flare orbit sleep` and records its reclaimed-bytes output in the operation log. |
| `/api/groups/{name}/wake` | `POST` | Wakes a sleeping running group (`202` operation, phase `"waking"`). Runs `flare orbit wake`; refuses groups that are stopped or not sleeping (`409`). Sleep/Wake are Control-scoped and exist only on `:7575`, never on the `:7979` OpenAI router. |
| `/api/switch` | `POST` | Body `{"to": "GROUP", "force": false, "drain": false, "drain_timeout_seconds": 120}`: optionally drains active requests, stops overlapping holder groups, runs `pre_start`, then starts `GROUP` (`202`). |
| `/api/groups/{name}` | `DELETE` | Removes a stopped saved group via `flare orbit rm NAME` (`200`). Refuses running groups (`409`). Never edits `orbit.toml` directly. |
| `/api/groups/{name}/ping` | `POST` | Live end-to-end OpenAI probe (`GET /v1/models` + `POST /v1/chat/completions` with `max_tokens: 1`, `temperature: 0`). Optional body `{"prompt":"...","max_tokens":1,"timeout_seconds":15}`. Returns `{ ok, group, url, model, status, latency_ms, reply, error }`. |
| `/api/groups/{name}/logs?launch=ID` | `GET` | **SSE (`line`, `end`).** Streams `flare orbit attach` output for the running launch (or a named retained launch). |

### Operations (`202 Accepted` Lifecycle)

Only one cluster control operation runs at a time (`409` with the active
`operation` when busy).

| Route | Method | Description |
|---|---|---|
| `/api/operation` | `GET` | Snapshot of the active or most recent operation (`id`, `kind`, `group`, `state`, `phase`, `launch`, `warning`, `error`, `log`, and monotonic `log_seq` counting every appended line across the 400-line ring). |
| `/api/operation/stream` | `GET` | **SSE (`state`, `line`).** Emits initial state snapshot followed by live phase transitions and command log lines; `line` payloads include `{id, line, seq}` with the monotonic `log_seq`. |
| `/api/operation/cancel` | `POST` | Requests cooperative cancellation of the running operation (`202`; `409` when idle). |

---

## 4. Telemetry & Metrics

| Route | Method | Description |
|---|---|---|
| `/api/metrics?window=600&group=NAME` | `GET` | Live cluster snapshot plus columnar time-series history (up to `3600` seconds) for nodes (including Orbit `agent` metadata `{ cli_version?, os?, arch?, instance_id?, self_update, roce_transport }` while reachable), serving groups, and (when `[ups]` is enabled) NUT UPS wall power (`ups.live` + `ups.series.{at,load_w,load_pct,battery_charge,on_battery}`), including peak rates (`peaks.{prefill_tps, generation_tps, c1_generation_tps}` for prefill, aggregate batched decode, and pure single-stream `c=1` decode) and enriched Prometheus `detail` (step ms, per-depth MTP, `mtp_accept_rate`, `mean_toks_per_step`, `draft_rounds`, `speculative_draft_tokens`, `swapped_requests`, `finish_reasons`, `sampling_clamps`, CUDA graphs, prefix cache, dynamic `engram` & `kv_codec`, `diffusion` (plus optional `model.preview_images` for streaming diffusion previews), `encode` (`embeddings_total`, `rerank_total`, `encode_launches`, plus `model.embedding_dim` and `model.score_dim`), Flare v0.7.5 KV-page gauges `request_kv_pages`/`request_kv_tokens`/`reserved_kv_pages`/`kv_cache_usage_ratio`/`cached_kv_pages_pinned`/`cached_kv_pages_idle`, Linux `process_*` gauges, and HyperFlare v0.7.7+ `request_metrics` when exposed: `HistogramSummary` `{ count, sum, mean?, p50?, p95?, p99? }` for `queue_seconds`, `prefill_seconds`, `decode_seconds`, `inference_seconds`, `e2e_seconds`, `ttft_seconds`, `tpot_seconds`, `itl_seconds`, `prompt_tokens`, `prefill_computed_tokens`, `generated_tokens`, `max_tokens`, `preemptions`, `choices`, and `max_choice_generated_tokens`, plus `output_limited_total`, `cache_lookup_tokens_total`, `cache_reused_tokens_total`, `prefix_cache_token_hit_rate`, `prefix_cache_live_token_hit_rate`, HyperFlare v0.8.1+ host-tier prefix cache fields `host_cache_lookup_tokens_total`, `host_cache_reused_tokens_total`, `host_cache_token_hit_rate`, and `host_cache_live_token_hit_rate`, `parked_requests`, `admission_rejections`, and `admission_rejections_total`). Each node's `memory_kind` is `unified`, `device`, or `unknown` until a GPU sample establishes the memory model; sleep guards treat `unknown` like unified memory and fail closed for explicit level 1. |
| `/api/metrics/prometheus` | `GET` | **Auth-gated (`read` scope).** Prometheus `0.0.4` text exposition exporter (`chaldea_cluster_*` and `chaldea_flare_*` namespaces, collision-free with `/api/self-metrics`) for Grafana/Prometheus scraping: stream liveness & sample timestamp, cluster reachability, per-node host/CPU/memory/I/O (omitted while unreachable), per-GPU utilization/temp/power/clocks/throttling, ConnectX-7 RDMA link state + cumulative `rdma_errors_total` + trailing 5m `rdma_errors_delta_5m`, running serving group throughput/TTFT/KV/swapped/MTP/finish-reasons/sampling-clamps/Engram/KV-codec, HyperFlare v0.7.7+ per-group `chaldea_flare_request_<metric>_{count,sum,p50,p95,p99}{group}` (for histograms with `count > 0`), `chaldea_flare_requests_output_limited_total{group}`, `chaldea_flare_cache_lookup_tokens_total{group}`, `chaldea_flare_cache_reused_tokens_total{group}`, `chaldea_flare_prefix_cache_token_hit_rate{group}`, HyperFlare v0.8.1+ host-tier prefix cache metrics `chaldea_flare_host_cache_lookup_tokens_total{group}`, `chaldea_flare_host_cache_reused_tokens_total{group}`, and `chaldea_flare_host_cache_token_hit_rate{group}`, `chaldea_flare_parked_requests{group}`, `chaldea_flare_admission_rejections_total{group,reason}`, and fresh NUT UPS telemetry. |
| `/api/metrics/stream` | `GET` | **SSE (`sample`).** Emits the live view immediately and on every 1 Hz sample. |
| `/api/self-metrics` | `GET` | **Auth-gated (`read` scope).** Uplink's own operational counters & gauges (HTTP requests/latency by matched route, auth failures, SSE subscribers, metrics stream health/restarts, supervised task restarts, operation outcomes, gateway hooks, OpenAI router including `chaldea_openai_hotswaps_total{outcome="..."}` with `wake_succeeded`/`wake_failed`/`wake_coalesced` and JSON `openai.hotswaps.wakes_{succeeded,failed,coalesced}`, active keys). Returns Prometheus `0.0.4` text format by default, or JSON via `?format=json` / `Accept: application/json`. |

Example `prometheus.yml` scrape configuration (create a least-privilege key with `chaldea key new prometheus --scope read`):

```yaml
scrape_configs:
  - job_name: chaldea-cluster
    scrape_interval: 15s
    metrics_path: /api/metrics/prometheus
    scheme: https
    authorization:
      credentials_file: /etc/prometheus/chaldea_read_token
    static_configs:
      - targets: ["192.0.2.10:8443"]

  - job_name: chaldea-uplink
    scrape_interval: 30s
    metrics_path: /api/self-metrics
    scheme: https
    authorization:
      credentials_file: /etc/prometheus/chaldea_read_token
    static_configs:
      - targets: ["192.0.2.10:8443"]
```

---

## 5. Cached FLARE Cores & Storage Cleanup

| Route | Method | Description |
|---|---|---|
| `/api/cores` | `GET` | Per-node Orbit core cache inventory (`flare orbit cores --json` or wire protocol): cached cores, verified status, `cache_bytes`, and `disk_free`. |
| `/api/cores/local?node=NAME` | `GET` | Lists prepared FLARE model versions via `flare models list --json --offline` (locally on controller, or on peer `NAME` over SSH). |
| `/api/cores/inspect-trust?core=PATH` | `GET` | Inspects a local FLARE core's `publisher.json` trust metadata (`read` scope; strictly restricted to canonical paths inside `catalog.cores_dir`, `catalog.models_dir`, or Flare's core cache). |
| `/api/cores/push` | `POST` | Stages a HF FLARE core (`ORG/REPO` + optional `revision`) or cold-storage core (`/mnt/models/.../model.safetensors`) directly into target Sparks' local NVMe Orbit caches via `flare orbit push --to N1,N2` (validates `[topology]` ring/chain adjacency, auto-adds `--roce-chain`/`--roce-ring` + optional `roce_proxy: true`, streams live progress on `/api/downloads/stream`, and invalidates `/api/cores`). |
| `/api/cores/relocate` | `POST` | Body `{"dir_name":"...","destination":"cold_storage"|"node","target_node":null,"delete_source":false,"dry_run":false}` (`admin` scope): copies a local core subdirectory from `catalog.cores_dir` to cold storage (`catalog.models_dir`) or a peer node's `cores_dir` while refusing running-group cores (`409`) or already-existing destinations (`409`), and optionally deletes the source copy after layout verification. With `dry_run: true`, returns `200 OK` synchronously without taking a fleet lease or touching disk (exact paths, transfer size, planned commands, warnings). With `dry_run: false`, returns `202 Accepted` with a cancellable background `DownloadJob` (`mode: "relocate"`) holding `FleetLease`, streaming live progress over `/api/downloads/stream` and cancellable via `POST /api/downloads/cancel`. |
| `/api/cores/remove` | `POST` | Body `{"spec":"MODEL@VERSION","clear_default":true,"nodes":[],"confirm":true,"dry_run":false}`: removes a cached prepared model via `flare models remove` (locally or across named peer `nodes` over SSH). With `dry_run: true`, validates guards without requiring `confirm: true` or holding a fleet lease and returns per-node commands and estimated bytes without invoking `flare`. |
| `/api/cores/gc` | `POST` | Body `{"prune":false,"downloads":false,"nodes":[],"dry_run":false}`: reclaims unused core storage via `flare models gc --json` locally or across named peer `nodes`. With `dry_run: true`, validates guards without holding a fleet lease or executing `flare` and returns per-node planned commands and current cache totals. |

---

## 6. Auxiliary Services & Legacy ComfyUI

| Route | Method | Description |
|---|---|---|
| `/api/services?refresh=1` | `GET` | All configured (`[[service]]`, `[comfy]`) and dynamically registered (`services.json`) auxiliary services with live health, latency, busy queue counts, and loaded `models`. |
| `/api/services/{id}` | `GET` | Single service live status, redacted config view (`url`/`public_url` credentials stripped; `start`/`stop`/`log`/`pid_file` summarized as `has_*` booleans), and `source` (`"config"` or `"dynamic"`). |
| `/api/services` | `POST` | Dynamically registers a new service (`201 Created`) in `services.json`. Accepts `driver`: `"docker"`, `"systemd"` (user units only over HTTP), or `"monitor"` on known cluster nodes (rejects `"command"`, `systemd_user: false`, and any non-empty `log`/`start`/`stop`/`pid_file` fields over HTTP with `400`). `log` paths in `uplink.toml` are validated: they must be an absolute or `~/` path with no `..` traversal components, must not target sensitive locations (`~/.config/chaldea`, `~/.ssh`, `~/.netrc`, `~/.git-credentials`, `~/.cache/huggingface/token`, `/etc/shadow`, `/etc/shadow-`, `/etc/gshadow`, `/etc/sudoers`, `/etc/sudoers.d`, `/root/.ssh`, `/proc/self/environ`), and controller-local logs are checked on their canonical path when a log stream starts (remote-node logs receive lexical validation on the controller only, and `~/` for a remote-node service is expanded against the controller's `$HOME`). Invalid entries are ignored with the validation reason in the warning log; a config or `services.json` entry whose only invalid field is `log` is kept with logging disabled so it remains listed and stoppable. |
| `/api/services/{id}` | `DELETE` | Deregisters a dynamic service (`200`). Refuses static `uplink.toml` entries (`409`). |
| `/api/services/{id}/start`, `/stop` | `POST` | Starts or stops any managed service locally or over SSH on its `node` (`202` operation). Refuses busy `comfy` queues unless `{"force": true}`. |
| `/api/services/{id}/logs` | `GET` | **SSE (`line`, `end`).** Streams `docker logs -f`, `journalctl -f`, local file tail, or remote SSH `tail -F`. |
| `/api/comfy`, `/api/comfy/{start,stop,logs}` | `GET`/`POST` | Backwards-compatible shorthand routes when `[comfy]` is configured. |
| `/api/full/{start,stop,restart}` | `POST` | Combined Flare + ComfyUI lifecycle operations (Flare starts first; ComfyUI stops first; `/stop` and `/restart` also accept `drain` / `drain_timeout_seconds`). |

---

## 7. Catalog, Pre-Download Reports & Downloads

| Route | Method | Description |
|---|---|---|
| `/api/catalog/recipes?refresh=1` | `GET` | Statically parsed `hyperflare-recipes` from `main` + configured forks (`main` / `fork_new` / `fork_override` badges), local `models_dir` revision & `CONFIG_SHA256` verification, disk free space + `is_network_fs`, and exact `hf download` commands. |
| `/api/catalog/cores?refresh=1` | `GET` | Discovers published `*-FLARE` repositories across configured HF orgs/repos with hardware branch detection (`gb10`, `gb202`, `gb300`, `-tpN`), live cluster compatibility matching, `cached_on_nodes` badges per variant, local `cores_dir` + `flare_core_cache` paths, `local_dirs`, and `cores_dir` free space + `is_network_fs`. Each variant's `local_status` compares the sidecar's recorded commit (or the consensus commit from HF's local-dir `.cache/huggingface/download/*.metadata` for older downloads) against the remote branch `target_commit`: `up_to_date` only when they match, `update_available` when the branch has advanced, `present_unverified` when the directory exists without a sidecar, and `not_downloaded` otherwise. `local_status_verified` is true only when both local and remote commit hashes were known; `local_commit` is included when resolved. Disagreeing or truncated metadata leaves the status unverified instead of choosing an arbitrary first entry. |
| `/api/catalog/cores/inspect?url=...` | `GET` | Dynamically inspects any HF FLARE URL or `owner/repo[@rev]` and returns a pre-download confirmation `report`: hardware variants + `cached_on_nodes`, sizes, disk-fit check on `cores_dir` (with `storage_warning` if on NFS/SMB), Engram files, README-extracted `gb10` run flags, topology-aware `valid_placements` + `suggested_nodes` + `suggested_roce_flag` + `suggested_port`, and `flare download` / `hf download` commands. |
| `/api/catalog/models/search?q=...&platform=...&tp=...&topology=...&all=false` | `GET` | **Read scope.** Runs hardware- and TP-aware Hugging Face FLARE catalog search via local `flare models search --json` (HyperFlare `v0.8.0+`, 15 s timeout, 2 MiB output cap, zero shell/SSH interpolation). Validates `q` (`0..=128` printable non-control characters, passed strictly after `--` when non-empty), optional `platform` (`[A-Za-z0-9._-]{1,32}`), optional `tp` (`1..=64`), optional `topology` (`single-host` \| `multi-host`), and optional `all` (`true` \| `false`). Auto-fills `platform`, `tp`, and `topology` from live cluster GPU hardware when omitted (`multi-host` only when more than one reachable GPU node exists; returns `400` if effective `tp == 1` with explicit `topology=multi-host`). Returns `200 OK` `{ supported, reason?, query?, platform?, single_gpu_only?, tensor_parallel?, topology?, filtered?, metadata?, hidden?, models: [{ id, title?, publisher?, downloads?, likes?, last_modified?, tags?, platforms?, deployments?, verified?, gated?, description? }] }`. Returns `200 OK` with `supported: false` and `models: []` when the installed `flare` binary lacks `models search`, `504` on timeout, and `502` on upstream lookup or JSON parse errors. |
| `/api/catalog/cores/describe` | `POST` | **Read scope.** Inspects a local or cached FLARE core offline via `flare inspect <CORE> --frontend --json` (and optional `--deployment <ID>`) on the controller or a named cluster `node` without GPU/CUDA access, weight loads, or trust-store mutations. Body `{"core": "ORG/MODEL[@REV]" \| "/contained/path", "node"?: "spark-0", "deployment"?: "gb10-tp4"}`. Rejects invalid core references, path traversal, or uncontained absolute paths outside `catalog.cores_dir`, Flare's core cache, or `topology.shared_models_mount` with `400`. For multi-deployment cores when `deployment` is omitted, falls back to `flare inspect <CORE> --unverified --json` to enumerate `deployments[].id` without failing on deployment ambiguity and inspects the first deployment automatically. Returns `200 OK` `{ core, node, deployment, deployments, reasoning, reasoning_effort: { values, default_value } \| null, speech, captured_draft_depths?: [{ draft_tokens, batch_capacities }], raw }` (`captured_draft_depths` is populated from `speculation.captured_draft_depths` on HyperFlare `v0.8.1+` speculative cores and omitted when empty). |
| `/api/catalog/ignition` | `GET` | Returns active and recent managed Ignition core build jobs (`active[]`, `current`, `history`, persisted in `state/ignition-jobs.json`), live per-Spark `nodes[]` readiness (`idle`, `ignition_busy`, `active_job_id`, `busy_groups`, free RAM/disk), contiguous idle `placements[]` for `TP1..TPN`, and `free_idle_nodes`. |
| `/api/catalog/ignition/validate` | `POST` | Validates a recipe alias, HF `org/repo[@sha]`, or HF URL against all configured `[[catalog.recipes]]` sources (`main`, `diffusion`, forks), matches native Diffusers checkpoints only by `model_index.json` `_class_name` against recipe checkpoint pipeline classes (text `architectures` alone never match), computes rough per-TP VRAM/headroom fit against live node RAM, checks local `models_dir` weight readiness and `models_dir_shared`, and synthesizes single-node and multi-node (`--ranks`/`--rendezvous` + peer `join --rank R --ranks N ADDR:PORT`) commands. When exactly one recipe declares the repository's pipeline class, `status` is `architecture_match`; when several do, it is `ambiguous_architecture`. Both return `ignitable: false` so callers must confirm explicitly. |
| `/api/catalog/ignition/help?model=...&kind=...&node=...` | `GET` | Runs `<ignition\|ignition-diffusion> export <MODEL> --help` on the selected Spark (15 s timeout, 2-slot concurrency cap returning `429` when saturated, bounded output) so clients can inspect recipe-specific flags, defaults, and limits inline. |
| `/api/catalog/ignition/build` | `POST` | *(Admin)* Starts a managed single-node (`node` or 1-element `nodes`) or multi-node (`nodes[]` or `tp_size > 1`) `ignition export` / `ignition-diffusion export` build on disjoint idle Spark(s) (with coordinated peer `join` ranks, automatic `--roce-ring`/`--roce-chain`/direct CX-7 selection, `--transfer-streams`, and optional unified `--tp`/`--fail-on-divergence`). Multiple builds run concurrently on disjoint Spark subsets while other Sparks keep serving. Returns `202 Accepted` with `{ job }`. |
| `/api/catalog/ignition/cancel` | `POST` | *(Admin)* Cancels one running Ignition build (`{"job_id": N}`) or all active builds (`{}` / empty body), terminating local process groups and remote SSH PTYs across every rank cleanly. |
| `/api/catalog/ignition/stream` | `GET` | SSE stream of `state` (`IgnitionJob`) and `line` (`{"job": N, "line": "..."}`) events for all active/recent Ignition core builds. |
| `/api/catalog/inventory` | `GET` | Unified cluster storage & model inventory: `cold_storage` (`models_dir` NFS checkpoints & promotable archived cores), controller `local_cores_dir`, per-Spark hot NVMe `nodes[]` caches (`flare orbit cores`), a cross-node `by_core` consistency matrix (rows include optional resolved `parent_model`), fast content-addressed `fingerprint` / `shard_fingerprint` hashes (`model.safetensors.index.json` stream-hashed in full and validated with a streaming JSON parser, other metadata files up to 2 MiB, plus weight shard manifest without hashing multi-GB payloads; `.cache` download metadata/lock entries are ignored for completeness and only `.incomplete`/`.part` markers are counted), and `diagnostics` flagging cross-Spark mismatches (with resolved `parent_model` and per-node byte sizes including exact bytes when rounded labels collide, such as `spark-0: 412.0 MiB (432000000 B), spark-1: 397.7 MiB (417000000 B)`), reclaimable redundant copies / verified cold-vs-hot mirrors, and incomplete downloads. Only genuine FLARE cores (`local_cores_dir`, FLARE markers, `deployments/`, or a FLARE-looking repository/directory name with a top-level `.safetensors` file) expose `promotable_core_path`. |
| `/api/downloads` | `GET` / `POST` | Lists current/recent download & push jobs (`GET`) or starts an allowlisted `hf download` (`mode: "hf"`), `flare download` (`mode: "flare"`), or multi-node `flare orbit push` (`mode: "flare"` + `nodes: ["spark-2","spark-3"]`) job (`POST`, `202`) with disk-space precheck. Ignition checkpoints go to cold storage `catalog.models_dir`, HF FLARE cores go to local NVMe `catalog.cores_dir`, and `mode: "flare"` + `nodes` stages directly onto the target Sparks' local NVMe over CX-7. Completed `hf` downloads write a `.chaldea-source.json` sidecar with the requested `revision` and the resolved HF `commit` hash so catalog cores can detect newer branch commits. `POST /api/downloads` holds a transient `FleetLease` only while publishing a job, so it returns `409 fleet is busy` while maintenance, Down Fleet, HyperFlare updates, model start/stop, or benchmarks hold the lease. Once running, controller-only `hf download` and local `flare download` release the lease, so `start`/`stop`/`switch`/hotswap and benchmarks remain available during long downloads; fabric-saturating `orbit push` and `relocate` still acquire it for their lifetime. A new `hf download` also returns `409` while an `hf` upgrade holds its single-flight slot. Maintenance reboot/shutdown/update, `models/delete`, and `cores/relocate` check the active download directly, and Ignition refuses to build from a checkpoint directory an active `hf download` is still writing (symlink-aware). |
| `/api/downloads/cancel` | `POST` | Cancels the active download (`202`). |
| `/api/downloads/stream` | `GET` | **SSE (`state`, `line`).** Live download progress and output. |
| `/api/models/delete` | `POST` | Body `{"dir_name":"...","target":"models"|"cores","confirm":true,"dry_run":false}`: safely deletes a direct subdirectory inside `catalog.models_dir` (default) or `catalog.cores_dir` (rejects path traversal, symlinks, active downloads, and in-use models). With `dry_run: true`, validates all guards without requiring `confirm: true`, taking a fleet lease, or mutating disk and returns exact canonical path, file count, sample files, fingerprint, and `would_free_bytes`. |

---

## 8. Benchmarks (`astrolabe`)

| Route | Method | Description |
|---|---|---|
| `/api/benchmark` | `GET` / `POST` | `GET` returns `astrolabe` availability, `catalog` (all profiles, suites, aliases, thinking & agg modes), active/last run (raw `report`, structured `parsed` digest + `headline`, `discord_card`, and generated `artifacts[]`), and `history`. `POST` starts a run (`202`; `group` required when 2+ groups serve simultaneously) with working directory isolated to `[astrolabe].output_dir` (defaulting to `<state_dir>/benchmarks/artifacts`). |
| `/api/benchmark/artifacts/{name}` | `GET` | **Read scope.** Downloads a generated Astrolabe benchmark artifact (e.g., Tetris HTML) from the configured artifact output directory as a sandboxed attachment (`Content-Type: application/octet-stream`, `Content-Disposition: attachment; filename="<name>"`, `X-Content-Type-Options: nosniff`, `Content-Security-Policy: sandbox`). Enforces strict basename validation (`[A-Za-z0-9._-]`, canonical containment without symlink escape, 32 MiB cap; returns `400`/`404`/`413` on violation). |
| `/api/benchmark/stream` | `GET` | **SSE (`state`, `line`).** Live `astrolabe` output and completion state (including `parsed` metrics and `artifacts` on finish). |
| `/api/benchmark/cancel` | `POST` | Cancels the running benchmark (`202`). |

**Supported `POST /api/benchmark` fields:**
- `group`: target serving group (optional when only 1 group serves)
- `profile`: `"quick"` (default), `"c1"`, `"standard"`, or `"full"`
- `suites`: array of any combination of:
  - Perf: `"all"`, `"smoke"`, `"prefill"`, `"decode"`, `"mixed"`
  - Coding: `"tetris"` (one-shot HTML/Canvas/Web Audio Tetris benchmark)
  - Reasoning/consistency evals: `"hotel"` (`hotel-lights`, `lights`), `"estonia"` (`estonia-v2`), `"estonia-long"`, `"lavd"` (`lavd-test`, `ledger-lavd`), `"needle-checksum"` (`needle`, `checksum`)
  - Agentic tool calling: `"tool-eval"` (`tool-eval-bench`)
  - Speculative decoding (Astrolabe v0.1.6+): `"speed-bench"` (`speedbench`, `speed-qual` — NVIDIA SPEED-Bench Qualitative 11-domain τ/MTP% suite) and `"speed-bench-throughput"` (`speed-tp`, `speedbench-throughput` — ISL 1K–100K × entropy × concurrency sweep)
- `thinking`: `"auto64"` (default), `"uncap"`, or `"no-think"`
- `agg_mode`: `"overlap"` or `"sustained"`
- Eval overrides: `eval_runs` (`1..=1000`), `eval_concurrency` (`1..=256`), `eval_max_tokens` (`0..=262144`, `0` = unbounded)
- Tool-eval overrides: `tool_eval_parallel` (`1..=64`), `tool_eval_hardmode` (`bool`), `tool_eval_max_turns` (`1..=200`), `tool_eval_timeout` (`30..=3600`), `tool_eval_temperature` (`0.0..=2.0`)
- SPEED-Bench overrides: `speed_bench_per_category` (`0..=1000`, `0` = full split), `speed_bench_categories` (`string[]`), `speed_bench_isls` (`1k`/`2k`/`4k`/`8k`/`16k`/`32k`/`64k`/`100k`/`128k`), `speed_bench_entropies` (`low_entropy`, `mixed`, `high_entropy`), `speed_bench_concurrency` (`1..=256`), `speed_bench_max_tokens` (`64..=32768`), `speed_bench_skip_gated` (`bool`)

Each completed run populates `parsed` (`smoke`, `prefill`, `decode`, `mixed`, `tetris`, `evals[]`, `tool_eval`, `speed_bench`, optional per-request `timings` aggregating `samples`, `prompt_ms_{mean,p50,p95}`, `predicted_ms_{mean,p50,p95}`, and `{prompt,predicted}_per_second_mean`, plus human-readable `headline[]`), generated `artifacts[]` (`{ name, kind, bytes }`), the raw Astrolabe JSON `report`, and `discord_card`.

---

## 9. Fleet Maintenance (`apt` + `fwupdmgr` + Gated Reboot)

| Route | Method | Description |
|---|---|---|
| `/api/maintenance` | `GET` | Active or last Spark fleet update/power job (`kind`: `"upgrade" \| "reboot" \| "shutdown"`; `state`: `"upgrading_peers"`, `"upgrading_controller"`, `"awaiting_reboot"`, `"rebooting_peers"`, `"rebooting_controller"`, `"verifying_reboot"`, `"shutting_down_peers"`, `"shutting_down_controller"`, `"succeeded"`, `"completed_no_reboot"`, `"failed"`, `"cancelled"`). |
| `/api/maintenance/update` | `POST` | Runs non-rebooting upgrades on peer nodes (`N..1`) in parallel then controller (`0`), pausing in `awaiting_reboot` for log review. Refuses while models/controllable services serve unless `{"force": true}`. |
| `/api/maintenance/reboot` | `POST` | Reboots nodes (`admin` scope) either after upgrade review (`awaiting_reboot`) or **standalone** for the full fleet or selected `{"nodes": [...]}` (peers first, controller last). Refuses while models, controllable services, benchmarks, or downloads are active unless `{"force": true}`. Captures pre-reboot kernel boot IDs and transitions through `verifying_reboot` (persisted in `state_dir/maintenance.json` so controller reboots resume verification automatically on next boot) until every rebooted Spark confirms a fresh boot (`verified` → `succeeded`, clearing `needs_reboot`, or `failed` after `verify_reboot_timeout_seconds`, default `300`, `0` to disable). |
| `/api/maintenance/shutdown` | `POST` | Cleanly powers off nodes (`admin` scope) either after upgrade review (`awaiting_reboot`) or **standalone** for the full fleet or selected `{"nodes": [...]}` (peers first, controller last). Refuses while models, controllable services, benchmarks, or downloads are active unless `{"force": true}`. |
| `/api/maintenance/dismiss`, `/clear`, `/cancel` | `POST` | Dismisses the reboot gate without rebooting, clears a finished job's persisted logs (`Admin`, returns `200 OK` `{ cleared: bool, job: null }` and broadcasts SSE `cleared`, or `409` while active / `awaiting_reboot`), or cancels an active upgrade / post-reboot verification. |
| `/api/maintenance/stream` | `GET` | **SSE (`state`, `line`, `cleared`).** Per-node live upgrade logs (`{ job, node, line }`), job state transitions, and clear notifications. |

> **Durable job state (`state_dir`, mode `0600`):** Maintenance (`maintenance.json`), Fleet HyperFlare updates (`flare-update-job.json`), catalog downloads (`download-job.json`), and Ignition core builds (`ignition-jobs.json`, migrating legacy `ignition-job.json`) persist state transitions atomically alongside `last-operation.json`. On Uplink restart, interrupted active jobs reconcile cleanly to `failed`, `awaiting_reboot` is preserved, `shutting_down_controller` reconciles to `succeeded`, and `rebooting_controller`/`verifying_reboot` automatically resumes post-reboot readiness verification.
>
> **Post-reboot verification (`[maintenance]`):** `verify_reboot_timeout_seconds` (default `300`, `0` disables) and `verify_reboot_poll_seconds` (default `5`, clamped to `1..=min(timeout, 60)`). By default Uplink reads `/proc/sys/kernel/random/boot_id` and `/proc/uptime` locally on the controller and over SSH on peers. An optional `verify_boot_cmd = ["/path/to/probe"]` receives `<node>` as its final argument and must print line 1 = boot ID and line 2 = uptime in decimal seconds (used as fallback evidence if no pre-reboot `boot_id` baseline was captured; without either a changed `boot_id` or bounded uptime, verification fails closed rather than false-positiving).

---

## 9a. Scheduled Quiet Hours (Off-Hours Unload & Optional Auto-Resume)

Runtime unload only: gracefully drains and stops running Flare groups and optional auxiliary AI services (plus optional OS page-cache drop) during user-selected local days and hours. **Never** deletes model weights, prepared FLARE cores, or saved group definitions on disk. Unattended scheduled unloads of running Flare groups with `force_after_drain = false` defer when the live metrics stream is stale or offline so active inference is not interrupted blindly.

| Route | Method | Scope | Description |
|---|---|---|---|
| `/api/quiet-hours` | `GET` | `read` | Returns the persisted `QuietHoursConfig`, host timezone/local time, whether the cluster is currently inside the quiet window, next upcoming window, snooze status, and last unload/wake activity. |
| `/api/quiet-hours` | `POST` | `admin` | Validates (`deny_unknown_fields`) and persists Quiet Hours config (`enabled`, `days`, 24-hour `start_time`/`end_time`, `stop_services`, `purge_caches`, `drain_timeout_seconds`, `force_after_drain`, `resume_mode`: `"none" \| "last_running" \| "saved_groups"`, `resume_groups`, `resume_services`) to `state_dir/quiet-hours.json` and records a `schedule` audit entry. |
| `/api/quiet-hours/snooze` | `POST` | `control` | Body `{"action": "skip_next" \| "clear"}` (default `"skip_next"`): skips the active or next scheduled quiet window once without disabling the schedule, or clears an active snooze. |
| `/api/quiet-hours/run-now` | `POST` | `control` | Triggers an immediate runtime unload pass (`202 Accepted`; `409 Conflict` if a quiet-hours run or cluster job is already active). |

---

## 9b. NUT UPS Battery Protection

Read-only anonymous NUT `upsd` monitor (`[ups]` in `uplink.toml`) for automatic battery-event protection. `ERR DATA-STALE` is always treated as inert, and non-finite or out-of-range numeric NUT variables are rejected rather than saturated to `0`/`100` so malformed telemetry cannot trigger false low-battery actions.

| Route | Method | Scope | Description |
|---|---|---|---|
| `/api/ups` | `GET` | `read` | Live read-only NUT UPS telemetry (`status_label`, `on_line`/`on_battery`/`low_battery`/`charging`/`discharging`, `battery_charge`, `battery_runtime_secs`, `load_pct`, `estimated_load_w`, `DATA-STALE` handling) and two-stage battery-protection state (`on_battery_seconds`, `shutdown_in_seconds`, `shutdown_retry_in_seconds`, `restore_in_seconds`, cumulative `unloaded_groups`/`unloaded_services` for the active outage, `unload_on_battery` → `shutdown_after_seconds` → configurable `on_restore`: `"stay_idle" \| "resume_last"`). |

> **Aurora server-side power endpoints** (served directly by Aurora behind Aurora's session auth, never proxied to Uplink): `GET /api/aurora/power` (live NUT telemetry even when Uplink is offline + job progress), `POST /api/aurora/power/wake` (guarded UPS wake when Uplink is offline and UPS is `OL`), and `POST /api/aurora/power/cycle` (active-workload `409` gate → Uplink fleet shutdown → settle wait → UPS `OL` re-check → outlet cycle → boot confirmation).

---

## 9c. Fleet-Wide HyperFlare Update (`flare` + `selene` + `hyperflare-recipes`)

Two-stage atomic rollout (`resolving` → `building` all Sparks in parallel → `installing` peers-first only if all builds succeed → `verifying` fleet SHA/binary/agent parity).

| Route | Method | Scope | Description |
|---|---|---|---|
| `/api/flare-update` | `GET` | `read` | Returns active `FlareUpdateSettings` (persisted in `state_dir/flare-update.json` over `[flare_update]` defaults, including `channel`: `"source" \| "release"` and optional `target_version`; never exposes `helper_cmd`), `helper_installed`, current/last `job`, and latest `parity` report. |
| `/api/flare-update/config` | `POST` | `admin` | Validates the JSON payload (rejects empty/malformed bodies and unknown fields with `400 Bad Request` via `serde_ignored`; validates `channel`: `"source" \| "release"`, semver `target_version` matching `^v?[0-9]+\.[0-9]+\.[0-9]+([.-][0-9A-Za-z.-]+)?$`, and `https://`/`git@` URL, branch, and path checks) and persists default update settings to `state_dir/flare-update.json` (`0600`; persisted files ignore unknown future keys on read for downgrade safety). |
| `/api/flare-update/start` | `POST` | `admin` | Starts a fleet HyperFlare update (`202 Accepted`; `409` if Flare models, benchmarks, or Ignition builds are active unless `force: true`, or if another maintenance/Flare job is active; a local `flare download` also blocks unless `force: true`; running auxiliary `[[service]]` entries such as `orca-server` do **not** block HyperFlare updates). Accepts optional one-run overrides (`channel`, `target_version`, `core_repo_url`, `core_branch`, `core_dir`, `update_recipes`, `recipes_nodes`, `recipes_repo_url`, `recipes_branch`, `recipes_dir`, `update_diffusion_recipes`, `diffusion_recipes_repo_url`, `diffusion_recipes_branch`, `diffusion_recipes_dir`, `build_selene`, `install_agent`, `clean_dirty`, `force`, `nodes`). In `source` mode, runs the two-stage parallel git build and install workflow (on HyperFlare `v0.8.0+`, `flare selene` is built into `flare` and verified as `selene_status = "builtin"`, while legacy `< v0.8.0` checkouts still compile standalone `selene-manager`); passing `recipes_*` or `diffusion_recipes_*` overrides requires their respective update toggle to be `true` (`400` otherwise). In `release` mode, runs `flare orbit update [--version <tag>]` over Orbit wire without requiring `chaldea-flare-update`, rejects non-empty `nodes` subsets with `400`, verifies every target node reports `agent.self_update == true` (returning `409` if any node runs pre-`v0.8.0` `flare-agent`), and leaves `hyperflare-recipes` / `heliopause` on the `source` channel (`flare selene` ships inside the `flare` release binary on `v0.8.0+`). |
| `/api/flare-update/verify` | `POST` | `control` (`admin` for remote overrides) | Runs a read-only fleet parity probe. Accepts optional `channel` (`"source" \| "release"`), `target_version` (optional one-run semver tag override in `release` mode), `nodes`, `check_remote` (`true` by default; bounded to 2 concurrent calls with `429` backpressure), and (in `source` mode, `admin` key required; `403` for `control`) one-run `core_repo_url`/`core_branch`/`recipes_repo_url`/`recipes_branch`/`diffusion_recipes_repo_url`/`diffusion_recipes_branch` overrides. In `source` mode, runs `chaldea-flare-update verify` plus optional `git ls-remote` checks and returns `{ "parity": { channel: "source", parity_ok, mismatches, order, nodes (with core_sha, built_core_sha, recipes_sha, diffusion_recipes_sha, flare_version, selene_status, agent_state), remote } }`. In `release` mode, rejects non-empty `nodes` subsets with `400`, resolves the full Orbit node fleet, and verifies matching `flare_version` (against the supplied `target_version` override or saved `target_version` when set) and `agent_state == "active"` via Orbit wire `HELLO` probes (falling back to `chaldea-flare-update verify` or `flare --version` when Orbit wire is inactive) without requiring git checkouts or `core_sha`, returning `{ "parity": { channel: "release", parity_ok, mismatches, order, nodes, remote: null } }`. |
| `/api/flare-update/cancel` | `POST` | `admin` | Cancels an active fleet HyperFlare update job (`202 Accepted`). |
| `/api/flare-update/clear` | `POST` | `admin` | Clears a finished (`succeeded`/`failed`/`cancelled`) fleet HyperFlare update job while keeping the monotonic job id counter and latest parity report (`200 OK` `{ "cleared": bool, "job": null }`; returns `409` while a job is active). |
| `/api/flare-update/stream` | `GET` | `read` | **SSE (`state`, `line`, `cleared`).** Streams live job state transitions, per-node build/install/verify log lines, and `cleared` (`{ "job": null }`) when a finished job is cleared. |

> **Operator notes:** `git@` remote URLs run with `StrictHostKeyChecking=yes` (`BatchMode=yes`), so target SSH hosts must be pre-seeded in `~/.ssh/known_hosts` on the controller. `~/.local/bin/.chaldea-flare-built-sha` records both the built commit SHA and binary SHA-256; hand-rebuilding `flare` outside Chaldea will report `binary-modified` until `chaldea-flare-update install` (or a Fleet Flare Update) refreshes the marker.

---

## 10. Activity & Audit Timeline

| Route | Method | Description |
|---|---|---|
| `/api/audit?limit=100&category=...&event=...&count_total=1` | `GET` | Recent operator actions from `audit.jsonl`, newest first (up to 500). Filterable by `category` (`auth`, `control`, `schedule`, `ups`, `gateway`, `maintenance`, `downloads`, `catalog`, `benchmarks`, `cores`, `services`, `notify`) and `event` substring. Stops scanning rotated archives once `limit` is reached (`"truncated": true`, `"total": null`); pass `count_total=1` for an exact full-archive `total`. |
| `/api/audit/stream?category=...&event=...` | `GET` | **SSE (`entry`).** Streams operator actions in real time as they happen. |

---

## 11. Concrete Payload & SSE Examples

### `GET /api/cluster/placements?tp=2`

```json
{
  "topology": {
    "kind": "ring",
    "nodes": ["spark-0", "spark-1", "spark-2", "spark-3"],
    "shared_models_mount": "/mnt/models"
  },
  "tp": 2,
  "free_nodes": ["spark-2", "spark-3"],
  "busy_nodes": ["spark-0", "spark-1"],
  "used_ports": [7777],
  "placements": [
    {
      "nodes": ["spark-2", "spark-3"],
      "roce_flag": null,
      "transport": "direct",
      "port_suggestion": 7778
    }
  ]
}
```

### `POST /api/groups/build-command` & `POST /api/groups/launch`

Request:
```json
{
  "core": "/mnt/models/qwen38/model.safetensors",
  "nodes": ["spark-1", "spark-2", "spark-3"],
  "name": "qwen38-tp3",
  "persistent": true,
  "port": 7778,
  "embedding_table_storage": "disk",
  "embedding_table_cache_size": "32G",
  "embedding_table_resident_scales": true,
  "lossless_kv_compression": "gpu",
  "audio_voices_dir": "/home/operator/flare-voices",
  "sleep_on_idle": "30m",
  "sleep_on_idle_level": "auto",
  "wake_on_request": true,
  "core_parameters": [
    { "name": "temperature_scale", "value": 1.25 }
  ],
  "allow_origins": [
    "https://webui.example.com"
  ]
}
```

Response (`build-command`, `200 OK` — cold-storage paths default to staging onto each Spark's local NVMe; pass `"read_in_place": true` to opt into `spark-1:/mnt/models/...` in-place reads):
```json
{
  "args": [
    "/mnt/models/qwen38/model.safetensors",
    "--nodes", "spark-1,spark-2,spark-3",
    "--roce-chain",
    "--name", "qwen38-tp3",
    "--persistent",
    "--detach",
    "--port", "7778",
    "--embedding-table-storage", "disk",
    "--embedding-table-cache-size", "32G",
    "--embedding-table-resident-scales",
    "--lossless-kv-compression", "gpu",
    "--audio-voices-dir", "/home/operator/flare-voices",
    "--sleep-on-idle", "30m",
    "--sleep-on-idle-level", "auto",
    "--wake-on-request",
    "--core-parameter", "temperature_scale=1.25",
    "--allow-origin", "https://webui.example.com"
  ],
  "command": "flare orbit run /mnt/models/qwen38/model.safetensors --nodes spark-1,spark-2,spark-3 --roce-chain --name qwen38-tp3 --persistent --detach --port 7778 ...",
  "persistent": true,
  "dry_run": false,
  "nodes": ["spark-1", "spark-2", "spark-3"],
  "roce_flag": "--roce-chain",
  "transport": "roce-chain",
  "warnings": [
    "Core path '/mnt/models/qwen38/model.safetensors' is under shared_models_mount '/mnt/models' — Flare will stage slices into each node's fast local NVMe Orbit cache (recommended for fast startup; set read_in_place=true to stream directly from shared storage instead)."
  ]
}
```

### `POST /api/groups/{name}/ping`

Response (`200 OK`):
```json
{
  "ok": true,
  "group": "glm53f",
  "url": "http://192.0.2.10:7777",
  "model": "GLM-5.3-Flash",
  "status": 200,
  "latency_ms": 38,
  "reply": "OK",
  "error": null
}
```

### `POST /api/services` (Dynamic Registration)

Request (`driver` may be `"docker"`, `"systemd"`, or `"monitor"`; `kind` may be
`"http"`, `"comfy"`, or `"tcp"`):

- `kind: "http"` / `"comfy"` require an `http://` or `https://` `url` and probe
  HTTP readiness (plus `/v1/models` discovery for `"http"` and `/queue` busy
  tracking for `"comfy"`).
- `kind: "tcp"` requires a `tcp://<host>:<port>` `url` with an explicit non-zero
  port (`1..=65535`, IPv4, hostname, or bracketed IPv6 such as
  `tcp://[::1]:6768`, no path/query/userinfo), probes readiness via a bounded
  TCP connect without sending application bytes, rejects non-empty
  `health_path`, and is never routed through the `:7979` OpenAI router.
- `stop_on_quiet_hours` (optional `bool`, default `true`): when `false`,
  scheduled and manual Quiet Hours (`[quiet_hours].stop_services = true`) skip
  this service; UPS battery shutdown, Down Fleet, and maintenance idle gates
  still stop or guard it.

```json
{
  "id": "nemotron-embed",
  "name": "Nemotron 3.5 Embed (NVFP4)",
  "kind": "http",
  "category": "embeddings",
  "driver": "docker",
  "container": "nemotron-embed",
  "node": "spark-2",
  "url": "http://192.0.2.12:8010",
  "warn_on_flare_overlap": true,
  "stop_on_quiet_hours": true
}
```

Response (`201 Created`):
```json
{
  "service": {
    "id": "nemotron-embed",
    "name": "Nemotron 3.5 Embed (NVFP4)",
    "kind": "http",
    "category": "embeddings",
    "driver": "docker",
    "node": "spark-2",
    "url": "http://192.0.2.12:8010",
    "source": "dynamic",
    "warn_on_flare_overlap": true,
    "stop_on_quiet_hours": true,
    "state": "ready",
    "latency_ms": 4,
    "http_status": 200,
    "running": 0,
    "pending": 0,
    "busy": false,
    "models": ["nvidia/Nemotron-3.5-Embed-8B-NVFP4"],
    "checked_at": 1796429800000
  },
  "source": "dynamic"
}
```

### `GET /api/catalog/cores/inspect?url=ORG/MODEL-FLARE`

```json
{
  "cluster_platform": "gb10",
  "cluster_gpus": 4,
  "cores_dir": "/home/operator/hyperflare/flare-cores",
  "disk_free_bytes": 1400000000000,
  "repo": { "repository": "ORG/MODEL-FLARE", "variants": [] },
  "report": {
    "requires_confirmation": true,
    "recommended_revision": "gb10-tp2",
    "fits_disk": true,
    "free_nodes": ["spark-2", "spark-3"],
    "suggested_nodes": ["spark-2", "spark-3"],
    "suggested_roce_flag": null,
    "suggested_port": 7778,
    "valid_placements": [
      { "nodes": ["spark-2", "spark-3"], "roce_flag": null, "transport": "direct", "port_suggestion": 7778 }
    ],
    "readme_revision": "gb10-tp2",
    "recommended_flags": {
      "embedding_table_storage": "disk",
      "embedding_table_cache_size": "32G",
      "embedding_table_resident_scales": true
    }
  }
}
```

### Server-Sent Events (SSE) Formats

- **`GET /api/metrics/stream`**: `event: sample` — JSON live snapshot (`cluster`, `at`, `groups`, `nodes`, optional `comfy`, `services`, and `ups: { live }`, matching `GET /api/metrics` without `series`; `ups.live` is sent on the initial frame and refreshed on each 1 Hz Flare metrics tick). Each group `latest` point (and `series` column set) reports `acceptance` (`accepted_drafts / draft_rounds`), `mean_toks_per_step` (`τ = 1 + acceptance`), `accept_rate` (`accepted_drafts / verification_drafts`, clamped to `[0, 1]`), and `depth` (`verification_drafts / verification_rounds`).
- **`GET /api/operation/stream`** & **`GET /api/benchmark/stream`**:
  ```text
  event: state
  data: {"id":4,"kind":"switch","group":"qwen38","state":"running","phase":"loading"}

  event: line
  data: {"id":4,"line":"[rank 0 spark-0] Loading weights..."}
  ```
- **`GET /api/downloads/stream`** & **`GET /api/catalog/ignition/stream`**:
  ```text
  event: state
  data: {"id":2,"state":"running","model":"qwen3.8-27b","node":"spark-3"}

  event: line
  data: {"job":2,"line":"[chaldea] local binary: /home/operator/.local/bin/ignition"}
  ```
- **`GET /api/maintenance/stream`**:
  ```text
  event: line
  data: {"job":1,"node":"spark-2","line":"Reading package lists..."}

  event: state
  data: {"id":1,"state":"awaiting_reboot","any_needs_reboot":true,"any_failed":false}
  ```
- **`GET /api/audit/stream?category=control`**:
  ```text
  event: entry
  data: {"at":1796429810000,"category":"control","event":"finished","kind":"switch","group":"qwen38","key":"aurora","state":"succeeded"}
  ```

### Gateway Sync Hooks & Unified OpenAI Router

- **`GET /api/gateway`**: Returns active serving endpoints (with controller `public_host` and peer `orbit.toml` IPs resolved), configured `[[gateway_hook]]` delivery status (deliveries, failures, HTTP status, latency, last error, `header_envs` variable names — secrets redacted), and `[openai]` router telemetry (`enabled`, `listen`, `public_url`, `active_model_alias`, `active_streams`, `active_video_jobs`, `requests_total`, `errors_total`, live deduplicated `routes` with replica counts, and optional `[openai.hotswap]` policy/active-swap/counter telemetry).
- **`POST /api/gateway/sync`**: Manually fires all enabled `[[gateway_hook]]` targets (or a single named hook via `{"hook": "dsh-push"}`; returns `404` for unknown hooks and `409` for disabled hooks). Per-hook locks serialize deliveries per target without blocking unrelated hooks, so latency is bounded by the targeted hook's `timeout_seconds` (default `10s`, max `60s`). `payload = "chaldea"` webhooks include `event`, `at`, `active_models`, `added`, `removed`, `active`, and (when `[openai]` is enabled with `public_url`) `openai_url`, and record a `"gateway"` audit entry (`event = "manual_sync"`, `key = "<api-key>"`).
- **Unified OpenAI Pass-Through Router (`[openai]`, default `0.0.0.0:7979`)**: Dedicated dual HTTP/1.1 + HTTP/2 (`h2c`) listener with zero `/api/*` control routes and its own inference bearer keys (`api_keys` / `api_key_env`). Helios operational and internal control paths (`/v1/sleep`, `/v1/wake_up`, `/v1/is_sleeping`, `/v1/cache/*`, and `/v1/worker`) are explicitly blocked and return `404 Not Found` before authentication, body parsing, routing, wake, or hotswap. Every forwarded HTTP request strips client auth (`Authorization`, `x-api-key`) and browser fetch-origin headers (`Origin`, `Sec-Fetch-Site`, `Sec-Fetch-Mode`, `Sec-Fetch-Dest`) before proxying to LAN Helios so browser-based OpenAI clients are not rejected by Helios `v0.7.10+` fail-closed origin checks; responses include `x-chaldea-group` naming the serving group:
  - `GET /health` — unauthenticated router health (`{"status":"ok","models":N,"endpoints":M}`).
  - `GET /v1/models` (also `/v1/models/`, `/models`, `/models/`) and `GET /v1/models/{*id}` — live deduplicated OpenAI model list & single-model lookup (including `org/model` repo IDs, with OpenAI JSON `400` on malformed percent-encoding) built from active rank-0 Flare endpoints (plus optional `kind = "http"` auxiliary services when `include_http_services = true`). Actively serving models are always listed first, followed by the optional `[openai].active_model_alias` virtual entry (`chaldea.source = "active_alias"`, `chaldea.hotswap = false`, `chaldea.status = "active" | "idle"`, `chaldea.active_target`), followed by dormant allowlisted groups/aliases (`chaldea.status = "dormant"`) when `[openai.hotswap].enabled = true`. Propagates HyperFlare `architecture` (`modality`, `input_modalities`, `output_modalities`) and `flare` (`resolutions`, `default_resolution`, `image_editing`, `preview_images`, `video_variants`, `default_video_size`, `default_video_seconds`, `video_i2v`, `steps`, `audio_speech`, `embedding_dim`, `score_dim`) capability fields when present. `flare.audio_speech` is `true` when the model exposes audio output without image/video diffusion output; standalone audio-diffusion cores (`text->audio` with `steps`) are classified as zero-KV diffusion alongside image/video diffusion cores.
  - `GET /v1/model/info` (and `/model/info`) — auth-gated (same inference bearer key as `/v1/models` when `require_auth = true`) LiteLLM-compatible model capability list (`mode`, `supported_endpoints` including `/v1/embeddings`, `/v1/rerank`, `/rerank`, `/v1/videos`, `/v1/audio/speech`, `/v1/audio/voices`, `/v1/audio/transcriptions`, and `/v1/audio/translations`; `mode: "embedding"` / `"rerank"` for encode cores, `mode: "audio_speech"` for audio-speech cores, and `mode: "audio_transcription"` for dedicated ASR cores (`audio->text`, advertising `/v1/audio/transcriptions` and `/v1/audio/translations` instead of chat endpoints), while hybrid audio-input models (`text+audio->text`, `Audio-In`) retain chat mode and append `/v1/audio/transcriptions` and `/v1/audio/translations`; `supports_vision`, `supports_video_input` for cores declaring `"video"` in `input_modalities` distinct from `/v1/videos` generation, `supports_audio_input` for cores declaring `"audio"` in `input_modalities`, `preview_images` when the core advertises streaming diffusion image previews, `max_input_tokens` for text-, embedding-, and rerank-capable models, `embedding_dim` and `score_dim` for encode cores, `supported_sizes`, `default_size`, `supported_video_sizes`, `default_video_size`, plus `chaldea_status` for dormant/active hotswap models and for `[openai].active_model_alias` as `"active" | "idle"` even when `[openai.hotswap].enabled = false`).
  - **HTTP/2 (`h2c`) gRPC Continuations (`/flare.continuations.v1.ContinuationService/{method}` for `flare code`):** Multiplexed on `:7979` alongside HTTP/1.1 `/v1/*` routes via opaque gRPC pass-through with bounds-checked protobuf wire-tag peeking (initial-frame buffer bounded by `min(max_body_bytes, 64 MiB)` and a global 128 MiB semaphore; `identity`-only encoding — non-`identity` `grpc-encoding` headers or compressed frames fail closed with Trailers-Only `grpc-status: 12` `UNIMPLEMENTED` and `grpc-accept-encoding: identity`, and incoming `grpc-accept-encoding` is stripped upstream) supporting all 6 RPCs: `GetCapabilities`, `CreateContinuation`, `GetContinuation`, `DeleteContinuation`, client-streaming `Append`, and bidirectional-streaming `Session`. Auth uses the same inference Bearer/`x-api-key` keyring, returning gRPC Trailers-Only `grpc-status: 16` (`UNAUTHENTICATED`) on invalid/missing keys and `grpc-status: 14` (`UNAVAILABLE`) when `require_auth = true` has no keys configured. Unpinned RPCs (`GetCapabilities`, `CreateContinuation`, root `Append` without `parent_continuation_id`, and root `Session` `StartTurn` without `parent_continuation_id`) select a model by `x-chaldea-model` gRPC metadata → `[openai].active_model_alias` → sole active text model, supporting opt-in `wake_sleeping_groups` and single-flight hotswap. `ContinuationRegistry` (bounded in-memory LRU, `2048` entries, `3600` s idle TTL) captures `continuation_id` from `CreateContinuation`, `Append`, and `Session` `TurnCompleted` frames and pins follow-up `GetContinuation`, `DeleteContinuation`, `Append`, and child `Session` turns to the owning `(group, rank0_url, launch)` replica—evicting stale entries and returning immediate gRPC `NOT_FOUND` (`grpc-status: 5`) if the group restarted or hotswapped out so `flare code` re-hydrates via `CreateContinuation`. `ActiveStreamGuard` and `InflightGuard` are held across open `Append` and `Session` streams (protecting active turns and background prefills from idle auto-unload and non-forced `stop`/`fleet_down`), upstream `grpc-status`/`grpc-message` trailers pass through verbatim, and responses carry the `x-chaldea-group` header.
  - **Active-model alias (`[openai].active_model_alias`):** When configured (e.g. `active_model_alias = "active"`), `POST /v1/*` and `POST /rerank` requests naming that alias route directly to the lowest-load currently serving model (rewriting `"model"` upstream) and **never** trigger an on-demand hotswap; when no model is loaded, it fails fast with `503 no_active_model`. Chat and tokenization routes prefer chat-text targets (excluding dedicated ASR (`audio->text`) cores when another chat target is serving), while image, video, audio-speech, audio-transcription (`/v1/audio/transcriptions`, `/v1/audio/translations`), embedding (`/v1/embeddings`), and rerank (`/v1/rerank`, `/rerank`) routes prefer targets with the matching capability, falling back to the general active pool. Useful for background/heartbeat clients that should reuse whatever model is hot without waking dormant models.
  - `POST /tokenize` (and `POST /v1/tokenize`) — root-level and `/v1`-prefixed vLLM-compatible tokenizer proxy (upstream path rewritten to `/tokenize`, same inference bearer auth and body limit as `/v1/*`). Accepts raw `prompt` or chat `messages`, forwards `return_token_strs` and chat prompt options unchanged, and returns `tokens`, `count`, `max_model_len`, and `token_strs`. Explicit `model` routes to active models/alias with group-alias rewriting; omitted `model` selects the sole active text-capable model and returns `400 missing_model` when none or several are active. Tokenization never cold-starts dormant hotswap models: a known dormant target returns `503 model_not_loaded`. `/detokenize` is not exposed because upstream HyperFlare does not provide it.
  - `POST /v1/chat/completions`, `/v1/completions`, `/v1/embeddings`, `/v1/rerank`, `/rerank`, `/v1/responses`, `/v1/messages`, `/v1/images/generations`, `/v1/images/edits`, `/v1/audio/speech`, `/v1/audio/transcriptions`, `/v1/audio/translations`, and `/v1/videos` — JSON request routes plus binary-safe `multipart/form-data` for `/v1/images/edits` image/mask uploads, `/v1/audio/transcriptions` and `/v1/audio/translations` audio uploads, and `/v1/videos` `input_reference` I2V uploads (up to 64 parts, scanned off the async worker), rewrites group-name aliases to served model IDs without mutating binary parts, auto-routes omitted `"model"` on `/v1/images/*`, `/v1/videos`, `/v1/audio/speech`, `/v1/audio/transcriptions`, `/v1/audio/translations`, `/v1/embeddings`, `/v1/rerank`, and `/rerank` when strictly one matching capability-producing model is active (or strictly one dormant hotswap model with that capability is cached), balances across active replicas (`TP2 + TP2` or `4× TP1`) by preferring awake replicas first and then least `max(metrics_load, local_inflight)` with connect-failure failover, preserves request `Cache-Control` headers (such as `Cache-Control: no-store`) verbatim upstream, enforces fail-closed multi-header credential consistency across `Authorization: Bearer` and `x-api-key` (rejecting mismatched or duplicate conflicting headers with `401`), formats `413` body-limit errors as OpenAI JSON, and streams chunked/SSE responses (including streaming transcription SSE and streaming image-generation previews) directly without buffering. For very large multipart uploads, pass the exact served model ID directly to avoid the temporary rewrite buffer copy. Stateless `ENCODE` cores (HyperFlare `v0.8.0+`) advertise `flare.embedding_dim` / `flare.score_dim` on `/v1/models`, `"embedding"` / `"rerank"` modes and `embedding_dim` / `score_dim` plus `/v1/embeddings` / `/v1/rerank` / `/rerank` endpoints on `/v1/model/info`, and `detail.encode` counters (`embeddings_total`, `rerank_total`, `encode_launches`) in `/api/metrics`.
  - **Stateful HTTP Responses (`POST /v1/responses`, `GET /v1/responses/{id}`, `DELETE /v1/responses/{id}`):** Tracks created response IDs in a bounded process-local affinity registry (`1024` entries, `3600`s idle TTL refreshed on lookup/chaining, LRU eviction) capturing `"id"` from both `2xx` buffered JSON bodies (up to 16 MiB) and `2xx` SSE streams (zero-delay pass-through scanning `response.created`/event frames with a 64 KiB line cap). Subsequent `POST /v1/responses` calls supplying `previous_response_id` pin directly to the owning active replica—including model-less chaining (when `model` is omitted or equals `active_model_alias`, rewriting `active_model_alias` to the owning replica's served model ID)—while rejecting conflicting explicit models with `400 model_mismatch`, malformed IDs (outside `1..=128` `[A-Za-z0-9._-]`, `.`, `..`, slashes, or control chars) with `400 invalid_response_id`, and stopped/restarted owners (or unknown IDs across 2+ active replicas) with `404 response_not_found` (falling back to a sole active text replica after an Uplink restart). `GET /v1/responses/{id}` and `DELETE /v1/responses/{id}` forward to the owning replica and prune affinity on `2xx` delete. `Cache-Control: no-store` is forwarded verbatim to Helios.
  - **Audio Speech & Voices (`POST /v1/audio/speech`, `GET`/`POST /v1/audio/voices`, `DELETE /v1/audio/voices/{id}`):** `POST /v1/audio/speech` proxies JSON text-to-speech requests to an active audio-speech endpoint (explicit model/alias, or auto-selected when exactly one active or dormant audio-speech model exists; dormant selection uses hotswap). Buffered and streamed `wav`, `pcm`, `flac`, and `stream_format: "sse"` responses pass through without buffering, preserving `X-Audio-Sample-Rate` and `X-Audio-Channels`; upstream validation errors are returned unchanged. When multiple audio-speech endpoints are active, `GET`/`POST /v1/audio/voices` and `DELETE /v1/audio/voices/{id}` accept an explicit target selector with precedence `?model=<model-or-group>` (query parameter stripped before forwarding while preserving other query parameters) → `X-Chaldea-Model: <model-or-group>` header (stripped before forwarding) → optional multipart `model` form field on `POST /v1/audio/voices`; selectors match `active_model_alias`, exact served model ID, exact group name, or `hotswap.model_map` group (`404 model_not_found` when unknown; `400 ambiguous_model` naming distinct group names when multiple replicas match). When no selector is provided, single-endpoint routing applies (`400 missing_model` when none are serving, `400 ambiguous_model` when several are serving). `GET` lists voices and speech capabilities, multipart `POST` buffers up to `max_body_bytes` and strips any multipart `model` routing part before forwarding the remaining fields upstream (returning `400` if stripping leaves zero parts), and `DELETE` validates/percent-encodes the voice ID and forwards the deletion.
  - **Async Video Generation Routes (`GET /v1/videos`, `GET /v1/videos/{id}`, `GET /v1/videos/{id}/content`, `DELETE /v1/videos/{id}`):** Tracks async `POST /v1/videos` jobs in a bounded sticky registry (`512` entries, 24h TTL) pinning each `{id}` back to its owning rank-0 group/URL (with live fallback probing across active video-capable endpoints after restarts), merges & deduplicates `GET /v1/videos` across active video replicas with `order` (`asc`|`desc`), `after`, and `limit` cursor pagination (`first_id`, `last_id`, `has_more`), streams `GET /v1/videos/{id}/content` (`video/mp4`) with zero buffering while preserving HTTP `Range` (`206 Partial Content`, `416 Range Not Satisfiable`, `Content-Range`, `Accept-Ranges: bytes`), forwards `DELETE /v1/videos/{id}` cancellation/cleanup to the owning rank-0, rejects malformed IDs with `400`, and protects active video jobs against premature idle unload / hotswap eviction.
  - **Opt-in On-Demand Model Hotswap, Wake-Before-Routing, Persisted Registry & Standalone Idle Auto-Unload (`[openai.hotswap]`, `enabled = false` by default)**:
    - **Effective allowlist:** Combines explicit `allowed_groups` with all saved Orbit groups discovered from `flare orbit ls` when `include_saved_groups = true` (cached with a 15s TTL and invalidated on control operations), minus `exclude_groups`. When empty, automatic hotswapping fails closed for both request-driven swaps and `idle_return_group`.
    - **Persisted model registry (`state/group-models.json`, mode `0600`):** Every observed `group -> (model_id, ModelMetadata, core)` mapping is written atomically on change (off the async worker) and pruned when groups are removed, so dormant saved groups retain accurate model IDs, `max_model_len`, modalities, and saved core provenance across Uplink restarts.
    - **Single-flight swapping, caller provenance & optional LRU cap:** A `/v1/*` request targeting a dormant eligible group logs caller provenance (`client_ip`, `forwarded_for`, `user_agent`, `path`) at `INFO` and in `audit.jsonl`, coalesces up to `max_waiters` concurrent callers behind one detached `control::switch` (atomically draining and stopping node-overlapping holders *and*, when `max_loaded_groups > 0`, least-recently-used non-excluded idle disjoint groups under one `FleetLease` and one `Operation`), enforces UPS battery outage, Quiet Hours, `min_dwell_seconds` anti-thrash cooldown, conflicting-swap, and `max_waiters` guards (failing fast with OpenAI JSON `503`/`504` + `Retry-After`), records `gateway` audit entries (`source = "openai-router"`, `event = "openai_hotswap" | "openai_idle_unload" | "openai_lru_evict"`) and `chaldea_openai_hotswaps_total{outcome=...}` counters (`succeeded`, `failed`, `rejected`, `coalesced`, `timed_out`, `late_succeeded`, `idle_return`, `idle_unload`, `lru_evict`, `wake_succeeded`, `wake_failed`, `wake_coalesced`).
    - **Opt-in wake-before-routing (`wake_sleeping_groups = true`, default `false`):** Exposed in `uplink.toml` and `GET`/`POST /api/settings` (`openai.hotswap.wake_sleeping_groups` under **Hotswap & Idle**). When enabled, inference routes (`POST /v1/chat/completions`, `/v1/completions`, `/v1/embeddings`, `/v1/rerank`, `/rerank`, `/v1/responses`, `/v1/messages`, `/v1/images/*`, `/v1/audio/speech`, `/v1/videos` — excluding non-mutating `POST /tokenize`) still prefer awake replicas first when multiple replicas exist; if the chosen target is sleeping, Uplink runs a single-flight per-group `flare orbit wake` under `FleetLease`, coalescing concurrent callers (subject to UPS outage `503 hotswap_ups_outage`, Quiet Hours `503 hotswap_quiet_hours`, `max_waiters` `503 hotswap_queue_full`, and `FleetLease` `503 hotswap_busy`), waits up to `swap_timeout_seconds`, records `wakes_succeeded`/`wakes_failed`/`wakes_coalesced`, and forwards the request once awake. When `false`, requests pass straight through to Helios (relying on `--wake-on-request` if configured).
    - **Idle watchdogs:** `idle_return_group` (when eligible and `idle_return_seconds > 0`) restores a warm baseline group after idle; standalone `idle_unload_minutes` (`> 0`, works even when `[openai].enabled = false` or `[openai.hotswap].enabled = false`) gracefully drains and unloads any non-excluded serving Flare group whose monotonic per-group inactivity exceeds the threshold (requiring a live metrics stream via `Store::alive()` and honoring both router streams and direct Flare counter deltas). When both `idle_return_group` and `idle_unload_minutes` are set, `idle_return_group` stays warm (exempt from idle unload) while auxiliary groups still auto-unload. A runtime override from `POST /api/gateway/idle-unload` supersedes `[openai.hotswap].idle_unload_minutes` in the watchdog; the watchdog task is always supervised so a live override can enable or disable idle unload (including from `0`) without restarting Uplink.
    - **Live idle timeout override (`POST /api/gateway/idle-unload`, `admin` scope):** `{"idle_unload_minutes": N}` (`0..=10080`; `0` disables) writes `state_dir/openai-idle-unload.json` atomically with mode `0600`, and `{"reset": true}` removes the override and returns to the configured default. Aurora's Models gateway bar exposes the same control with quick presets and a reset button. A restart reloads the persisted override; corrupt or out-of-range files are ignored with a warning and fall back to config.
    - **`GET /api/gateway` (`openai.hotswap`):** Exposes `enabled`, `allowed_groups`, `include_saved_groups`, `exclude_groups`, `effective_allowed_groups`, `model_map`, `min_dwell_seconds`, `drain_timeout_seconds`, `swap_timeout_seconds`, `max_waiters`, `idle_return_group`, `idle_return_seconds`, `idle_unload_minutes` (effective), `idle_unload_minutes_config` (from `uplink.toml`), `idle_unload_minutes_override` (`null` or the runtime override), `idle_unload_action` (`"stop"` or `"sleep"`), `idle_unload_sleep_level` (`"auto"`, `"1"`, or `"2"`), `wake_sleeping_groups`, `max_loaded_groups`, `group_idle_seconds`, `persisted_models_count`, `active_swap`, `last_swap_group`, `last_swap_at`, and `counters` (`succeeded`, `failed`, `rejected`, `coalesced`, `timed_out`, `late_succeeded`, `idle_returns`, `idle_unloads`, `lru_evictions`, `wakes_succeeded`, `wakes_failed`, `wakes_coalesced`).
    ```toml
    [openai.hotswap]
    enabled = true
    include_saved_groups = true          # false = explicit allowed_groups only (empty fails closed)
    exclude_groups = ["bench-only"]
    # allowed_groups = ["deepseek-v4", "z-image-turbo"]
    min_dwell_seconds = 60
    drain_timeout_seconds = 30           # 0 = refuse immediately; >0 clamped to 5..=1800s
    swap_timeout_seconds = 180           # client wait budget (10..=1800s); set higher for >3m cold loads
    max_waiters = 16                     # queued callers behind the initiating swap leader
    idle_unload_minutes = 30             # standalone per-group idle unload (0 disables; live override via POST /api/gateway/idle-unload)
    idle_unload_action = "stop"          # "stop" (default) or "sleep"
    idle_unload_sleep_level = "auto"     # auto (L2 on unified memory), "1", or "2" when action = "sleep"
    wake_sleeping_groups = false         # true = Uplink runs single-flight `flare orbit wake` before routing to a sleeping group
    max_loaded_groups = 0                # 0 = topology-overlap only; >0 caps loaded groups via LRU
    # idle_return_group = "deepseek-v4"  # stays warm (exempt from idle_unload_minutes) when set
    # idle_return_seconds = 600          # 0 disables automatic idle return

    [openai.hotswap.model_map]
    z-image = "z-image-turbo"
    ```

### Aurora Inference Gateway (`chaldea-gateway`, `:3001`) & Management API (`/api/inference/*`)

When Aurora runs with `UPLINK_INFERENCE_URL` and `UPLINK_INFERENCE_KEY` configured, it supervises `chaldea-gateway` on port `3001` and exposes session-authenticated management routes on port `3000` (forwarded to the gateway's loopback admin listener with `X-Chaldea-Admin-Token`):

| Route (Aurora `:3000`, session auth) | Method | Description |
|---|---|---|
| `/api/inference/status` | `GET` | Returns `GatewayStatus` (proxied from loopback `GET /admin/status`: `state: "running" \| "standby" \| "degraded" \| "shutting_down"`, `listen_addr`, `model_prefix`, `active_streams`, `active_keys`, `total_keys`, `log_dropped_total`, `store_errors_total`, `parse_fallbacks_total`, `retention_days`, `usage_retention_days` (hourly rollup retention window in days; default `365`, `0` = unlimited, max `3650`), `uptime_secs`, plus optional `last_error`, `restart_count`, and `next_retry_at` epoch milliseconds when a supervised respawn is scheduled). Returns `200 OK` across all four states (`running`, `standby`, `degraded`, and `shutting_down`), whereas other `/api/inference/*` management routes return `503` when `standby`, `degraded`, or `shutting_down`. |
| `/api/inference/keys` | `GET` / `POST` | `GET` returns `{ keys: VirtualKeyRecord[] }` with full `key_prefix` (`sk-chaldea-vk_<12-char-id>`, never exposing secret hashes). `POST` with `{ name, notes? }` (`name` 1..=80 chars) mints a key (`201 Created`) and returns `{ key, secret }` once. |
| `/api/inference/keys/{id}` | `PATCH` / `DELETE` | `PATCH` updates `name`, `notes`, or `enabled` (`409` if revoked). `DELETE` permanently revokes the key (`enabled = false`, sets `revoked_at_ms`). |
| `/api/inference/keys/{id}/rotate` | `POST` | Replaces the key's secret hash in place (`409` if revoked), invalidating the prior secret immediately and returning `{ key, secret }` once. |
| `/api/inference/requests` | `GET` | Paginated request log query (`{ requests: GatewayRequestLog[], next_cursor }`). Query parameters: `limit` (`1..=200`, default `50`), `cursor` (`<started_at_ms>:<id>`), `key_id`, `model` (matches `COALESCE(NULLIF(served_model,''), NULLIF(requested_model,''), '_unknown')`; `model=_unknown` also includes unrouted `4xx`/`5xx` failures with empty `served_model` so Usage and Requests reconcile), `protocol` (`openai`, `anthropic`, `responses`, `continuations`, `media`, `tokenize`), `endpoint`, `status` (`100..=599`), `errors_only` (`true` matches `status >= 400 OR error_code IS NOT NULL`, including HTTP-200 gRPC failures), `from_ms`, `to_ms`. |
| `/api/inference/usage` | `GET` | Aggregated totals, hourly `buckets`, `top_models`, and `top_keys` (`GatewayUsageSummary`, returning requested `from_ms`/`to_ms` alongside hour-aligned `effective_from_ms`/`effective_to_ms`). Query parameters: `from_ms` (floored to the containing UTC hour bucket), `to_ms` (exact hour boundaries above `from_ms` are treated as exclusive so the next hour is not included), `key_id`, `model` (`_unknown` aggregates null-model rows and unrouted `4xx`/`5xx` errors whose `served_model` is empty), `cluster_id`. `top_models` and `top_keys` sort by `requests DESC, total_tokens DESC, model/key_id ASC`. |

**Public Inference Listener (`chaldea-gateway`, `:3001`, dual HTTP/1.1 + HTTP/2 `h2c`):**
- `GET /health` — unauthenticated listener liveness (`200 OK`). Distinct from Aurora's `GET :3000/api/aurora/health`.
- `GET /metrics` — optional Prometheus `0.0.4` exposition enabled when `CHALDEA_GATEWAY_METRICS_TOKEN` is configured (`Authorization: Bearer <token>`; `404` when unconfigured). Keep internal-only; never proxy publicly.
- `GET /v1/models`, `/v1/models/{*id}`, `/models`, `/models/{*id}`, `/v1/model/info`, `/model/info` — virtual-key authenticated (`Authorization: Bearer sk-chaldea-vk_...` or `x-api-key`, enforcing fail-closed multi-header consistency across duplicate or conflicting `Authorization` and `x-api-key` headers), optionally prepending `CHALDEA_GATEWAY_MODEL_PREFIX`.
- `POST /tokenize`, `POST /v1/tokenize`, `POST /rerank`, `POST /v1/*` (OpenAI including `/v1/embeddings` and `/v1/rerank`, Anthropic `/v1/messages*`, stateful `/v1/responses*`, `/v1/images/*` including streaming previews, `/v1/audio/speech`, `/v1/audio/voices*`, `/v1/audio/transcriptions` and `/v1/audio/translations` logged with `media_kind = "audio_transcription"`, async `/v1/videos*` including `Range`/`206`), and HTTP/2 (`h2c`) gRPC `/flare.continuations.v1.ContinuationService/*` (`identity`-only encoding: non-`identity` `grpc-encoding` headers or compressed frames fail closed with Trailers-Only `grpc-status: 12` `UNIMPLEMENTED` and `grpc-accept-encoding: identity`, and `grpc-accept-encoding` is stripped upstream) — authenticated by `sk-chaldea-vk_...` with fail-closed multi-header `Authorization` / `x-api-key` consistency, stripping `CHALDEA_GATEWAY_MODEL_PREFIX` and browser `Origin`/`Sec-Fetch-*` headers, forwarding upstream to `UPLINK_INFERENCE_URL` with `UPLINK_INFERENCE_KEY`, and recording asynchronous request/token/KV-cache telemetry without buffering streams.
- All `/api/*` routes, blocked Helios operational/control paths (`/v1/sleep`, `/v1/wake_up`, `/v1/is_sleeping`, `/v1/cache/*`, and `/v1/worker`), and unrecognized paths on `:3001` return `404` before authentication or upstream forwarding and are never logged to SQLite.
