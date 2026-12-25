# Gateways & Client Integration (`:7979`, Bifrost, DSH)

Chaldea exposes an optional dedicated OpenAI-compatible pass-through router (`[openai]`, default `0.0.0.0:7979`) alongside outbound topology sync hooks (`[[gateway_hook]]`). Pointing AI gateways and coding agents at `:7979/v1` instead of a raw HyperFlare port (`:7777`) keeps one stable endpoint across model switches, replicated `TP2 + TP2` launches, diffusion/omni groups, and optional on-demand hotswapping.

## 1. Enable the Unified OpenAI Router (`uplink.toml`)

Add `[openai]` to `~/.config/chaldea/uplink.toml` on the Orbit controller (`spark-0`):

```toml
[openai]
enabled = true
listen = "0.0.0.0:7979"
public_url = "http://192.0.2.10:7979/v1" # operator-facing URL shown in Aurora & hooks
require_auth = true
api_key_env = "CHALDEA_OPENAI_API_KEY"   # or static api_keys = ["sk-..."]
# active_model_alias = "active"          # routes to whatever is serving now; never triggers hotswap (503 if idle)
include_http_services = false            # set true to also route kind="http" aux services
# max_body_bytes = 33554432              # 32 MiB request limit (larger bodies return 413 payload_too_large)
# connect_timeout_seconds = 10           # 1..=60s upstream rank-0 TCP connect budget
```

Keep inference bearer keys separate from Uplink's admin keys (`keys.toml`). Listener `:7979` runs dual HTTP/1.1 + HTTP/2 (`h2c`) and serves only `/health`, `/v1/models`, `/v1/model/info`, `/tokenize`, `/v1/*` inference routes — including chat, embeddings, stateful `/v1/responses` (`POST` with `previous_response_id` replica pinning, model-less chaining, and buffered/SSE response-ID capture, plus `GET /{id}` and `DELETE /{id}`), `/v1/images/*`, streaming `/v1/audio/speech` with multi-model `/v1/audio/voices` selection (`?model=`, `X-Chaldea-Model`, or multipart `model` field), and async `/v1/videos` (`POST`, `GET`, `GET /{id}`, `GET /{id}/content` with HTTP `Range`, and `DELETE /{id}` with sticky rank-0 job routing) plus the un-versioned `/models`, `/models/{*id}`, and `/model/info` aliases — and HTTP/2 (`h2c`) gRPC `flare.continuations.v1.ContinuationService` (`flare code`). Uplink strips browser `Origin` and `Sec-Fetch-*` headers before forwarding HTTP traffic to LAN Helios (preventing `403 Forbidden` origin rejections from Helios `v0.7.10+` when browser OpenAI clients connect through `:7979`), preserves `Cache-Control: no-store` upstream, emits `x-chaldea-group` on responses, and exposes zero `/api/*` cluster-control endpoints on this port.

### Generating & Supplying the Inference API Key (`uplink.env`)

Create a `0600` environment file on the controller (`spark-0`) for Uplink's secret environment variables (`CHALDEA_OPENAI_API_KEY`, optional gateway tokens, `HF_TOKEN`, etc.):

```sh
chaldea openai keygen --write-env
```

*(Or generate manually with `install -m 0600 /dev/null ~/.config/chaldea/uplink.env && printf 'CHALDEA_OPENAI_API_KEY=sk-chaldea-%s\n' "$(openssl rand -hex 24)" >> ~/.config/chaldea/uplink.env`.)*

Ensure `EnvironmentFile=-%h/.config/chaldea/uplink.env` is present under `[Service]` in `~/.config/systemd/user/chaldea-uplink.service` (included automatically by `chaldea init --install-systemd`), then restart Uplink:

```sh
chaldea restart
```

*(Alternatively, set `api_keys = ["sk-chaldea-..."]` directly in `~/.config/chaldea/uplink.toml`, which is already mode `0600`.)*

### Optional: On-Demand Model Hotswap & Idle Auto-Unload (`[openai.hotswap]`)

To expose every saved Orbit group as a selectable model in Open WebUI, DSH, or Bifrost — automatically draining/loading on demand and unloading idle models to save unified RAM and wall power:

```toml
[openai.hotswap]
enabled = true
# Option A: dynamically discover every saved Orbit group (minus exclude_groups):
include_saved_groups = true
exclude_groups = ["bench-only"]
# Option B: explicit allowlist only (default when include_saved_groups = false; empty fails closed):
# allowed_groups = ["deepseek-v4", "z-image-turbo"]

min_dwell_seconds = 60
drain_timeout_seconds = 30       # 0 = refuse immediately when busy; >0 clamped to 5..=1800s
swap_timeout_seconds = 180       # client wait budget (10..=1800s); raise for >3m cold loads
max_waiters = 16                 # coalesced callers queued behind the swap leader
idle_unload_minutes = 30         # standalone per-group idle auto-unload (0 disables; works even if enabled = false)
# idle_unload_action = "stop"    # "stop" (default) or "sleep"
# idle_unload_sleep_level = "auto" # "auto" (L2 on GB10 unified memory), "1", or "2"
# wake_sleeping_groups = false   # true = Uplink runs single-flight `flare orbit wake` before routing to a sleeping group
max_loaded_groups = 0            # 0 = topology-overlap eviction only; >0 caps concurrent groups via LRU eviction
# idle_return_group = "deepseek-v4"
# idle_return_seconds = 600      # 0 disables automatic idle return

[openai.hotswap.model_map]
z-image = "z-image-turbo"
```

Uplink persists every observed `group → (model_id, ModelMetadata, core)` mapping atomically to `state/group-models.json` (`0600`) so dormant saved groups continue advertising accurate model IDs, `max_model_len`, modalities, and saved core provenance in `GET /v1/models` and `GET /v1/model/info` immediately after restarts. Deleted groups are pruned automatically on `DELETE /api/groups/{name}`.

`idle_unload_minutes` also works **standalone** (even when `[openai.hotswap].enabled = false` or `[openai].enabled = false`): any non-excluded serving Flare group with zero router and Flare traffic (verified against a live metrics stream, including sub-second direct requests) for `idle_unload_minutes` is gracefully drained and stopped while active sibling groups on disjoint Sparks stay hot. When both `idle_return_group` and `idle_unload_minutes` are set, `idle_return_group` stays warm (exempt from idle auto-unload) while other auxiliary groups still unload on idle; leave `idle_return_group` unset if you want all models to unload to zero. ComfyUI and auxiliary services are never stopped by idle auto-unload (use `[quiet_hours]` for scheduled full-stack unloads).

Set `idle_unload_action = "sleep"` to put an idle group into Helios GPU sleep instead of stopping it. `idle_unload_sleep_level` defaults to `"auto"` (level 2 on GB10 unified memory, level 1 on discrete GPUs). Sleeping groups can wake in two ways: either launch the group with `--wake-on-request` so Helios wakes itself on demand, or set `wake_sleeping_groups = true` under `[openai.hotswap]` (also editable in Aurora **System → Settings**) so Uplink coordinates a single-flight `flare orbit wake` before forwarding inference requests while coalescing concurrent callers and enforcing Quiet Hours, UPS outage, `max_waiters`, and `FleetLease` guards (awake sibling replicas are still preferred first, and non-mutating `POST /tokenize` never wakes a sleeping group). When neither `--wake-on-request` nor `wake_sleeping_groups = true` is active, requests routed to a sleeping server receive `503 server is sleeping`. Wake counts (`wakes_succeeded`, `wakes_failed`, `wakes_coalesced`) appear in `GET /api/gateway` and `/api/self-metrics`.

You can adjust `idle_unload_minutes` live from Aurora's **Models** gateway bar (quick presets plus a reset-to-config button) or with `POST /api/gateway/idle-unload` (`admin` scope): send `{"idle_unload_minutes": N}` (`0..=10080`, `0` disables) to set a runtime override, or `{"reset": true}` to remove it. The override is persisted atomically to `state_dir/openai-idle-unload.json` (mode `0600`) and takes effect on the next watchdog tick without editing `uplink.toml` or restarting Uplink; `[openai.hotswap].idle_unload_minutes` remains the fallback default.

After restarting Uplink (`chaldea restart`, or **Save & Restart Uplink** in Aurora **System → Settings**), verify the listener:

```sh
curl -s http://192.0.2.10:7979/health
curl -s -H "Authorization: Bearer $CHALDEA_OPENAI_API_KEY" http://192.0.2.10:7979/v1/models
```

## 2. Bifrost Setup (`:7777` → `:7979`)

If you already route traffic through **Bifrost** (`maximhq/bifrost`) pointed directly at a Flare rank-0 port (`http://<spark-0-ip>:7777`), switch that provider to Chaldea's unified router:

1. Open Bifrost's **Providers** page, select your existing Spark / Flare custom OpenAI provider, and click **Edit Provider Config → Network**.
2. Set **Base URL** to `http://192.0.2.10:7979` (**without** `/v1` — Bifrost appends `/v1/models` and `/v1/chat/completions` automatically; including `/v1` causes `GET /v1/v1/models` → `HTTP 405`).
3. Ensure **Allow Private Network** is toggled **ON** (required by Bifrost for RFC 1918 LAN IPs), and if using `[openai.hotswap]`, set **Timeout (seconds)** ≥ `swap_timeout_seconds` (for example `300`) so cold model loads do not time out.
4. Under **Configured keys** (no Extra Headers needed), click **+ Add Key** (or edit your existing key) and paste the `sk-chaldea-...` inference key from `[openai].api_keys` / `CHALDEA_OPENAI_API_KEY`. Bifrost sends configured provider keys as `Authorization: Bearer <key>` automatically. *(If `require_auth = false` on a private LAN, any non-empty placeholder string satisfies OpenAI SDKs.)*
5. Click **Refresh model list** so Bifrost discovers the models currently advertised by `GET /v1/models` (plus any dormant `[openai.hotswap]` saved groups).
6. Send a test chat completion through Bifrost and confirm the request counter increments in Aurora (`/models` → **Unified OpenAI Router** bar) or `GET /api/gateway`.

### Automatic Sync Webhook (`[[gateway_hook]]`)

Whenever the set of actively serving Flare models changes (start, stop, switch, crash, or external launch), Uplink debounces for 1.5 s and delivers a topology update to every enabled `[[gateway_hook]]`.

For Bifrost, the on-demand model discovery route is `POST /api/providers/<provider-name>/refresh-models` (body ignored, so use `payload = "empty"`):

```toml
[[gateway_hook]]
name = "bifrost-refresh"
enabled = true
kind = "webhook"
url = "http://192.0.2.20:8080/api/providers/spark/refresh-models" # replace <provider> with your Bifrost provider name
method = "POST"
payload = "empty"
timeout_seconds = 10
# token_env = "BIFROST_SYNC_TOKEN"  # only needed if Bifrost dashboard auth + Management API Keys are enabled
# [gateway_hook.header_envs]        # resolve header values from uplink.env (recommended for Basic auth / custom keys)
# Authorization = "BIFROST_AUTH_HEADER"
# [gateway_hook.headers]            # or static extra headers (redacted in GET /api/config)
# X-Gateway-Key = "custom-value"
```

- **No auth needed on open LAN Bifrost:** Test with `curl -i -X POST http://<bifrost-host>:<port>/api/providers/<provider>/refresh-models`. If it returns `200 OK`, omit `token_env`.
- **With Bifrost dashboard auth enabled:**
  - **OSS Bifrost (Basic auth — recommended via `uplink.env`):** Add `BIFROST_AUTH_HEADER="Basic $(printf '%s' 'user:pass' | base64)"` to `~/.config/chaldea/uplink.env` (`0600`) and reference it with `[gateway_hook.header_envs]` (`Authorization = "BIFROST_AUTH_HEADER"`), leaving `token_env` unset. Uplink resolves the header from the environment at delivery time without storing credentials in `uplink.toml` or exposing them in `GET /api/config`.
  - **Bifrost Enterprise (Scope-based API Keys):** Store the key as `BIFROST_SYNC_TOKEN=...` in `~/.config/chaldea/uplink.env` and set `token_env = "BIFROST_SYNC_TOKEN"` (sends `Authorization: Bearer <token>`).
  - Note that when `[openai.hotswap]` has `include_saved_groups = true`, `:7979/v1/models` already advertises every saved Orbit group whether loaded or dormant, so `[[gateway_hook]]` is completely optional and only needed when you add or delete a saved group.
- Use `payload = "chaldea"` instead of `"empty"` for custom webhooks that consume Chaldea's JSON payload (`event`, `at`, `active_models`, `added`, `removed`, `active`, plus `openai_url`).

You can also manage `kind = "webhook"` hooks (`name`, `enabled`, `url`, `method`, `payload`, `timeout_seconds`, and write-only `token`) directly in Aurora **System → Settings → Gateway Hooks** (`GET`/`POST /api/settings`). Command hooks (`kind = "command"`) and `token_env` / `headers` / `header_envs` remain config-file-only and are preserved untouched when saving through Settings.

You can inspect delivery health and trigger a manual sync from Aurora (`/models` → **Sync Gateways**) or the API:

```sh
curl -s -H "Authorization: Bearer $UPLINK_KEY" http://127.0.0.1:7575/api/gateway
curl -s -X POST -H "Authorization: Bearer $UPLINK_KEY" http://127.0.0.1:7575/api/gateway/sync
```

## 3. DeepSeek Harness (`dsh`) Model Catalog Syncing

Because Chaldea serves standard `GET /v1/models` on `:7979/v1` (and emits model-change events via `[[gateway_hook]]`), there are two ways to keep `dsh` in sync:

### Option A — Command Hook (Zero Plugin Install)

Use a `kind = "command"` gateway hook in `uplink.toml` that updates your `dsh` provider config (or calls a small sync script on the host running `dsh`) whenever models change:

```toml
[[gateway_hook]]
name = "dsh-model-sync"
enabled = true
kind = "command"
command = ["/usr/local/bin/sync-dsh-models"]
timeout_seconds = 15
```

Uplink passes five environment variables to the command:

| Variable | Contents |
|---|---|
| `CHALDEA_EVENT` | `models_changed` or `manual_sync` |
| `CHALDEA_ACTIVE_MODELS` | Comma-separated active model IDs |
| `CHALDEA_ADDED_MODELS` | Comma-separated newly serving model IDs |
| `CHALDEA_REMOVED_MODELS` | Comma-separated stopped model IDs |
| `CHALDEA_MODELS_JSON` | Full JSON payload (`event`, `at`, `active_models`, `added`, `removed`, `active`, plus `openai_url` when `[openai]` is enabled with `public_url`) |

If `dsh` already points at Bifrost (and Bifrost points at `:7979/v1`), updating Bifrost's model catalog is often the only sync needed.

### Option B — Standalone DSH / Cordis Plugin

`dsh` loads extensions via its Cordis plugin system, so model syncing can also be packaged as a separate installable DSH plugin repository (independent of Chaldea). Such a plugin would read a configured Chaldea `:7979/v1` URL (and optional Bearer token), poll `GET /v1/models` + `GET /v1/model/info` on startup or on demand, and refresh the provider's model entries in `dsh` without needing SSH or shell scripts on the controller.

## 4. Remote `flare code` (HTTP/2 gRPC Continuations) & Reverse Proxies

Listener `:7979` accepts cleartext HTTP/2 (`h2c`) gRPC requests for `/flare.continuations.v1.ContinuationService/*` alongside HTTP/1.1 `/v1/*` traffic, allowing remote `flare code` clients to authenticate with the `[openai]` Bearer key, select models via optional `x-chaldea-model` gRPC metadata (or fall back to `active_model_alias` / the sole active text model), trigger opt-in wake-before-routing or single-flight hotswap, and maintain sticky continuation affinity across replicas.

With HyperFlare `v0.7.11+`, `flare code` uses mDNS-only server discovery by default and does not connect to a remote Chaldea endpoint unless `--url https://<chaldea-host>` (or `--url http://<chaldea-host>:7979`) is passed explicitly. Passing `--url` still inherits `[server].api_key` or `[server].api_key_file` from the client's `~/.config/flare/config.toml` for Bearer authentication against `:7979`.

When placing a TLS-terminating reverse proxy in front of `:7979` for `flare code`:

- **End-to-end HTTP/2 (`h2c` upstream) and trailer preservation are required:** gRPC relies on HTTP/2 response trailers (`grpc-status`, `grpc-message`). Downgrading upstream connections to HTTP/1.1 strips trailers and breaks `ContinuationService` RPCs.
  - **Caddy:** Use `transport http { versions h2c 2 }` on the reverse proxy block for `:7979` (with `flush_interval -1` so SSE and streaming gRPC frames are not buffered).
  - **Nginx:** Proxy `/flare.continuations.v1.ContinuationService/` with `grpc_pass grpc://192.0.2.10:7979;` (and disable buffering with `proxy_buffering off;` on `/v1/`).
  - **Traefik:** Set the upstream service scheme to `h2c` so Traefik maintains HTTP/2 end-to-end and forwards trailers intact.
- **Browser OpenAI clients behind a reverse proxy:** Uplink `:7979` strips incoming `Origin`, `Sec-Fetch-Site`, `Sec-Fetch-Mode`, and `Sec-Fetch-Dest` headers before forwarding HTTP calls to LAN Helios, so browser clients (Open WebUI, playgrounds) do not require `--allow-origin` on Helios when routed through `:7979`. If clients talk directly to a Helios port (`:7777`) from a browser, configure explicit `--allow-origin` entries via `OrbitRunSpec.allow_origins` in Command Builder.
- **Timeouts and body limits:** Configure read/send timeouts above `[openai.hotswap].swap_timeout_seconds` (for example `600s`) so long-lived `Session` streams and cold hotswaps are not cut off mid-turn, and keep body limits at or above `[openai].max_body_bytes` (default `32 MiB`; gRPC first-frame cap is `64 MiB`).

## 5. Troubleshooting

- **`401 invalid_api_key` or `grpc-status: 16` (`UNAUTHENTICATED`) on `:7979`:** Confirm the client sends the inference key from `[openai].api_keys` / `api_key_env`, not an Uplink `/api/*` admin key.
- **`503 openai_auth_unconfigured` or `grpc-status: 14` (`UNAVAILABLE`):** `require_auth = true` is set, but both `api_keys` and `api_key_env` resolved empty.
- **`grpc-status: 5` (`NOT_FOUND`) on `flare code`:** Returned intentionally when the owning group restarted or hotswapped out; `flare code` re-hydrates automatically via `CreateContinuation`. If every RPC fails with missing trailers, confirm your reverse proxy uses `h2c` / `grpc_pass` upstream.
- **`404 model_not_found` for a dormant model:** Verify `[openai.hotswap].enabled = true` and the target saved Orbit group is either listed in `allowed_groups` or discovered via `include_saved_groups = true` (and not listed in `exclude_groups`).
- **`503 hotswap_busy` / `hotswap_cooldown` / `hotswap_quiet_hours` / `hotswap_ups_outage`:** Inspect the `Retry-After` header and `GET /api/gateway` (`openai.hotswap`) for the active guard or in-flight swap. On slow cold starts, raise `swap_timeout_seconds` (for load time) and/or `connect_timeout_seconds` (if rank-0 accept lags immediately after serving begins).
