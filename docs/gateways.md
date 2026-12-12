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
include_http_services = false            # set true to also route kind="http" aux services
# max_body_bytes = 33554432              # 32 MiB request limit (larger bodies return 413 payload_too_large)
# connect_timeout_seconds = 10           # 1..=60s upstream rank-0 TCP connect budget
```

Keep inference bearer keys separate from Uplink's admin keys (`keys.toml`). Listener `:7979` serves only `/health`, `/v1/models`, `/v1/model/info`, and `/v1/*` inference routes (plus their un-versioned `/models`, `/models/{*id}`, and `/model/info` aliases) — zero `/api/*` cluster-control endpoints exist on this port.

### Optional: On-Demand Model Hotswap (`[openai.hotswap]`)

To allow requests for a dormant saved Orbit group (for example, an image diffusion model while your primary LLM is loaded) to drain and swap automatically:

```toml
[openai.hotswap]
enabled = true
allowed_groups = ["deepseek-v4", "z-image-turbo"] # empty fails closed for all swaps
min_dwell_seconds = 60
drain_timeout_seconds = 30       # 0 = refuse immediately when busy; >0 clamped to 5..=1800s
swap_timeout_seconds = 180       # client wait budget (10..=1800s); raise for >3m cold loads
max_waiters = 16                 # coalesced callers queued behind the swap leader
idle_return_group = "deepseek-v4"
idle_return_seconds = 600        # 0 disables automatic idle return

[openai.hotswap.model_map]
z-image = "z-image-turbo"
```

After restarting Uplink (`systemctl --user restart chaldea-uplink`), verify the listener:

```sh
curl -s http://192.0.2.10:7979/health
curl -s -H "Authorization: Bearer $CHALDEA_OPENAI_API_KEY" http://192.0.2.10:7979/v1/models
```

## 2. Bifrost Setup (`:7777` → `:7979/v1`)

If you already route traffic through **Bifrost** pointed directly at a Flare rank-0 port (`http://<spark-0-ip>:7777`), switch that provider to Chaldea's unified router:

1. Open Bifrost's **Providers** configuration and edit your existing Spark / Flare custom OpenAI-compatible provider.
2. Change **Base URL** from `http://<spark-0-ip>:7777/v1` (or `:7777`) to `http://<spark-0-ip>:7979/v1`.
3. Set the provider **API Key** to the inference key configured in `[openai].api_keys` / `CHALDEA_OPENAI_API_KEY` (if `require_auth = false` on a private LAN, any non-empty placeholder string satisfies OpenAI SDKs).
4. Refresh or re-sync the provider's model list so Bifrost discovers the models currently advertised by `GET /v1/models` (plus any dormant `[openai.hotswap]` aliases).
5. Send a test chat completion through Bifrost and confirm the request counter increments in Aurora (`/models` → **Unified OpenAI Router** bar) or `GET /api/gateway`.

### Automatic Sync Webhook (`[[gateway_hook]]`)

Whenever the set of actively serving Flare models changes (start, stop, switch, crash, or external launch), Uplink debounces for 1.5 s and delivers a topology update to every enabled `[[gateway_hook]]`:

```toml
[[gateway_hook]]
name = "bifrost-refresh"
enabled = true
kind = "webhook"
url = "http://192.0.2.20:8080/api/providers/spark/sync" # replace with your gateway's sync endpoint
method = "POST"
payload = "chaldea"      # sends event, at, active_models, added, removed, active (+ openai_url when [openai].public_url is set)
token_env = "BIFROST_SYNC_TOKEN"
timeout_seconds = 10
# [gateway_hook.headers] # optional extra headers (redacted in GET /api/config)
# X-Gateway-Key = "custom-value"
```

Set `payload = "empty"` for endpoints that reject unexpected JSON bodies. You can inspect delivery health and trigger a manual sync from Aurora (`/models` → **Sync Gateways**) or the API:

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

## 4. Troubleshooting

- **`401 invalid_api_key` on `:7979`:** Confirm the client sends the inference key from `[openai].api_keys` / `api_key_env`, not an Uplink `/api/*` admin key.
- **`503 openai_auth_unconfigured`:** `require_auth = true` is set, but both `api_keys` and `api_key_env` resolved empty.
- **`404 model_not_found` for a dormant model:** Verify `[openai.hotswap].enabled = true` and the target saved Orbit group is listed in `allowed_groups` (empty `allowed_groups` fails closed).
- **`503 hotswap_busy` / `hotswap_cooldown` / `hotswap_quiet_hours` / `hotswap_ups_outage`:** Inspect the `Retry-After` header and `GET /api/gateway` (`openai.hotswap`) for the active guard or in-flight swap. On slow cold starts, raise `swap_timeout_seconds` (for load time) and/or `connect_timeout_seconds` (if rank-0 accept lags immediately after serving begins).
