# Connecting Inference Clients & Remote `flare code`

Use Uplink's dedicated `:7979` listener to give Open WebUI, Bifrost, LiteLLM,
Anthropic-compatible clients, and remote `flare code` one stable endpoint
across model switches, multi-replica launches, GPU sleep/wake, and on-demand
hotswapping.

## Prerequisites

- Uplink running on `spark-0` (see [Getting Started](getting-started.md)).
- At least one saved HyperFlare Orbit group visible on Aurora **Models** (or
  `flare orbit ls`).

---

## Step 1: Generate a Separate Inference Key

Keep inference credentials isolated from Uplink `/api/*` admin keys. On
`spark-0`:

```sh
chaldea openai keygen --write-env
```

This writes `CHALDEA_OPENAI_API_KEY=sk-chaldea-...` to
`~/.config/chaldea/uplink.env` (mode `0600`). Copy that key for your clients.

---

## Step 2: Enable `:7979` & Hotswap (Aurora UI or `uplink.toml`)

You can configure all router settings from Aurora **System → Settings** (open
the **OpenAI Router** and **Hotswap & Idle** drawers, then click **Save &
Restart Uplink**), or add them directly to `~/.config/chaldea/uplink.toml`:

```toml
[openai]
enabled = true
listen = "0.0.0.0:7979"
public_url = "http://192.0.2.10:7979/v1"
require_auth = true
api_key_env = "CHALDEA_OPENAI_API_KEY"
active_model_alias = "active"    # always routes to the currently hot model without hotswapping

[openai.hotswap]
enabled = true
include_saved_groups = true      # advertises every saved Orbit group on /v1/models
exclude_groups = ["bench-only"]
min_dwell_seconds = 60
drain_timeout_seconds = 30
swap_timeout_seconds = 180       # raise to 300+ for large cold loads
idle_unload_minutes = 30         # stops (or sleeps) idle groups automatically; 0 disables
# idle_unload_action = "sleep"   # optional: Helios GPU sleep (L2 on GB10) instead of stop
# wake_sleeping_groups = true    # optional: single-flight `flare orbit wake` on request
```

Restart Uplink (`chaldea restart` or **Save & Restart Uplink** in Aurora).

---

## Step 3: Verify `:7979`

From any machine on your LAN:

```sh
curl -s http://192.0.2.10:7979/health
curl -s -H "Authorization: Bearer sk-chaldea-..." http://192.0.2.10:7979/v1/models
```

You should see every active model plus dormant saved groups (if
`[openai.hotswap].enabled = true`) and `"active"` (if `active_model_alias` is
set).

---

## Step 4: Connect Your Clients

### Open WebUI / Standard OpenAI SDKs
- **Base URL:** `http://192.0.2.10:7979/v1`
- **API Key:** your `sk-chaldea-...` key from Step 1
- Uplink strips browser `Origin` and `Sec-Fetch-*` headers before forwarding to
  LAN Helios, so browser clients work through `:7979` without needing
  `--allow-origin` on Helios.
- Supported routes include `/v1/chat/completions`, `/v1/completions`,
  `/v1/embeddings`, stateful `/v1/responses` (`previous_response_id` chaining),
  `/v1/images/*`, `/v1/audio/speech` + `/v1/audio/voices*`, async `/v1/videos*`
  (with HTTP `Range`), and root `/tokenize`.

### Anthropic-Compatible Clients (`/v1/messages`)
- **Base URL:** `http://192.0.2.10:7979` (client appends `/v1/messages` and
  `/v1/messages/count_tokens`)
- **Auth:** `x-api-key: sk-chaldea-...` or `Authorization: Bearer sk-chaldea-...`
- Uplink preserves `anthropic-version` and `anthropic-beta` headers and
  forwards streaming SSE responses transparently to HyperFlare.

### Bifrost (`maximhq/bifrost`)
1. Open **Providers → Edit Provider Config → Network**.
2. Set **Base URL** to `http://192.0.2.10:7979` (**without** `/v1` — Bifrost
   appends `/v1/...` automatically).
3. Turn **Allow Private Network** **ON**, and set **Timeout (seconds)** ≥
   `swap_timeout_seconds` (for example `300`).
4. Add your `sk-chaldea-...` key under **Configured keys** and click **Refresh
   model list**.
5. Optional: configure an automatic refresh webhook under Aurora **System →
   Settings → Gateway Hooks** (see [docs/gateways.md](../gateways.md#automatic-sync-webhook-gateway_hook)).

### Remote `flare code` (HTTP/2 gRPC Continuations)

Listener `:7979` multiplexes cleartext HTTP/2 (`h2c`) gRPC
(`flare.continuations.v1.ContinuationService`) on the exact same port as
`/v1/*`.

1. On your workstation, put your `:7979` inference key in
   `~/.config/flare/config.toml` under `[server]` (`api_key` or `api_key_file`).
2. Pass `--url` explicitly (HyperFlare `v0.7.11+` defaults to local mDNS
   discovery unless `--url` is given):

   ```sh
   flare code --url http://192.0.2.10:7979
   ```

3. If you expose `:7979` behind TLS, **your reverse proxy must keep HTTP/2
   (`h2c`) end-to-end** so gRPC trailers (`grpc-status`, `grpc-message`) are
   preserved:
   - **Caddy:** `transport http { versions h2c 2 }` + `flush_interval -1`
   - **Nginx:** `grpc_pass grpc://192.0.2.10:7979;` on
     `/flare.continuations.v1.ContinuationService/` and `proxy_buffering off;`
     on `/v1/`
   - **Traefik:** set the backend service scheme to `h2c`

---

## Common Pitfalls

- **`401 invalid_api_key` or `grpc-status: 16`:** You sent an Uplink `/api/*`
  admin key instead of `CHALDEA_OPENAI_API_KEY` from `uplink.env`.
- **`HTTP 405` from Bifrost:** Remove the trailing `/v1` from Bifrost's Base
  URL (`http://192.0.2.10:7979`, not `.../v1`).
- **`503 server is sleeping`:** The target group is in Helios GPU sleep. Either
  launch it with `--wake-on-request` in Command Builder, or enable
  `wake_sleeping_groups = true` under **System → Settings → Hotswap & Idle**.
- **Client times out during a cold hotswap:** Raise both `swap_timeout_seconds`
  in Chaldea and the client/proxy read timeout above your cold load time (for
  example `300`–`600` seconds).
- **One-shot batch/classification jobs churning KV cache:** Send
  `Cache-Control: no-store` on those requests; `:7979` forwards it verbatim to
  HyperFlare.

For full router internals, `[[gateway_hook]]` command hooks, and error codes,
see [docs/gateways.md](../gateways.md).
