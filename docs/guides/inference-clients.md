# Connecting Inference Clients & Remote `flare code`

Connect Open WebUI, Anthropic / Claude Code clients, Bifrost, LiteLLM, and
remote `flare code` through **Aurora's Inference Gateway (`:3001`)** using
per-client `sk-chaldea-vk_...` virtual keys. Aurora `:3001` tracks per-key
usage, KV-cache reuse, and request logs in `/gateway` while forwarding upstream
to Uplink `:7979` across model switches, multi-replica launches, GPU
sleep/wake, and on-demand hotswapping.

*(Direct connections to Uplink `:7979` remain supported for private LAN or
break-glass access when Aurora is offline.)*

## Prerequisites

- Uplink running on `spark-0` (`192.0.2.10`) with at least one saved HyperFlare
  Orbit group visible on Aurora **Models** (or `flare orbit ls`).
- Aurora running on your gateway host (`192.0.2.20`) with a reverse proxy
  splitting `/v1/*`, `/tokenize`, `/v1/tokenize`, `/rerank`, `/models*`, `/model/info`, and
  `/flare.continuations.v1.ContinuationService/*` to `:3001` (see
  [docs/gateways.md](../gateways.md#2-aurora-inference-gateway-3001--reverse-proxy-split-routing)).

---

## Step 1: Enable Uplink `:7979` & Generate the Upstream Inference Key

Keep inference credentials isolated from Uplink `/api/*` admin keys. On
`spark-0`:

```sh
chaldea openai keygen --write-env
```

This writes `CHALDEA_OPENAI_API_KEY=sk-chaldea-...` to
`~/.config/chaldea/uplink.env` (mode `0600`).

Configure `[openai]` and `[openai.hotswap]` from Aurora **System → Settings**
(**OpenAI Router** and **Hotswap & Idle** drawers, then **Save & Restart
Uplink**), or add them to `~/.config/chaldea/uplink.toml`:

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

## Step 2: Enable Aurora `:3001` & Mint Virtual Keys

On the Aurora host (`192.0.2.20`), add the upstream inference URL and key to
`aurora/.env` (never reuse `UPLINK_API_KEY`):

```sh
UPLINK_INFERENCE_URL=https://192.0.2.10:7979
UPLINK_INFERENCE_KEY=sk-chaldea-...
# Optional: prefix advertised models on :3001 (e.g. spark/)
# CHALDEA_GATEWAY_MODEL_PREFIX=
```

Restart Aurora (`docker compose up -d`), open **Gateway → Virtual Keys**
(`/gateway`), and click **Mint Virtual Key** to create a dedicated
`sk-chaldea-vk_...` secret for each client or workstation. Copy each secret
when displayed; only its SHA-256 digest is stored on disk.

Verify the gateway listener:

```sh
curl -s http://127.0.0.1:3001/health
curl -s -H "Authorization: Bearer sk-chaldea-vk_..." https://chaldea.example.com/v1/models
```

---

## Step 3: Connect Your Clients

Use `https://chaldea.example.com` (via your split reverse proxy) or
`http://192.0.2.20:3001` on LAN, paired with a per-client `sk-chaldea-vk_...`
virtual key.

### Open WebUI / Standard OpenAI SDKs
- **Base URL:** `https://chaldea.example.com/v1` (or `http://192.0.2.20:3001/v1` on LAN)
- **API Key:** a `sk-chaldea-vk_...` virtual key minted for Open WebUI
- Browser `Origin` and `Sec-Fetch-*` headers are stripped before forwarding to
  LAN Helios, so browser clients work without needing `--allow-origin` on
  Helios.
- Supported routes include `/v1/chat/completions`, `/v1/completions`,
  `/v1/embeddings`, `/v1/rerank`, `/rerank`, stateful `/v1/responses`
  (`previous_response_id` chaining), `/v1/images/*`, `/v1/audio/speech` +
  `/v1/audio/voices*`, async `/v1/videos*` (with HTTP `Range`), `/tokenize`,
  and `/v1/tokenize`.

### Anthropic / Claude Code Clients (`/v1/messages`)
- **Base URL (`ANTHROPIC_BASE_URL`):** `https://chaldea.example.com` (client
  appends `/v1/messages` and `/v1/messages/count_tokens`)
- **Auth (`ANTHROPIC_API_KEY` or `ANTHROPIC_AUTH_TOKEN`):** a
  `sk-chaldea-vk_...` virtual key sent via `x-api-key` or
  `Authorization: Bearer`
- `anthropic-version` and `anthropic-beta` headers and streaming SSE responses
  pass through transparently to HyperFlare.

### Bifrost (`maximhq/bifrost`)
1. Open **Providers → Edit Provider Config → Network**.
2. Set **Base URL** to `https://chaldea.example.com` (or
   `http://192.0.2.20:3001`) **without** `/v1` — Bifrost appends `/v1/...`
   automatically.
3. Turn **Allow Private Network** **ON** when targeting a private LAN IP, and
   set **Timeout (seconds)** ≥ `swap_timeout_seconds` (for example `300`).
4. Add a dedicated `sk-chaldea-vk_...` virtual key under **Configured keys**
   and click **Refresh model list**.
5. Optional: configure an automatic refresh webhook under Aurora **System →
   Settings → Gateway Hooks** (see
   [docs/gateways.md](../gateways.md#automatic-sync-webhook-gateway_hook)).

### Remote `flare code` (HTTP/2 gRPC Continuations)

Aurora `:3001` multiplexes cleartext HTTP/2 (`h2c`) gRPC
(`flare.continuations.v1.ContinuationService`) on the same port as `/v1/*`.

1. Mint a workstation virtual key (`sk-chaldea-vk_...`) in Aurora `/gateway`.
2. Put that key in `~/.config/flare/config.toml` under `[server]` (`api_key` or
   `api_key_file`).
3. Pass `--url` explicitly (HyperFlare `v0.7.11+` defaults to local mDNS
   discovery unless `--url` is given):

   ```sh
   flare code --url https://chaldea.example.com
   ```

4. Ensure your TLS reverse proxy forwards
   `/flare.continuations.v1.ContinuationService/*` over HTTP/2 (`h2c` /
   `grpc_pass`) with read/send timeout `>= 1860s` so gRPC trailers
   (`grpc-status`, `grpc-message`) and long-lived `Session` streams stay intact.
   See [docs/gateways.md](../gateways.md#5-remote-flare-code-http2-grpc-continuations--validation-checklist)
   for Caddy/Nginx configs and the validation checklist.

---

## Direct LAN / Break-Glass Access (`:7979`)

If Aurora is stopped or being upgraded, LAN clients can still target Uplink
directly at `http://192.0.2.10:7979` using `CHALDEA_OPENAI_API_KEY` from
`~/.config/chaldea/uplink.env`. Requests sent directly to `:7979` bypass
virtual-key attribution and Aurora `/gateway` logging. Once Aurora `:3001` is
active, firewall `:7979` on `spark-0` to accept traffic only from the Aurora
host (`192.0.2.20`) and designated break-glass management hosts.

---

## Common Pitfalls

- **`401 invalid_api_key` or `grpc-status: 16`:** On `:3001`, verify the key is
  an active `sk-chaldea-vk_...` virtual key (not revoked/disabled and not
  `UPLINK_API_KEY` / `CHALDEA_OPENAI_API_KEY`). On direct `:7979`, send
  `CHALDEA_OPENAI_API_KEY`.
- **`HTTP 405` from Bifrost:** Remove the trailing `/v1` from Bifrost's Base
  URL (`https://chaldea.example.com`, not `.../v1`).
- **`503 server is sleeping`:** The target group is in Helios GPU sleep. Either
  launch it with `--wake-on-request` in Command Builder, or enable
  `wake_sleeping_groups = true` under **System → Settings → Hotswap & Idle**.
- **Client times out during a cold hotswap:** Raise both `swap_timeout_seconds`
  in Chaldea and the client/proxy read timeout above your cold load time (for
  example `300`–`1860` seconds).
- **One-shot batch/classification jobs churning KV cache:** Send
  `Cache-Control: no-store` on those requests; both `:3001` and `:7979` forward
  it verbatim to HyperFlare.

For reverse-proxy templates, `[[gateway_hook]]` command hooks, and error codes,
see [docs/gateways.md](../gateways.md).
