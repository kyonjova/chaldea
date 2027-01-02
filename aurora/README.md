# Chaldea Aurora

Web operator console for HyperFlare Orbit clusters, powered by **Chaldea Uplink**.
Built with SvelteKit (`@sveltejs/adapter-node`), Tailwind CSS v4, and uPlot Canvas charts,
with all 9 Corona flight-deck color palettes and full desktop + mobile PWA support.

## Quick Local Demo (No Cluster Needed)

```bash
pnpm install
pnpm dev:mock
# Open http://localhost:5173
```

On first visit, Aurora opens `/setup` to register your single admin email and password
(stored as a salted scrypt hash in `.data/auth.json` with mode `0600`). Once registered,
open registration locks permanently.

Aurora currently has a single-admin trust model: every signed-in session can use Aurora's
server proxy for Uplink endpoints, including Admin-scoped Settings writes when the proxy key
has admin scope. There are no viewer/operator/admin roles yet, so treat Aurora access as full
administrative access. Multi-user roles and per-role settings-write authority (for example an
`AURORA_ALLOW_SETTINGS_WRITE` allowlist or re-authentication before writes) are tracked in
[`TODO.md`](../TODO.md).

## Development Checks

```bash
pnpm test        # unit and mock tests (node --test)
pnpm check       # svelte-kit sync + svelte-check
pnpm format:check # Prettier gate for src/e2e (legacy files in .prettierignore)
pnpm build       # production build
pnpm exec playwright install chromium
pnpm test:e2e    # browser smoke test against the built-in mock dev server
```

The browser smoke test starts `vite dev` with `AURORA_MOCK=1` and
`AURORA_DISABLE_AUTH=1` on port `5199`. Override the port with `AURORA_E2E_PORT`
when no other dev server is running for this checkout, or point
`AURORA_E2E_BASE_URL` at an already-running mock server. Set
`CHROMIUM_EXECUTABLE` to use a system Chromium instead of Playwright's download;
without it the test falls back to `/usr/bin/chromium` or
`/usr/lib/chromium/chromium` when available. The test covers Settings form
validation/save, unified-memory sleep/wake controls, group-log Clear followed by
an SSE reconnect (cleared lines stay hidden and new output appears), and finished
Flare-update log auto-hide using the mock server.

## Production Docker Deployment (Behind Nginx Proxy Manager / HTTPS)

1. Generate a dedicated API key on your Orbit controller host:
   ```bash
   chaldea key new aurora --scope admin
   ```
2. Copy Uplink's CA certificate (`~/.config/chaldea/tls/ca.pem`) from the controller host to
   `aurora/certs/ca.pem` on your Docker host (`aurora/certs/*.pem` is gitignored and mounted
   read-only into `/certs` at runtime).
3. Change into `aurora/`, copy `.env.example` to `.env`, and fill in your values:
   ```bash
   cd aurora
   cp .env.example .env
   ```
   At minimum, set `UPLINK_URL`, `UPLINK_API_KEY`, and `ORIGIN`.
4. Pull the prebuilt multi-arch `linux/arm64` + `linux/amd64` image (`ghcr.io/kyonjova/chaldea-aurora:${CHALDEA_AURORA_TAG:-latest}`, setting `CHALDEA_AURORA_TAG` in `.env` or your shell to pin a release tag such as `1.5.0`) and start:
   ```bash
   docker compose pull
   docker compose up -d
   ```
   Or build locally from the repository checkout:
   ```bash
   docker compose up -d --build
   ```
5. In **Nginx Proxy Manager** (or Caddy/Traefik):
   - Forward your HTTPS domain `/` and `/api/*` to `http://<docker-host>:3000` (or your configured `AURORA_PORT`).
   - When using the built-in inference gateway (`UPLINK_INFERENCE_URL` + `UPLINK_INFERENCE_KEY`), route `/v1/*`, `/tokenize`, `/v1/tokenize`, `/rerank`, `/models*`, `/model/info`, and HTTP/2 (`h2c` / `grpc_pass`) `/flare.continuations.v1.ContinuationService/*` to `127.0.0.1:3001` (`AURORA_INFERENCE_PORT`), keeping `:3001/metrics` internal-only. See [`docs/gateways.md`](../docs/gateways.md#2-aurora-inference-gateway-3001--reverse-proxy-split-routing) for full Caddy and Nginx templates.
   - Manage virtual keys (`sk-chaldea-vk_...`), request logs, and KV prefix-reuse analytics in Aurora's **Gateway** page (`/gateway`).
   - Aurora sets `X-Accel-Buffering: no` and `Cache-Control: no-cache, no-transform` on all
     Server-Sent Event streams (`/api/*/stream`, `/api/*/logs`) so live telemetry, logs,
     downloads, benchmarks, and fleet maintenance stream without proxy buffering.
   - Ensure `ORIGIN` in `.env` matches the exact browser-facing URL (`http://<lan-ip>:3000`
     for direct LAN HTTP or `https://aurora.example.com` behind TLS) so SvelteKit CSRF and
     session cookie `Secure` flags match accurately (never export an empty `ORIGIN=""`).
   - Set `PROTOCOL_HEADER=x-forwarded-proto`, `HOST_HEADER=x-forwarded-host`,
     `ADDRESS_HEADER=x-forwarded-for`, and `XFF_DEPTH` to the **exact** number of trusted
     reverse-proxy hops (e.g. `1` for NPM/Caddy, `2` for Cloudflare → NPM) **only** when Aurora's
     port `3000` is isolated behind that proxy (e.g. `AURORA_BIND=127.0.0.1` or an internal
     Docker network) so clients cannot bypass the proxy and spoof forwarded headers. Leave the
     `*_HEADER` variables empty for direct LAN HTTP deployments.

## Environment Variables

See [`.env.example`](.env.example) for a complete, ready-to-copy template.

| Variable | Default | Description |
|---|---|---|
| `UPLINK_URL` | `http://127.0.0.1:7575` | Base URL of Chaldea Uplink |
| `UPLINK_API_KEY` | *(required)* | Bearer API key (`chaldea key new aurora --scope admin`), server-side only |
| `AURORA_PORT` | `3000` | Host port mapped to container port `3000` in `docker-compose.yml` |
| `CHALDEA_AURORA_TAG` | `latest` | Image tag for `ghcr.io/kyonjova/chaldea-aurora:${CHALDEA_AURORA_TAG:-latest}` used by `docker compose pull` |
| `NODE_EXTRA_CA_CERTS` | `/certs/ca.pem` (in Compose) | Path to Uplink's `ca.pem` for native LAN TLS |
| `ORIGIN` | *(required in Compose)* | Exact browser-facing origin (`http://<lan-ip>:3000` for direct LAN HTTP or `https://aurora.example.com` behind TLS); never export empty `""` |
| `PROTOCOL_HEADER` | *(empty)* | Set `x-forwarded-proto` **only** behind a trusted TLS-terminating reverse proxy (also gates `Secure` session cookie detection); leave empty for direct LAN HTTP |
| `HOST_HEADER` | *(empty)* | Set `x-forwarded-host` **only** behind a trusted reverse proxy; leave empty for direct LAN HTTP |
| `ADDRESS_HEADER` | *(empty)* | Set `x-forwarded-for` (with `XFF_DEPTH=1`) **only** when behind a trusted reverse proxy so login rate limiting keys on client IPs; leave empty for direct container access |
| `XFF_DEPTH` | `1` | Number of trusted reverse-proxy hops when `ADDRESS_HEADER=x-forwarded-for` |
| `AURORA_DATA_DIR` | `.data` (`/data` in Docker) | Persistent directory for `auth.json`, size-rotated `auth-audit.jsonl`, `gateway.db`, `gateway-logs.db`, `gateway-audit.jsonl`, and optional `power.json` webhook config (mode `0600`) |
| `AURORA_DISABLE_AUTH` | `false` | Set `true` to disable built-in login behind external SSO/Tailscale |
| `AURORA_MOCK` | *(empty)* | Set `1` for built-in 4-Spark GB10 simulator mode (including simulated `/gateway` virtual keys & logs) |
| `AURORA_INFERENCE_BIND` | `127.0.0.1` | Host bind address for the `:3001` inference gateway port mapping in `docker-compose.yml` |
| `AURORA_INFERENCE_PORT` | `3001` | Host port mapped to container port `3001` for `chaldea-gateway` |
| `UPLINK_INFERENCE_URL` | *(empty — standby)* | Upstream Uplink `:7979` inference URL (e.g. `https://192.0.2.10:7979`). Leaving this empty keeps `chaldea-gateway` in standby mode |
| `UPLINK_INFERENCE_KEY` | *(empty)* | Dedicated inference-only Bearer key from `uplink.env` (must differ from `UPLINK_API_KEY`) |
| `CHALDEA_GATEWAY_MODEL_PREFIX` | *(empty)* | Optional model ID prefix exposed by `:3001` (e.g. `spark/`); also accepts legacy `AURORA_GATEWAY_MODEL_PREFIX` |
| `CHALDEA_GATEWAY_METRICS_TOKEN` | *(empty — disabled)* | Optional Bearer token enabling Prometheus scraping at internal `GET :3001/metrics` |
| `CHALDEA_GATEWAY_REQUEST_RETENTION_DAYS` | `30` | Detailed `request_logs` retention window in days (`0` disables pruning); also accepts legacy `AURORA_GATEWAY_REQUEST_RETENTION_DAYS` |
| `CHALDEA_GATEWAY_USAGE_RETENTION_DAYS` | `365` | Hourly usage rollup (`usage_hourly`) retention window in days (`0` = unlimited, max `3650`; unrouted `4xx`/`5xx` failures without a served model are bucketed under `_unknown` in `usage_hourly`) |
| `CHALDEA_GATEWAY_MAX_BODY_BYTES` | `33554432` | Max HTTP request body size in bytes (`32 MiB`) on `:3001` |
| `CHALDEA_GATEWAY_MAX_BUFFERED_BODY_BYTES` | *(empty — `max(256 MiB, max_body_bytes)`)* | Optional upper bound in bytes for in-flight buffered bodies (HTTP requests/responses and gRPC frames) on `:3001` (must be `>= max(1 MiB, CHALDEA_GATEWAY_MAX_BODY_BYTES)` when set; leave empty in Compose so raising `CHALDEA_GATEWAY_MAX_BODY_BYTES` works without conflict) |
| `CHALDEA_GATEWAY_MAX_CONNECTIONS` | *(empty — `512`)* | Optional global concurrent connection limit on `:3001` |
| `CHALDEA_GATEWAY_CA_CERT` | `NODE_EXTRA_CA_CERTS` | Custom PEM CA bundle path for HTTPS `UPLINK_INFERENCE_URL` |
| `CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS` | `25` | Graceful drain window in seconds (`1..=300`) for in-flight gateway HTTP/gRPC streams on `SIGTERM` (Aurora sends `SIGKILL` after `grace + 6s`) |
| `SHUTDOWN_TIMEOUT` | `30` | Graceful drain timeout in seconds for Aurora `:3000` HTTP/SSE connections on `SIGTERM` (keep Docker `stop_grace_period` higher than both drain windows) |
| `AURORA_NUT_HOST` | *(empty — disabled)* | Optional NUT `upsd` host IP (e.g. Raspberry Pi) for offline UPS status, **Wake Fleet**, and **Graceful Power-Cycle** |
| `AURORA_NUT_PORT` | `3493` | NUT `upsd` TCP port |
| `AURORA_NUT_UPS` | `cyberpower` | NUT UPS identifier (from `ups.conf`) |
| `AURORA_NUT_LABEL` | `Spark Fleet UPS (NUT)` | Display name shown in Aurora's Power & UPS panel |
| `AURORA_NUT_USER` | *(empty)* | Least-privilege NUT username (kept strictly server-side; never sent to browsers) |
| `AURORA_NUT_PASSWORD` | *(empty)* | NUT password for `AURORA_NUT_USER` |
| `AURORA_NUT_WAKE_CMD` | `shutdown.return` | NUT instant command to power-cycle/wake UPS outlets (verified for CyberPower HID UPSes with Spark BIOS *"Restore on AC Power Loss = Power On"*) |
| `AURORA_NUT_CYCLE_DELAY_SECONDS` | `12` | Delay between `load.off` and `load.on` when using two-step outlet commands |
| `AURORA_POWER_SETTLE_SECONDS` | `30` | Settle wait after Uplink goes offline before firing the UPS outlet cycle |
| `AURORA_POWER_BOOT_TIMEOUT_SECONDS` | `300` | Max seconds to wait for Uplink `/api/health` to return online after wake/cycle |

### Optional Server-Side Webhook Power Backend (`/data/power.json`)

For smart plugs, switched PDUs, or Home Assistant webhooks instead of (or alongside) NUT,
create `${AURORA_DATA_DIR}/power.json` (`chmod 600`) inside the persistent Aurora data volume:

```json
{
  "targets": [
    {
      "id": "fleet-plug",
      "name": "Spark Fleet Smart Plug",
      "scope": "fleet",
      "driver": "webhook",
      "wake_url": "http://192.0.2.50:8123/api/services/switch/turn_on",
      "method": "POST",
      "headers": {
        "Authorization": "Bearer <token>",
        "Content-Type": "application/json"
      },
      "body": "{\"entity_id\":\"switch.spark_fleet\"}"
    }
  ]
}
```

Aurora routes `POST /api/aurora/power/wake` and `POST /api/aurora/power/cycle` strictly behind
Aurora's session auth, enforces `scope: "fleet"` for fleet-wide Graceful Power-Cycle, refuses
HTTP redirects (`redirect: "error"`), and applies the same safety gates (active-workload check,
Uplink offline verification, and UPS `OL` guard).
