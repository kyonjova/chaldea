# Chaldea Aurora

Web operator console for HyperFlare Orbit clusters, powered by **Chaldea Uplink**.
Built with SvelteKit (`@sveltejs/adapter-node`), Tailwind CSS v4, and uPlot Canvas charts,
with all 9 Corona flight-deck color palettes and full desktop + mobile PWA support.

## Quick Local Demo (No Cluster Needed)

```bash
pnpm install
pnpm dev:mock
# Desktop: http://localhost:5173
# Mobile viewport preview: http://localhost:5173/mobile
```

On first visit, Aurora opens `/setup` to register your single admin email and password
(stored as a salted scrypt hash in `.data/auth.json` with mode `0600`). Once registered,
open registration locks permanently.

## Production Docker Deployment (Behind Nginx Proxy Manager / HTTPS)

1. Generate a dedicated API key on your Orbit controller host:
   ```bash
   chaldea key new aurora
   ```
2. Copy Uplink's CA certificate (`~/.config/chaldea/tls/ca.pem`) from the controller host to
   `aurora/certs/ca.pem` on your Docker host.
3. Create `aurora/.env`:
   ```env
   UPLINK_URL=https://<controller-lan-ip>:7575
   UPLINK_API_KEY=<chu_key_from_step_1>
   ORIGIN=https://aurora.yourdomain.com
   ```
4. Build and start:
   ```bash
   docker compose up -d --build
   ```
5. In **Nginx Proxy Manager** (or Caddy/Traefik):
   - Forward your HTTPS domain to `http://<docker-host>:3000`.
   - Aurora sets `X-Accel-Buffering: no` and `Cache-Control: no-cache, no-transform` on all
     Server-Sent Event streams (`/api/*/stream`, `/api/*/logs`) so live telemetry, logs,
     downloads, benchmarks, and fleet maintenance stream without proxy buffering.
   - Ensure `ORIGIN` in `.env` matches your external HTTPS URL so SvelteKit CSRF and
     `Secure` session cookies work cleanly.

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `UPLINK_URL` | `http://127.0.0.1:7575` | Base URL of Chaldea Uplink |
| `UPLINK_API_KEY` | *(required)* | Bearer API key (`chaldea key new aurora`), server-side only |
| `NODE_EXTRA_CA_CERTS` | *(optional)* | Path to Uplink's `ca.pem` for native LAN TLS |
| `ORIGIN` | *(optional)* | External HTTPS origin when behind a reverse proxy |
| `ADDRESS_HEADER` | *(empty)* | Set `x-forwarded-for` (with `XFF_DEPTH=1`) **only** when behind a trusted reverse proxy so login rate limiting keys on client IPs; leave empty for direct container access |
| `XFF_DEPTH` | `1` | Number of trusted reverse-proxy hops when `ADDRESS_HEADER=x-forwarded-for` |
| `AURORA_DATA_DIR` | `.data` (`/data` in Docker) | Persistent directory for `auth.json` and size-rotated `auth-audit.jsonl` (1 MiB active + 1 archive `.1`, mode `0600`) |
| `AURORA_DISABLE_AUTH` | `false` | Set `true` to disable built-in login behind external SSO/Tailscale |
| `AURORA_MOCK` | `false` | Set `1` for built-in 4-Spark GB10 simulator mode |
