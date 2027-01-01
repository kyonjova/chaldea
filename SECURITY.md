# Security Policy

## Supported Versions

Security fixes are applied to the latest release on the `main` branch.

## Reporting a Vulnerability

**Please do not report security vulnerabilities in public GitHub issues.**

Use GitHub's private **Security Advisories** feature
(**Security → Advisories → Report a vulnerability** on
`https://github.com/kyonjova/chaldea/security/advisories/new`) to share:

- Affected component (`uplink`, `gateway`, `aurora`, CLI/helper scripts, or deployment files)
- Reproduction steps or proof of concept
- Potential impact and any suggested remediation

We aim to acknowledge reports promptly and coordinate a fix before public
disclosure.

## Security Model & Operator Responsibilities

Chaldea is designed for trusted private/management networks (LAN, VPN, or
Tailscale) operating multi-node GPU clusters:

- **Control plane (`uplink`, default `127.0.0.1:7575`):**
  - Refuses to start without at least one API key (`keys.toml`, SHA-256 digests,
    mode `0600`). Keys support least-privilege scopes (`read < control < admin`)
    and optional expiry.
  - Native TLS (`chaldea tls init`) is recommended whenever listening beyond
    loopback.
  - Dynamic service registration over HTTP (`POST /api/services`) blocks
    arbitrary command execution (`driver = "command"`) and system-level systemd
    units (`systemd_user = false`).
  - Remote SSH commands use strict identifier allowlists and single-quoted
    positional arguments rather than interpolating untrusted input into shells.
  - State directories (`~/.local/state/chaldea/`) and sensitive state/key files
    enforce mode `0700` / `0600`.
- **Inference router (`uplink` `[openai]`, default `0.0.0.0:7979`, `enabled = false`, `require_auth = true`):**
  - Runs on a separate listener with dedicated inference API keys, exposes zero
    `/api/*` control routes, and blocks Helios control paths (`/v1/sleep`,
    `/v1/wake_up`, `/v1/is_sleeping`, `/v1/cache/*`, `/v1/worker`) with `404`
    before authentication.
  - Non-HTTP TCP services (`kind = "tcp"`) are never advertised or proxied on
    `:7979`.
  - When fronted by `chaldea-gateway`, restrict `:7979` via host firewall to
    the Aurora host and break-glass operator access.
- **Inference gateway (`chaldea-gateway`, `:3001`):**
  - Authenticates inference clients with virtual keys (`sk-chaldea-vk_...`)
    stored as SHA-256 digests in mode-`0600` `gateway.db` and verified in
    constant time; rejects static Uplink inference and control keys, exposes
    zero `/api/*` control routes, and blocks Helios control paths (`/v1/sleep`,
    `/v1/wake_up`, `/v1/is_sleeping`, `/v1/cache/*`, `/v1/worker`) with `404`
    before authentication.
  - Persists `gateway.db`, `gateway-logs.db`, SQLite WAL/SHM sidecars, and
    `gateway-audit.jsonl` with mode `0600` inside a mode-`0700` data directory
    (`umask(0o077)`). Online backups (`chaldea-gateway backup`) write
    mode-`0600` snapshots, audit copies, and SHA-256 `manifest.json` manifests
    verified with `PRAGMA integrity_check`.
  - Binds its admin API exclusively to loopback (`127.0.0.1:0` or an optional
    Unix socket) and authenticates requests with an ephemeral per-boot
    `X-Chaldea-Admin-Token` (reachable from browsers only through Aurora's
    session-authenticated `/api/inference/*` proxy).
  - Inside the container `chaldea-gateway` listens on `0.0.0.0:3001`, while
    `aurora/docker-compose.yml` maps it to `127.0.0.1:3001` on the host by
    default (`AURORA_INFERENCE_BIND=127.0.0.1`). Keep `GET :3001/metrics`
    restricted to internal scrapers and never expose `/metrics` publicly.
  - Aurora omits `UPLINK_API_KEY` from the `chaldea-gateway` child process
    environment and fails closed if `UPLINK_INFERENCE_KEY` matches
    `UPLINK_API_KEY`, keeping inference credentials isolated from the `:7575`
    control plane.
- **Web cockpit (`aurora`, `:3000`):**
  - Uses server-side proxying so `UPLINK_API_KEY` and NUT UPS credentials never
    reach browsers.
  - Single-admin registration locks permanently after first setup (salted
    `scrypt` hashes in `/data/auth.json`, mode `0600`) with per-IP and global
    rate limiting.
  - `ORIGIN` is an operator-configured browser-facing origin used for CSRF
    validation (`Origin` matched against `ORIGIN` alongside `Sec-Fetch-Site`
    checks on state-changing `POST`/`PUT`/`PATCH`/`DELETE` requests) and HTTPS
    cookie/HSTS alignment; set it explicitly for both direct LAN HTTP and HTTPS
    reverse-proxy deployments.
  - Forwarded proxy headers (`PROTOCOL_HEADER`, `HOST_HEADER`,
    `ADDRESS_HEADER`, `XFF_DEPTH`) are **opt-in and disabled by default** and
    must only be enabled when port `3000` is isolated behind a non-bypassable
    reverse proxy (e.g. `AURORA_BIND=127.0.0.1` or an internal Docker network)
    so clients cannot bypass the proxy and spoof forwarded headers.
