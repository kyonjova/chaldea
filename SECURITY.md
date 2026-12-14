# Security Policy

## Supported Versions

Security fixes are applied to the latest release on the `main` branch.

## Reporting a Vulnerability

**Please do not report security vulnerabilities in public GitHub issues.**

Use GitHub's private **Security Advisories** feature
(**Security → Advisories → Report a vulnerability** on
`https://github.com/kyonjova/chaldea/security/advisories/new`) to share:

- Affected component (`uplink`, `aurora`, CLI/helper scripts, or deployment files)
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
- **Inference plane (`[openai]`, default `:7979`):**
  - Runs on a separate listener with dedicated inference API keys and exposes
    zero `/api/*` control routes.
  - Non-HTTP TCP services (`kind = "tcp"`) are never advertised or proxied on
    `:7979`.
- **Web cockpit (`aurora`):**
  - Uses server-side proxying so `UPLINK_API_KEY` and NUT UPS credentials never
    reach browsers.
  - Single-admin registration locks permanently after first setup (salted
    `scrypt` hashes in `/data/auth.json`, mode `0600`) with per-IP and global
    rate limiting.
  - Forwarded proxy headers (`ORIGIN`, `PROTOCOL_HEADER`, `HOST_HEADER`,
    `ADDRESS_HEADER`, `XFF_DEPTH`) are **disabled by default** and must only be
    enabled when port `3000` is isolated behind a non-bypassable reverse proxy
    (e.g. `AURORA_BIND=127.0.0.1` or an internal Docker network).
