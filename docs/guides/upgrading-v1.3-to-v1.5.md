# Upgrading from Chaldea v1.3 to v1.5

Step-by-step migration guide for clusters running Chaldea `v1.3.x` (or `v1.4.0`)
upgrading to `v1.5.0`. Covers every breaking path/runtime change,
environment variables, the `:3001` inference gateway cutover, HyperFlare
`v0.7.9`–`v0.8.1` capabilities, and verification checks.

---

## 1. What Changed Between v1.3 and v1.5

### Highlights Added in v1.4.0
- **HTTP/2 (`h2c`) gRPC Continuations on Uplink `:7979`:** Remote `flare code --url`
  sessions multiplex onto `:7979` alongside `/v1/*` with sticky continuation
  routing, `x-chaldea-model` metadata, and active-stream protection.
- **HyperFlare `v0.7.9`–`v0.7.10` parity:**
  - Single-host **Preview Plan** (`POST /api/groups/plan`, `flare plan --offline --json`)
    in Command Builder with `--memory-limit` hints.
  - Offline **Specs** inspection (`POST /api/catalog/cores/describe`,
    `flare inspect --frontend --json`) surfacing declared `reasoning_effort`
    levels without loading weights.
  - Native **`Video-In`** (`video_url`) capability detection distinct from
    `/v1/videos` generation.
  - Browser `Origin` / `Sec-Fetch-*` header stripping on `:7979` and validated
    `--allow-origin` support in Command Builder.
  - Ephemeral mode-`0600` checkpoint rendezvous tokens (Orbit wire protocol v7) for
    multi-host Ignition builds.
- **Aurora cockpit overhaul:** Left-side Settings TOC with collapsed-by-default
  drawers, de-boxed single-border UI across all views, global keyboard focus
  outlines, sidebar changelog link, and `ntfy` URL/token validation with
  sanitized error diagnostics.
- **Node 24 LTS runtime:** Aurora moved from Node 22 to Node 24 LTS.

### Highlights Added in v1.5.0
- **Root Cargo workspace & standalone Rust inference gateway (`chaldea-gateway` on `:3001`):**
  - Separate Rust binary crate (`gateway/` -> `chaldea-gateway`) sharing
    `crates/chaldea-prism` with `uplink/` while keeping `rusqlite` completely
    out of Uplink builds on Sparks.
  - **SQLite-backed virtual API keys (`sk-chaldea-vk_...`):** Mint, edit,
    rotate, disable, and revoke per-client keys from Aurora `/gateway` without
    sharing `UPLINK_INFERENCE_KEY`.
  - **Live usage & request logging:** Per-key/per-model hourly rollups,
    KV prefix reuse rate (HTTP `cached_tokens` and gRPC `reused_tokens`),
    live per-turn accounting on long-running `flare code` `Session` streams,
    filterable cursor-paginated request logs, and Prometheus `:3001/metrics`.
  - **Complete model-ID prefixing (`CHALDEA_GATEWAY_MODEL_PREFIX`):** Rewrites
    catalogs (`/v1/models*`, `/model/info`), strips incoming prefixes across
    JSON, multipart forms, `?model=`, `x-chaldea-model`, and path IDs, and
    echoes prefixed IDs back to clients that sent them.
  - **Online SQLite backup CLI:** `chaldea-gateway backup --data-dir <dir> --out <dir> [--no-logs]`
    creates `0600` WAL-safe snapshots with `PRAGMA integrity_check` and a
    SHA-256 `manifest.json`.
  - **Graceful Standby upgrade:** Existing Aurora deployments without
    `UPLINK_INFERENCE_URL` boot `:3000` normally without binding `:3001` or
    opening SQLite until you opt in.
- **HyperFlare `v0.8.0`–`v0.8.1` integrations:**
  - **Orbit `Hello` live telemetry:** Per-node `cli_version`, `roce_transport`,
    `os`/`arch`, `instance_id`, and `self_update` capability streamed over the
    Orbit wire with zero SSH.
  - **Fast binary upgrades (`Release Binary` channel):** Fleet HyperFlare
    Updates can switch from `Source Build` to `Release Binary`
    (`flare orbit update`), supporting binary-only `install.sh` or `.deb`
    package clusters with Orbit-wire parity verification.
  - **Hardware/TP-aware Hub search (`GET /api/catalog/models/search`):**
    Catalog **Search Hub** drawer wrapping `flare models search --json` with
    automatic cluster platform/TP/topology defaults and one-click inspect or
    download handoff.
  - **HyperFlare `v0.8.1` parity:** Blocked Helios control/cache routes
    (`/v1/sleep`, `/v1/wake_up`, `/v1/is_sleeping`, `/v1/cache/*`, `/v1/worker`)
    on `:7979` and `:3001`; dedicated `/v1/audio/transcriptions` and
    `/v1/audio/translations` routing with `ASR`, `Audio-In`, and zero-KV
    `Audio Diff` classification; offline `Specs` MTP `captured_draft_depths`;
    opt-in remote HTTP Range `flare plan` (`allow_remote: true`) for uncached
    Hugging Face cores; and host-tier prefix cache hit rate telemetry
    (`Host Hit`).
- **Mobile & PWA polish + tighter framing security:**
  - Fixed iOS PWA top/bottom safe-area insets (`.pt-safe` / `.pb-safe`),
    `ModalShell` scroll-lock and `92dvh` sizing, mobile toast bounds,
    decluttered mobile top bar, and hairline "More" drawer with `/gateway`,
    version status, and changelog link.
  - Removed the legacy `/mobile` desktop iframe previewer route (real phones
    continue using the responsive UI directly on `/`), tightening production
    security headers back to `X-Frame-Options: DENY` and
    `frame-ancestors 'none'`.

---

## 2. Breaking & Behavioral Changes Checklist

Review these four changes before upgrading:

| Area | v1.3 Behavior | v1.5 Behavior | Required Action |
|---|---|---|---|
| **Uplink source build path** | `uplink/target/release/chaldea` (`cd uplink && cargo build --release`) | `target/release/chaldea` (`cargo build --release --locked -p chaldea-uplink` from repo root) | Update any local build scripts and run `rm -rf uplink/target` after upgrading so stale binaries cannot be reinstalled. |
| **Aurora Docker build context** | `context: .` inside `aurora/` (`docker compose build`) | Repo-root context (`context: ..`, `dockerfile: aurora/Dockerfile`) to compile `chaldea-gateway` alongside Aurora | Pull the updated `aurora/docker-compose.yml` (or pass `-f aurora/Dockerfile .` when building manually). |
| **Bare-metal Aurora runtime** | Node 22+, `node build` | Node **`>= 24.2.0`**, `node --env-file-if-exists=.env server.ts` (`pnpm --dir aurora start`) | Upgrade Node to `24.2+` if running Aurora outside Docker. |
| **`/mobile` route** | Desktop iframe previewer at `/mobile` (`X-Frame-Options: SAMEORIGIN`) | Route removed; responsive UI served directly on `/` (`X-Frame-Options: DENY`) | Remove any bookmarks to `/mobile` and open `/` directly on phones. |

---

## 3. Step 1 — Back Up Existing State

Take a validated `.tar.gz` backup archive on `spark-0` before touching binaries or containers:

```sh
chaldea backup -o ~/chaldea-backup-v1.3.tar.gz
```

If you run Aurora via Docker Compose, also back up your Aurora volume or
`aurora/.env` file before editing it.

---

## 4. Step 2 — Upgrade Uplink on `spark-0`

### Option A: Prebuilt Release Tarball (Recommended)
Download the matching `chaldea-v1.5.0-linux-<arch>.tar.gz` and `SHA256SUMS.txt`
from the GitHub Release, verify the checksum, and replace `~/.local/bin/chaldea`:

```sh
sha256sum -c SHA256SUMS.txt --ignore-missing
tar -xzf chaldea-v1.5.0-linux-arm64.tar.gz
install -m 0755 chaldea ~/.local/bin/chaldea
systemctl --user restart chaldea-uplink
```

### Option B: Building from Source (or `chaldea update`)
Existing `v1.3`/`v1.4` `chaldea update` commands remain compatible with the new
root Cargo workspace. For a manual build from a git checkout:

```sh
cd ~/chaldea
git pull --ff-only
cargo build --release --locked -p chaldea-uplink
install -m 0755 target/release/chaldea ~/.local/bin/chaldea
rm -rf uplink/target
systemctl --user restart chaldea-uplink
```

> [!IMPORTANT]
> Always pass `-p chaldea-uplink` on Sparks so Cargo does not compile
> `chaldea-gateway` (which bundles SQLite). Remove `uplink/target` after
> migrating to the root workspace so stale `v1.3` binaries are never picked up.

### Verify Uplink
```sh
chaldea --version
chaldea doctor
```

If you plan to enable the Aurora `:3001` gateway in Step 4, ensure Uplink's
OpenAI router is enabled with its own distinct inference key in
`~/.config/chaldea/uplink.env`:

```sh
# Must be distinct from your :7575 control key in ~/.config/chaldea/keys.toml (UPLINK_API_KEY in Aurora)
CHALDEA_OPENAI_API_KEY="<generate-32-byte-secret>"
```

Restart Uplink if you added or rotated `CHALDEA_OPENAI_API_KEY`.

---

## 5. Step 3 — Upgrade Aurora (`:3000`)

### Docker Compose (Recommended)
1. Pull the updated repository (including `aurora/docker-compose.yml` and
   `aurora/.env.example`). `aurora/docker-compose.yml` references
   `ghcr.io/kyonjova/chaldea-aurora:${CHALDEA_AURORA_TAG:-latest}`, so set
   `CHALDEA_AURORA_TAG=1.5.0` in `aurora/.env` (or export it in your shell) to
   pin the release tag, or leave it unset to follow `latest`.
2. Pull and start (or build locally):

```sh
cd aurora
CHALDEA_AURORA_TAG=1.5.0 docker compose pull   # or: docker compose up -d --build
docker compose up -d
```

Without `UPLINK_INFERENCE_URL` set in `aurora/.env`, Aurora starts `:3000` in
**Standby** mode — existing dashboards, auth, notifications, and UPS controls
continue working immediately, and `/gateway` displays a setup guide until you
enable `:3001`.

### Bare-Metal Node
Ensure `node --version` is `>= 24.2.0`, install the `chaldea-gateway` binary on
`PATH` (from `chaldea-gateway-v1.5.0-linux-<arch>.tar.gz` or `CHALDEA_GATEWAY_BIN`),
rebuild Aurora, and start via `pnpm --dir aurora start` (which runs
`node --env-file-if-exists=.env server.ts`, loading `aurora/.env` automatically
when present without overriding exported shell variables):

```sh
pnpm --dir aurora install --frozen-lockfile
pnpm --dir aurora build
pnpm --dir aurora start
```

---

## 6. Step 4 — Enable the `:3001` Inference Gateway (New in v1.5)

### Required Environment Variables (`aurora/.env`)
Add these variables to `aurora/.env` to activate `chaldea-gateway` on `:3001`:

```dotenv
# Uplink :7979 inference listener (distinct from UPLINK_URL on :7575)
UPLINK_INFERENCE_URL=http://192.0.2.10:7979
# Must match Uplink's CHALDEA_OPENAI_API_KEY and MUST NOT equal UPLINK_API_KEY
UPLINK_INFERENCE_KEY=<uplink-inference-secret>

# Host bind for :3001 (defaults to 127.0.0.1:3001; set 0.0.0.0 for direct LAN access)
AURORA_INFERENCE_BIND=127.0.0.1
AURORA_INFERENCE_PORT=3001
```

> [!WARNING]
> **Fail-closed credential separation:** `chaldea-gateway` refuses to start if
> `UPLINK_INFERENCE_URL` is set without `UPLINK_INFERENCE_KEY`, or if
> `UPLINK_INFERENCE_KEY` equals `UPLINK_API_KEY`. Keep `:7575` control keys and
> `:7979` inference keys strictly separate.

### Optional Gateway Environment Variables

| Variable | Default | Purpose |
|---|---|---|
| `CHALDEA_GATEWAY_MODEL_PREFIX` | *(empty)* | Prefix added to published model IDs (e.g. `spark/`) and transparently stripped/echoed on requests |
| `CHALDEA_GATEWAY_METRICS_TOKEN` | *(disabled)* | Bearer token enabling `GET :3001/metrics` Prometheus scraping |
| `CHALDEA_GATEWAY_REQUEST_RETENTION_DAYS` | `30` | Days to retain detailed `request_logs` rows (`0` disables pruning; `usage_hourly` is retained separately per `CHALDEA_GATEWAY_USAGE_RETENTION_DAYS`) |
| `CHALDEA_GATEWAY_USAGE_RETENTION_DAYS` | `365` | Days to retain `usage_hourly` rollup rows (`0` = unlimited, max `3650`). Unrouted `4xx`/`5xx` failures without a served model are bucketed under `_unknown` in `usage_hourly` (while `request_logs` retains the clamped `requested_model` for inspection) |
| `CHALDEA_GATEWAY_MAX_BODY_BYTES` | `33554432` (32 MiB) | Maximum HTTP request body size on `:3001` |
| `CHALDEA_GATEWAY_MAX_BUFFERED_BODY_BYTES` | *(empty — `max(256 MiB, max_body_bytes)`)* | Optional upper bound in bytes for in-flight buffered bodies (HTTP requests/responses and gRPC frames) on `:3001` (must be `>= max(1 MiB, CHALDEA_GATEWAY_MAX_BODY_BYTES)` when set; leave empty unless tightening explicitly) |
| `CHALDEA_GATEWAY_MAX_CONNECTIONS` | *(empty — `512`)* | Optional global concurrent connection limit on `:3001` |
| `CHALDEA_GATEWAY_CA_CERT` | `NODE_EXTRA_CA_CERTS` | Custom PEM CA bundle for HTTPS `UPLINK_INFERENCE_URL` |
| `CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS` | `25` | Graceful drain window (`1..=300` seconds) for in-flight HTTP/gRPC streams on `SIGTERM` (Aurora forwards the normalized value and waits `grace + 6s` before `SIGKILL`) |
| `SHUTDOWN_TIMEOUT` | `30` | Aurora `:3000` HTTP/SSE graceful drain timeout in seconds on `SIGTERM` |

*(Legacy `AURORA_GATEWAY_*` and `AURORA_METRICS_TOKEN` names are accepted as
fallbacks when the `CHALDEA_GATEWAY_*` equivalents are unset. In Docker Compose,
keep `stop_grace_period` higher than both `SHUTDOWN_TIMEOUT` and
`CHALDEA_GATEWAY_SHUTDOWN_GRACE_SECS` — the shipped `aurora/docker-compose.yml`
sets `stop_grace_period: 40s` — so Docker does not `SIGKILL` Aurora before
in-flight streams and SQLite WAL checkpoints complete.)*

Restart Aurora (`docker compose up -d`), then confirm `:3001` is healthy:

```sh
curl -fsS http://127.0.0.1:3001/health
```

### Mint Virtual Keys & Migrate Inference Clients
1. Open Aurora at **`/gateway` -> Virtual Keys** and click **Mint Virtual Key**
   to generate a key (`sk-chaldea-vk_<id>_<secret>`) per client (for example
   `open-webui`, `claude-code`, `flare-code`). Copy the secret immediately — it
   is displayed once and stored only as a SHA-256 digest.
2. Point clients at `:3001` (or your reverse-proxied public domain) with their
   new `sk-chaldea-vk_...` key instead of Uplink's static `:7979` key.
   See [Connecting Inference Clients & `flare code`](inference-clients.md) for
   per-client examples.
3. Restrict direct access to `spark-0:7979` in your host firewall so only the
   Aurora host (and break-glass LAN maintenance) can reach `:7979`.

### Reverse-Proxy Split Routing
If you front Aurora with Nginx, OpenResty, or Caddy, split inference and
cockpit traffic cleanly:
- Route `/v1/*`, `/tokenize`, `/v1/tokenize`, `/rerank`, `/models*`, `/model/info`, and
  HTTP/2 `h2c` `/flare.continuations.v1.ContinuationService/*` to **`:3001`**
  with streaming buffering disabled (`X-Accel-Buffering: no`), read timeout
  `>= 1860s` (for cold hotswaps), and body limit `>= 32m`.
- Route `/` and `/api/*` to **`:3000`**.
- Keep `:3001/metrics` restricted to internal Prometheus scrapers (do not
  expose `/metrics` publicly).

Full Nginx and Caddy templates are in [docs/gateways.md](../gateways.md).

---

## 7. Step 5 — Optional HyperFlare `v0.8.0`–`v0.8.1` Feature Setup

No extra configuration is required to stay on HyperFlare `v0.7.9`/`v0.7.10` —
all `v0.8.x` features degrade gracefully. Once your Sparks run HyperFlare
`v0.8.0+` (or `v0.8.1+`):

1. **Live Orbit `Hello` telemetry:** Automatically populates per-node
   `cli_version`, `roce_transport`, and `instance_id` on Overview (`NodeCard`)
   and System -> Fleet Parity with zero SSH.
2. **Switch Fleet HyperFlare Updates to `Release Binary` channel (or install `.deb` packages):**
   - For fresh Ubuntu/Debian installs on `v0.8.1+`, upstream HyperFlare also
     publishes `.deb` release packages as an optional installation path
     alongside `install.sh` and source builds.
   - Perform one final upgrade to `v0.8.0+` (via `Source Build`, `.deb`, or
     `flare agent install`) so every Spark agent advertises `self_update = true`.
   - In Aurora **System -> Maintenance -> HyperFlare Updates**, switch Channel
     to **Release Binary** (optionally pinning a target tag like `v0.8.1`).
     `flare selene` is built directly into the `flare` binary on `v0.8.0+`,
     while `hyperflare-recipes` / `heliopause` remain on `Source Build`.
3. **Catalog Hub Search & Offline MTP Specs:** Open **Catalog -> Cores -> Search Hub**
   to query Hugging Face models filtered to your cluster's detected GPU
   platform, TP degree, and topology (`flare models search --json`), then
   inspect or download in one click. On `v0.8.1+`, expanding **Specs** on
   speculative cores also lists captured MTP draft depths and batch capacities
   (`speculation.captured_draft_depths`).
4. **Opt-in Remote `flare plan` (`v0.8.1+`):** In Command Builder, selecting a
   Hugging Face `owner/repo[@rev]` reference on a single-host plan exposes an
   opt-in **Allow remote HF metadata for Preview Plan (Flare v0.8.1+)** checkbox
   (unchecked by default so air-gapped clusters remain offline) that passes
   `allow_remote: true` to `POST /api/groups/plan`, inspecting signed core
   headers over HTTP Range without downloading weights and reporting download
   size and file count.
5. **Stateless `ENCODE`, Audio Transcription (`ASR` / `Audio-In`), Audio Diffusion, and Host-Cache Telemetry:**
   - Embedding and rerank FLARE cores (`v0.8.0+`) are discovered on `/v1/models`
     and `/v1/model/info` (`embedding_dim` / `score_dim`) and routed through
     both Uplink `:7979` and Gateway `:3001`.
   - Dedicated ASR cores (`audio->text`, `ASR`), hybrid audio-input cores
     (`text+audio->text`, `Audio-In`), and standalone zero-KV audio-diffusion
     cores (`text->audio` with `steps`, `Audio Diff`) route across
     `/v1/audio/transcriptions`, `/v1/audio/translations`, and `/v1/audio/speech`
     with matching badges in Aurora and `chaldea top`.
   - Host-tier prefix cache hit rates (`flare_host_cache_lookup_tokens_total` /
     `flare_host_cache_reused_tokens_total`, `v0.8.1+`) appear automatically as
     **Host Hit** in Aurora's Flare Hero card whenever host-tier lookups occur.
   - Operational Helios endpoints under `/v1/*` (`/v1/sleep`, `/v1/wake_up`,
     `/v1/is_sleeping`, `/v1/cache/*`, and `/v1/worker`) are blocked with `404`
     on both `:7979` and `:3001`.

---

## 8. Step 6 — Backups & Post-Upgrade Verification

With `v1.5.0`, back up both sides independently:
- **Controller (`spark-0`):** `chaldea backup -o <archive.tar.gz>` (`.tar.gz`
  archive of Uplink config, saved groups, services, and credentials; `--output`
  is accepted as the long form).
- **Aurora host:** `chaldea-gateway backup --data-dir <data-dir> --out <dir>`
  (online WAL-safe snapshot of `gateway.db`, `gateway-logs.db`,
  `gateway-audit.jsonl`, `PRAGMA integrity_check`, and SHA-256 `manifest.json`;
  pass `--no-logs` for keys-only snapshots).

Final verification checklist:
- [ ] `chaldea doctor` passes on `spark-0` with zero unexpected drift.
- [ ] Aurora `:3000` loads cleanly on desktop and mobile (check `/gateway` shows
      **Running** or **Standby** as configured).
- [ ] A test request through `:3001/v1/chat/completions` with a minted
      `sk-chaldea-vk_...` key succeeds, returns `x-chaldea-request-id`, and
      appears under `/gateway -> Requests` and `/gateway -> Overview & Usage`.
- [ ] `curl -i http://127.0.0.1:3001/api/cluster` returns `404` (listener
      isolation verified).
- [ ] Old `uplink/target/` directory removed on source-built Spark checkouts.
