# Operations Guide (Install, Upgrade, Backup, Troubleshooting, Uninstall)

Day-2 operational procedures for running Chaldea Uplink on an Orbit controller
host.

---

## 1. Install & First-Run Setup

```sh
cargo build --release -p chaldea-uplink
install -Dm755 target/release/chaldea ~/.local/bin/chaldea

# Interactive wizard: configures uplink.toml, API key, optional TLS, systemd (+ lingering),
# passwordless cache-purge & spark-update helpers (local + peer SSH), ntfy, and ComfyUI.
chaldea init

# Non-interactive automation example:
# chaldea init --yes --tls --install-systemd --install-purge --install-spark-update

# Interactive init also offers optional groups (OpenAI Router & Hotswap,
# Notifications with live test push, Quiet Hours, UPS, Flare Update, Retention).
# Each selected group shows recommended defaults with an option to customize them.
# Re-running init prints a secret-redacted summary of existing non-default
# uplink.toml settings before prompting or writing, preserves comments and
# formatting in place, and requires explicit confirmation for interactive --force.

# Verify config, keys, TLS, Orbit, SSH peers, RDMA links, local vs NFS storage,
# and stray $HOME Astrolabe Tetris HTML artifacts
chaldea doctor

# Send a live test ntfy push using [notify] + uplink.env
chaldea doctor --test-notify

# Opt-in read-only Orbit fabric diagnostics (never passes --write):
# modes: ring (default), chain, ring,proxy, chain,proxy, ring,switch-only, chain,switch-only
chaldea doctor --fabric ring
```

**Storage tiers (`[catalog]` and `[astrolabe]` in `uplink.toml`):**
- `models_dir` (default `/mnt/models`, e.g. shared NFS/NAS): raw Hugging Face source checkpoints for Ignition (`target: "models"`).
- `cores_dir` (default `~/hyperflare/flare-cores`, local NVMe): prepared Hugging Face FLARE cores (`target: "cores"`, auto-selected for `*-FLARE` repos / hardware branches) so Flare reads off local NVMe instead of streaming over NFS.
- `flare download` (`mode: "flare"`): uses Flare's native local cache (`paths.core_cache` or `~/.cache/flare/cores`).
- `[astrolabe].output_dir` (default `<state_dir>/benchmarks/artifacts`, editable in Aurora **System → Settings**): isolates Astrolabe execution via `Command::current_dir` so generated files (such as `tetris` HTML) stay out of `$HOME` and are downloadable as sandboxed attachments via `GET /api/benchmark/artifacts/{name}`. `chaldea doctor` detects legacy Tetris HTML files left in `$HOME`, and `chaldea doctor --fix` moves them into `[astrolabe].output_dir`.

Start Uplink either via systemd (recommended) or `--detach`:

```sh
systemctl --user enable --now chaldea-uplink
# Or:
chaldea uplink --detach
chaldea uplink status
chaldea restart        # auto-detects systemd user unit vs detached daemon
chaldea logs -f        # streams journalctl -u chaldea-uplink or uplink.log
```

When editing whitelisted settings in Aurora **System → Settings** (`GET`/`POST /api/settings`), operators can also apply changes without SSH using **Save & Restart Uplink** or **Restart Uplink Now** (`POST /api/system/restart`). Uplink refuses the restart with `409` while a `FleetLease`, active `:7979` streams, video jobs, or hotswaps are in flight unless explicitly confirmed with `force: true`, restarts supervised systemd or detached daemons, and Aurora polls `/api/health` (`instance_id`) automatically until the new instance reconnects.

**HyperFlare `v0.7.10+` / `v0.7.11+` operational notes:**
- Multi-host Ignition builds (`POST /api/catalog/ignition/build` with `tp_size > 1`) require matching HyperFlare/Ignition versions across every participating Spark (`PROTOCOL 7` in `v0.7.10+`). When the installed `ignition` binary supports `--checkpoint-token-file`, Uplink generates a per-job 32-byte CSPRNG token, stages it atomically with mode `0600` on Rank 0 (`<state_dir>/ignition/tokens/`) and over SSH `stdin` (never on remote command lines) to each peer Spark, passes `--checkpoint-token-file <path>` to both `ignition export` and peer `ignition join`, and removes all staged token files on completion, failure, or cancellation. Older pre-`v0.7.10` binaries without `--checkpoint-token-file` omit the flag automatically.
- HyperFlare `v0.7.9+` supports multi-host `Execution.async_transfers` tiered-MoE GPU sleep/wake and pure-diffusion `--sleep-on-idle` / `--wake-on-request`. Level 1 sleep remains unsupported on unified-memory nodes such as GB10 Sparks; Uplink's sleep guards allow `"auto"` and explicit level `2` on unified-memory or unknown-memory nodes while rejecting explicit level `1` with `400`.
- Post-`v0.7.11` HyperFlare removes automatic load-time chat-template mark patches for legacy `qwen38`, `step5`, and `kimi3` cores; serving those models requires annotated cores built or pulled with chat-template marks intact.
- On Chaldea-managed clusters where `flare` was installed via HyperFlare's `install.sh`, set `[updates] auto = false` in `~/.config/flare/config.toml` on every Spark (`spark-0`..`spark-3`) so individual nodes do not auto-upgrade independently and drift out of cluster version parity.

---

## 2. Upgrading the Binary & Config

Uplink stores all configuration in `~/.config/chaldea/` and runtime state in
`~/.local/state/chaldea/`, so replacing the binary preserves all keys, TLS
certs, services, quiet-hours schedules, and audit history:

```sh
# Recommended one-command upgrade (pulls git, builds release, atomically installs,
# restarts chaldea-uplink.service if active, and prints next steps):
chaldea update

# Or manually:
git pull --ff-only
cargo build --release -p chaldea-uplink
install -Dm755 target/release/chaldea ~/.local/bin/chaldea
chaldea restart
```

After upgrading to a version that adds new optional features (such as `[quiet_hours]`
or `[ups]`), run:

> **v1.2.0 path migration:** the default HyperFlare repositories, FLARE cores,
> and ComfyUI paths moved to `~/hyperflare/repos/hyperflare-*`,
> `~/hyperflare/flare-cores`, and `~/ComfyUI`. `chaldea update` prints a
> warning (and `chaldea doctor` reports a `path_migration` check) when legacy
> paths or an outdated `chaldea-flare-update` helper are detected. Move your
> checkouts or set explicit `[flare_update]`, `[catalog]`,
> or `[comfy]` paths before the next Fleet HyperFlare Update, then run
> `chaldea doctor --fix` to refresh helper scripts.

```sh
# Auto-detects existing uplink.toml, prints a secret-redacted summary of existing
# non-default settings before prompting or writing, and upgrades in place
# (preserves settings, secrets, unknown sections, comments, formatting, and
# mode 0600; writes uplink.toml.bak first):
chaldea init

# Verifies config, keys, TLS, helper parity, and stray $HOME benchmark artifacts
# (`--fix` prints the existing non-default config summary, syncs updated scripts
# such as `chaldea-spark-update shutdown` and sudoers across local + peer Sparks,
# and migrates stray $HOME Tetris HTML files into [astrolabe].output_dir):
chaldea doctor
# chaldea doctor --fix
```

---

## 3. Backup & Restore

- **Configuration (back up securely — includes TLS private key, key digests & env secrets):**
  `~/.config/chaldea/` (`uplink.toml`, `uplink.env`, `keys.toml`, `tls/`)
- **Dynamic services, schedule, audit trail & benchmark reports:**
  - `~/.local/state/chaldea/services.json`
  - `~/.local/state/chaldea/quiet-hours.json` (live Quiet Hours overrides saved via API/Aurora)
  - `~/.local/state/chaldea/flare-update.json` (live Fleet HyperFlare fork/branch defaults saved via API/Aurora)
  - `~/.local/state/chaldea/group-models.json` (persisted dormant hotswap model-ID, modality metadata, and saved `core` ID provenance)
  - `~/.local/state/chaldea/openai-idle-unload.json` (optional live runtime override for `idle_unload_minutes`)
  - `audit.jsonl` (rotates at 5 MiB into `.1`..`.3`, pruned after 90 days by
    default; `GET /api/audit` reads across rotated files seamlessly)
  - `benchmarks/bench-<timestamp>-<id>.json` and `benchmarks/artifacts/` (default
    `[astrolabe].output_dir`; reports and default-directory artifacts are pruned
    to last 50 files / 90 days by default)
  - `uplink.log` (when using `--detach`; rotates at 10 MiB into `.1`..`.3` on
    startup—running under `systemd` uses `journald` automatically instead)
  - Tune all caps under `[retention]` in `uplink.toml`.

Restore permissions after copying to a new controller:

```sh
chmod 600 ~/.config/chaldea/keys.toml ~/.config/chaldea/tls/key.pem ~/.config/chaldea/uplink.env
```

---

## 4. Rotating API Keys & Renewing TLS Certificates

- **API keys (live reload, no Uplink restart required):**
  ```sh
  chaldea key new readonly --scope read --expires-in 30d
  chaldea key scope readonly control
  chaldea key expire readonly --no-expiry
  chaldea key reset aurora    # invalidates the old secret immediately
  chaldea key revoke old-key
  ```
- **OpenAI router (`:7979`) inference keys (`uplink.env`, mode `0600`):**
  ```sh
  chaldea openai keygen --write-env           # creates/writes CHALDEA_OPENAI_API_KEY
  chaldea openai keygen --write-env --force   # rotates an existing key in place
  chaldea restart                             # reloads uplink.env in Uplink
  ```
- **Native TLS certificate renewal:**
  ```sh
  chaldea tls init --san 192.0.2.10 --san spark-0 --force
  chaldea restart
  # Copy the new ~/.config/chaldea/tls/ca.pem to remote clients / Aurora host
  ```
- **Controller-side offline backup & validated restore (`spark-0`, mode `0600` `.tar.gz`):**
  Backs up Uplink configuration and state on the Orbit controller (`~/.config/chaldea/` and `~/.local/state/chaldea/`). This archive does **not** include Aurora's auth store or `chaldea-gateway` virtual keys/request logs on the Aurora host.
  ```sh
  # Back up ~/.config/chaldea/ (uplink.toml, keys.toml, top.key, tls/*.pem)
  # plus persisted config-like state JSONs (services, quiet-hours, flare-update, group-models):
  chaldea backup -o ~/chaldea-backup.tar.gz

  # Include audit.jsonl* logs and saved Astrolabe benchmark reports:
  chaldea backup -o ~/chaldea-full.tar.gz --include-history

  # Verify manifest, SHA-256 digests, and conflicts without modifying disk:
  chaldea restore ~/chaldea-backup.tar.gz --dry-run

  # Restore on a fresh or existing controller (--force snapshots overwritten files to .bak-*):
  chaldea restore ~/chaldea-backup.tar.gz --force
  chaldea doctor
  ```

- **Aurora-host inference gateway backup & restore (`chaldea-gateway backup`):**
  Backs up virtual keys (`gateway.db`), request logs & hourly usage rollups (`gateway-logs.db`), and gateway admin audit logs (`gateway-audit.jsonl`) on the Aurora host (`AURORA_DATA_DIR`, `/data` inside the Aurora container). Uses SQLite's online backup API (`rusqlite::backup::Backup`), runs `PRAGMA integrity_check` on every snapshot, enforces mode `0700`/`0600`, and writes a SHA-256 `manifest.json`.
  The Aurora container runs as unprivileged `USER node` and does not mount a `/backups` directory by default, so write snapshots to `/tmp` inside the container, copy them to the host, and remove the temporary directory (or add an explicit `- ./backups:/backups` bind mount writable by `node` / UID `1000` in `aurora/docker-compose.yml`):
  ```sh
  # Online backup while Aurora & chaldea-gateway continue serving (Docker Compose example):
  STAMP=$(date +%Y%m%d-%H%M%S)
  docker compose exec aurora chaldea-gateway backup \
    --data-dir /data \
    --out "/tmp/gateway-backup-${STAMP}"
  docker compose cp "aurora:/tmp/gateway-backup-${STAMP}" ./
  docker compose exec aurora rm -rf "/tmp/gateway-backup-${STAMP}"

  # Virtual keys and audit log only (omit gateway-logs.db for compact backups):
  docker compose exec aurora chaldea-gateway backup \
    --data-dir /data \
    --out "/tmp/gateway-backup-keys-${STAMP}" \
    --no-logs
  docker compose cp "aurora:/tmp/gateway-backup-keys-${STAMP}" ./
  docker compose exec aurora rm -rf "/tmp/gateway-backup-keys-${STAMP}"
  ```
  `--out` must not reside inside `--data-dir`. To restore a gateway snapshot onto an Aurora host:
  1. Stop Aurora (`docker compose down`) so `chaldea-gateway` closes its SQLite handles cleanly.
  2. Verify every file listed in `manifest.json` matches its recorded SHA-256 checksum.
  3. Copy `gateway.db`, `gateway-logs.db` (if present), and `gateway-audit.jsonl` (if present) into the Aurora data directory with mode `0600` inside a `0700` directory, and remove any stale `gateway.db-wal`, `gateway.db-shm`, `gateway-logs.db-wal`, or `gateway-logs.db-shm` sidecars from the target directory before starting.
  4. Start Aurora (`docker compose up -d`) and verify `GET /api/inference/status` and **Gateway → Virtual Keys** in the UI.
  *(Also back up `${AURORA_DATA_DIR}/auth.json` and optional `${AURORA_DATA_DIR}/power.json` separately with mode `0600` to preserve Aurora web login credentials and webhook power targets.)*

---

## 5. Troubleshooting

| Symptom | Check & Fix |
|---|---|
| `chaldea doctor` reports `[FAIL] flare` | Ensure `flare` is on `PATH` or set `flare = "/path/to/flare"` in `uplink.toml`. |
| `metrics_stream` disconnected or `orbit wire` errors | Run `flare orbit status` directly to confirm agents are reachable; verify `~/.config/flare/orbit.toml` and `chmod 600 ~/.config/flare/orbit/controller.key`. |
| Peer node CPU/NVML/RDMA missing | Enable `[ssh] enabled = true` and verify `ssh -o BatchMode=yes <peer> true` succeeds without prompts (check `chaldea doctor` → `ssh_peers`). |
| `rdma` warning (`DOWN` port) | Inspect physical QSFP DACs, `ibdev2netdev`, and `ethtool <iface>` before running multi-node TP launches. |
| `POST /api/groups/build-command` rejects nodes on a ring | Diagonal pairs (e.g. `spark-0,spark-2` on a 4-node ring) have no direct CX-7 cable; query `GET /api/cluster/placements?tp=2` for valid adjacent pairs. |
| Remote HTTPS client rejects cert | Copy `~/.config/chaldea/tls/ca.pem` (not `cert.pem` or `key.pem`) to the client and pass `--ca-cert ca.pem` or `NODE_EXTRA_CA_CERTS=/path/to/ca.pem`. |
| `chaldea doctor` reports `config_features` missing sections | Run `chaldea init` to upgrade `uplink.toml` in place (preserves settings, secrets, unknown sections, comments, and formatting; also writes `uplink.toml.bak`). |
| `GET /api/ups` shows `connection_state: "stale"` | NUT `usbhid-ups` is reconnecting after a USB HID reset (`ERR DATA-STALE`); Chaldea treats stale readings as inert (never triggers spurious unload/shutdown). On the NUT server, verify `usbhid-ups` permissions/udev rules and `MAXAGE 25` in `upsd.conf`. |
| `chaldea doctor` reports stray Astrolabe Tetris HTML files in `$HOME` | Run `chaldea doctor --fix` to move legacy `$HOME` Tetris HTML artifacts into `[astrolabe].output_dir` (default `<state_dir>/benchmarks/artifacts`). |
| Aurora **Save & Restart Uplink** (`POST /api/system/restart`) returns `409` | Either a `FleetLease`, active `:7979` stream, video job, or hotswap is in flight (wait for idle or confirm `force: true`), or Uplink is running in unsupervised foreground mode (restart it manually with `chaldea restart` or switch to `chaldea-uplink.service` / `chaldea uplink --detach`). |

---

## 6. Uninstall & Cleanup

```sh
# Stops Uplink, disables/removes the systemd user unit, and removes runtime state
# while preserving ~/.config/chaldea/ by default:
chaldea uninstall

# Full cleanup (also removes ~/.config/chaldea/: uplink.toml, keys.toml, tls/):
chaldea uninstall --purge-config
```

`chaldea uninstall` **never** modifies `~/.config/flare/orbit.toml`, model
directories (`/mnt/models`), or running Docker containers. It prints exact
one-line removal commands for the `chaldea` binary and any optional root-owned
helpers (`chaldea-drop-caches`, `chaldea-spark-update`, sudoers files) if they
are present.
