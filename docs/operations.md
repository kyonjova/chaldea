# Operations Guide (Install, Upgrade, Backup, Troubleshooting, Uninstall)

Day-2 operational procedures for running Chaldea Uplink on an Orbit controller
host.

---

## 1. Install & First-Run Setup

```sh
cargo build --release --manifest-path uplink/Cargo.toml
install -Dm755 uplink/target/release/chaldea ~/.local/bin/chaldea

# Interactive wizard: configures uplink.toml, API key, optional TLS, systemd (+ lingering),
# passwordless cache-purge & spark-update helpers (local + peer SSH), ntfy, and ComfyUI.
chaldea init

# Non-interactive automation example:
# chaldea init --yes --tls --install-systemd --install-purge --install-spark-update

# Interactive init also offers optional groups (OpenAI Router & Hotswap,
# Notifications, Quiet Hours, UPS, Flare Update, Retention). Each selected
# group shows recommended defaults with an option to customize them.
# Re-running init preserves existing comments/formatting in uplink.toml.

# Verify config, keys, TLS, Orbit, SSH peers, RDMA links, and local vs NFS storage
chaldea doctor

# Opt-in read-only Orbit fabric diagnostics (never passes --write):
# modes: ring (default), chain, ring,proxy, chain,proxy, ring,switch-only, chain,switch-only
chaldea doctor --fabric ring
```

**Storage tiers (`[catalog]` in `uplink.toml`):**
- `models_dir` (default `/mnt/models`, e.g. shared NFS/NAS): raw Hugging Face source checkpoints for Ignition (`target: "models"`).
- `cores_dir` (default `~/hyperflare/flare-cores`, local NVMe): prepared Hugging Face FLARE cores (`target: "cores"`, auto-selected for `*-FLARE` repos / hardware branches) so Flare reads off local NVMe instead of streaming over NFS.
- `flare download` (`mode: "flare"`): uses Flare's native local cache (`paths.core_cache` or `~/.cache/flare/cores`).

Start Uplink either via systemd (recommended) or `--detach`:

```sh
systemctl --user enable --now chaldea-uplink
# Or:
chaldea uplink --detach
chaldea uplink status
chaldea restart        # auto-detects systemd user unit vs detached daemon
chaldea logs -f        # streams journalctl -u chaldea-uplink or uplink.log
```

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
cargo build --release --manifest-path uplink/Cargo.toml
install -Dm755 uplink/target/release/chaldea ~/.local/bin/chaldea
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
# Auto-detects existing uplink.toml and upgrades in place (preserves all settings,
# secrets, unknown sections, and mode 0600; writes uplink.toml.bak first with original
# formatting and comments before re-rendering normalized TOML):
chaldea init

# Verifies config, keys, TLS, and helper parity (`--fix` syncs updated scripts
# such as `chaldea-spark-update shutdown` and sudoers across local + peer Sparks):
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
  - `~/.local/state/chaldea/group-models.json` (persisted dormant hotswap model-ID & modality metadata)
  - `audit.jsonl` (rotates at 5 MiB into `.1`..`.3`, pruned after 90 days by
    default; `GET /api/audit` reads across rotated files seamlessly)
  - `benchmarks/bench-<timestamp>-<id>.json` (pruned to last 50 files / 90 days
    by default)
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
- **Offline backup & validated restore (mode `0600` `.tar.gz`):**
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
