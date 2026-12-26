# Fleet Maintenance, Auxiliary Services & Backups

Keep every Spark updated safely without breaking cluster parity, manage
auxiliary GPU/TCP services alongside HyperFlare, and back up Chaldea's state.

## Prerequisites

- Passwordless SSH from `spark-0` to peer Sparks (`spark-1`..`spark-3`).
- For OS/firmware upgrades and reboots: run `chaldea init --install-spark-update`
  (or `chaldea doctor --fix`) so `chaldea-spark-update` and its allowlisted
  sudoers rule are installed on every Spark.

---

## Part 1: Fleet OS & Firmware Upgrades

1. Open Aurora **System → Fleet Update**.
2. If models or services are active, click **Down Fleet** first (or let the
   preflight guard warn you).
3. Click **Run Fleet Upgrade**:
   - Upgrades run in parallel across peer Sparks (`spark-1`..`spark-3`), then
     on the controller (`spark-0`), streaming per-node logs live.
   - Uplink automatically **pauses at `awaiting_reboot`** so you can review
     logs before rebooting.
4. Click **Reboot Fleet** (executes peers first, controller last) and wait for
   post-reboot `boot_id` verification to confirm every Spark came back on a
   fresh kernel.

---

## Part 2: Atomic Fleet HyperFlare Updates

Keeping every Spark on the **exact same HyperFlare commit** is critical for
multi-node TP and Ignition (`PROTOCOL 7`).

1. If `flare` was originally installed with HyperFlare's `install.sh`, set
   `[updates] auto = false` in `~/.config/flare/config.toml` on every Spark so
   nodes do not auto-upgrade independently and drift out of parity.
2. Open Aurora **System → Fleet Update → Fleet HyperFlare Update**.
3. Click **Check Parity** to compare installed binaries across all Sparks
   against upstream `main` (or your configured fork/branch).
4. Click **Update Fleet Flare**:
   - **Stage 1 (Build):** Pins one commit SHA and compiles `flare`, `selene`,
     and `hyperflare-recipes`/`ignition` in parallel across all Sparks. If any
     Spark fails to compile, **`flare-agent` services are untouched** and the
     fleet stays consistent.
   - **Stage 2 (Install):** Installs the new binaries and restarts
     `flare-agent` only after every Spark builds cleanly.

---

## Part 3: Auxiliary Services & ComfyUI

Chaldea manages ComfyUI, auxiliary GPU microservices (embeddings, rerankers,
STT/TTS, OCR), and non-HTTP TCP daemons (such as headless Orca Server) across
any Spark.

- **Via Aurora UI:** Open **Services → Add Service** to register `docker`,
  `systemd` (`--user`), or `monitor` services (note: `command` and system-wide
  `systemd` drivers are config-file-only for security).
- **Via CLI on `spark-0`:**

  ```sh
  # Example: register an on-demand TCP daemon exempt from Quiet Hours
  chaldea service add orca-server \
    --name "Orca Server" \
    --kind tcp \
    --driver systemd \
    --unit orca-server.service \
    --node spark-0 \
    --url tcp://192.0.2.10:44210 \
    --no-quiet-hours-stop
  ```

- **Full-Stack (Flare + ComfyUI):** Use the **Full Stack** bar at the top of
  **Services** to start Flare first (so KV pools size cleanly before ComfyUI)
  and stop ComfyUI first on teardown.
- `kind = "tcp"` services are never exposed or proxied on `:7979`.

See [docs/aux-services.md](../aux-services.md), [docs/comfyui.md](../comfyui.md),
and [docs/orca-server.md](../orca-server.md) for starter Compose and systemd
templates.

---

## Part 4: Upgrading Chaldea & Offline Backups

### Upgrade Chaldea Uplink
On `spark-0`:

```sh
chaldea update
chaldea doctor
```

`chaldea update` pulls `git`, compiles release, atomically replaces
`~/.local/bin/chaldea`, and restarts `chaldea-uplink.service` while preserving
all config, keys, TLS certs, and state.

### Upgrade Aurora
On the Aurora host:

```sh
cd aurora
docker compose pull && docker compose up -d
# Or if building locally:
docker compose up -d --build
```

### Back Up & Restore Uplink Config + State
Create an encrypted-permission (`0600`) archive with SHA-256 manifest:

```sh
# Config + TLS + keys + persisted service/quiet-hours/group-models state:
chaldea backup -o ~/chaldea-backup.tar.gz

# Include audit history and Astrolabe benchmark reports:
chaldea backup -o ~/chaldea-full.tar.gz --include-history
```

Verify a backup without touching disk, then restore if migrating controllers:

```sh
chaldea restore ~/chaldea-backup.tar.gz --dry-run
chaldea restore ~/chaldea-backup.tar.gz --force
chaldea doctor
```

---

## Common Pitfalls

- **Fleet Update refuses to start (`409`):** A model, ComfyUI, or Ignition job
  holds the `FleetLease`. Stop active workloads (or click **Down Fleet**)
  first; only use **Force while serving** when you explicitly intend to disrupt
  traffic.
- **Aurora Save & Restart Uplink returns `409`:** Wait for active `:7979`
  streams, video jobs, or operations to finish (or confirm forced restart). If
  Uplink was started in foreground mode instead of systemd/`--detach`, restart
  it manually from the shell.
- **Need to verify `chaldea` binary vs. Aurora version parity:** Hover the
  version label in Aurora's sidebar; it turns red when Aurora and Uplink
  versions diverge.

For complete CLI flags, key rotation, and uninstall instructions, see
[docs/operations.md](../operations.md).
