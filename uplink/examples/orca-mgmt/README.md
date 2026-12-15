# Headless Orca Server Management Helpers (`orca-mgmt`)

Versioned installer, updater, and `systemd --user` management helpers for running
the headless **Orca IDE server** (`stablyai/orca`) on Linux `arm64` (DGX Spark) or
`x86_64` hosts on demand via Chaldea.

## Files

- **`orca-update-server`** — Downloads the latest `orca-server-linux-{arm64,x64}.tar.gz`
  release from `stablyai/orca`, extracts into `~/.local/opt/orca-server/orca-server-<ver>-linux-<arch>`,
  atomically flips `~/.local/bin/orca-ide` (override via `ORCA_BIN_LINK`), restarts `orca-server.service`
  **only if it was already running** (auto-detecting `--bind`/`--port` from `ExecStart` and leaving
  stopped on-demand units stopped), and prunes old versions while keeping `KEEP_VERSIONS=2` and
  skipping any version still held by a live PTY daemon.
- **`orca-server-mgmt`** — Companion CLI for inspecting live status, PID/RSS, port health,
  active `orca-daemon-*.scope` PTY counts, logs, agent hooks, and triggering `update`.
- **`orca-serve.service`** — Disabled-at-boot `systemd --user` unit reference (install as
  `~/.config/systemd/user/orca-server.service`; both scripts default to `orca-server.service`
  and fall back to `orca-serve.service` if present).

## Quick Install on a DGX Spark (`spark-0`)

```sh
install -m 0755 orca-update-server orca-server-mgmt ~/.local/bin/
mkdir -p ~/.config/systemd/user
cp orca-serve.service ~/.config/systemd/user/orca-server.service
$EDITOR ~/.config/systemd/user/orca-server.service
systemctl --user daemon-reload
sudo loginctl enable-linger "$USER"

# Pull and install the latest linux-arm64 release:
orca-update-server
```

Leave `orca-server.service` **disabled at boot** (do not run `systemctl --user enable`)
and register it with Chaldea as a `kind = "tcp"` service (see
[docs/orca-server.md](../../../docs/orca-server.md)):

```sh
chaldea service add orca-server \
  --name "Orca Server" \
  --kind tcp \
  --driver systemd \
  --unit orca-server.service \
  --node spark-0 \
  --url tcp://192.0.2.10:6768
```

## Optional Environment Overrides

| Variable | Default | Purpose |
|---|---|---|
| `ORCA_BIN_LINK` | `~/.local/bin/orca-ide` | Symlink updated on upgrade and probed by `orca-server-mgmt` |
| `ORCA_SERVICE_NAME` | `orca-server.service` (falls back to `orca-serve.service`) | User unit managed by both scripts |
| `ORCA_HOST` | Auto-detected from `--bind` (fallback `127.0.0.1`) | Host checked by TCP health probes |
| `ORCA_PORT` | Auto-detected from `--port` (fallback `6768`) | Port checked by TCP health probes |
| `ORCA_PUBLIC_URL` | `http://<ORCA_HOST>:<ORCA_PORT>` | Display URL printed by `orca-server-mgmt status` |
