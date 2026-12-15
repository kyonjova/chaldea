# On-Demand Headless Orca Server (`orca-server`) on DGX Spark

Run the standalone headless **Orca IDE server** (`orca-server`) on a DGX Spark
node as a disabled-at-boot `systemd --user` service managed on demand through
Chaldea's `[[service]]` registry (`kind = "tcp"`).

---

## Why Run `orca-server` On Demand

On NVIDIA DGX Spark (GB10, 128 GiB unified CPU/GPU memory per node), host RAM
usage directly reduces the unified memory budget available to HyperFlare model
weights and KV cache (see [design.md](design.md)).

- **Always-on memory overhead:** A single-point `x86_64` measurement of
  `orca-server` (`v1.4.308`, ~2 days uptime, 4 active worktrees, 9 open shells)
  consumed **887.4 MiB PSS** (1.14 GiB summed RSS) across five Node processes
  before counting any coding agents spawned inside it. ARM64 DGX Spark footprint
  will vary by workload, but stopping the server when idle reclaims that memory
  immediately.
- **No re-pairing after restart:** `orca pair` preserves previously paired
  desktop and mobile clients across `orca-server` restarts, so stopping and
  starting the daemon on demand lets clients reconnect automatically.
- **Why `kind = "tcp"`:** `orca-server` serves its RPC protocol on TCP port
  `6768` and returns `HTTP 404` on `/`, `/health`, and `/api/health`. Chaldea's
  `kind = "tcp"` readiness probe performs a bounded zero-byte TCP connect
  (`1.5 s` timeout) without sending application bytes and excludes the endpoint
  from the `:7979` OpenAI router.

---

## 1. Install the Headless ARM64 Archive

For automatic versioned installs, rollback-safe updates, and PTY-daemon status inspection across both `arm64` and `x86_64` hosts, install the packaged helper scripts from [uplink/examples/orca-mgmt/](../uplink/examples/orca-mgmt/README.md) (`orca-update-server` and `orca-server-mgmt`), which extract into `~/.local/opt/orca-server/` and manage the user-writable symlink `~/.local/bin/orca-ide`:

```sh
install -m 0755 uplink/examples/orca-mgmt/orca-update-server uplink/examples/orca-mgmt/orca-server-mgmt ~/.local/bin/
orca-update-server
```

Or unpack the native Linux ARM64 headless release (`orca-server-linux-arm64.tar.gz`) manually on your target Spark node (for example `spark-0`) under `~/.local/opt/orca-server/current/` and link `~/.local/bin/orca-ide`:

```sh
mkdir -p ~/.local/opt/orca-server/current ~/.local/bin
tar -xzf orca-server-linux-arm64.tar.gz -C ~/.local/opt/orca-server/current --strip-components=1
ln -sfn ~/.local/opt/orca-server/current/bin/orca-ide ~/.local/bin/orca-ide
~/.local/bin/orca-ide --version
```

---

## 2. Install the Disabled-at-Boot User Unit

Copy the reference unit template from
[uplink/examples/systemd/orca-server.service](../uplink/examples/systemd/orca-server.service)
and replace `<tailscale-or-lan-ip>` with the interface IP reachable by your
paired Orca clients (for example `192.0.2.10` or your node's Tailscale IP):

```sh
mkdir -p ~/.config/systemd/user
cp uplink/examples/systemd/orca-server.service ~/.config/systemd/user/
$EDITOR ~/.config/systemd/user/orca-server.service
systemctl --user daemon-reload
sudo loginctl enable-linger "$USER"
```

> **Leave the unit disabled at boot:** Do **not** run
> `systemctl --user enable orca-server.service`. Leaving it disabled keeps the
> node's unified memory clean after reboots while still allowing Chaldea to
> start, stop, and stream logs via `systemctl --user` and `journalctl --user`.

---

## 3. Register `orca-server` in Chaldea

Choose any one of the three registration paths:

### Option A — Static `uplink.toml` Entry

Add a `[[service]]` block to `~/.config/chaldea/uplink.toml` on your Orbit
controller host and restart Uplink:

```toml
[[service]]
id = "orca-server"
name = "Orca Server"
kind = "tcp"
category = "dev"
driver = "systemd"
unit = "orca-server.service"
systemd_user = true
node = "spark-0"
url = "tcp://<tailscale-or-lan-ip>:6768"
warn_on_flare_overlap = true
stop_on_quiet_hours = true
start_timeout_seconds = 30
stop_timeout_seconds = 15
```

Match `url` to the address passed to `orca-ide serve --bind` (use
`url = "tcp://127.0.0.1:6768"` if you omit `--bind` behind a reverse proxy or
configure `--bind 0.0.0.0` / `--bind 127.0.0.1`).

### Option B — Aurora Web UI (`/services`)

1. Open **Services → Add Service**.
2. Set **Service ID** `orca-server`, **Display Name** `Orca Server`,
   **Driver** `systemd (user)`, **Kind** `TCP port`, **Node** `spark-0`,
   **TCP Endpoint** `tcp://<tailscale-or-lan-ip>:6768`, and **User Unit**
   `orca-server.service`.
3. Choose whether **Stop during Quiet Hours** should remain checked.

### Option C — CLI (`chaldea service add`)

```sh
chaldea service add orca-server \
  --name "Orca Server" \
  --kind tcp \
  --driver systemd \
  --unit orca-server.service \
  --node spark-0 \
  --url tcp://<tailscale-or-lan-ip>:6768
```

Pass `--no-quiet-hours-stop` if you want `orca-server` to stay up across
scheduled Quiet Hours unloads.

---

## 4. Pair Clients & Operate On Demand

1. Keep `--no-pairing` on `ExecStart` in `orca-server.service` so no unsolicited pairing link sits open at startup, and start the service from Aurora (**Services → Start**), `chaldea top` (`[v] → Enter`), or `systemctl --user start orca-server.service`.
2. Mint a fresh pairing offer **live without restarting** (use `orca-ide`, not `orca`, so Ubuntu does not launch the GNOME screen reader; each pairing link is single-use per device):
   - **Desktop / another PC** (Orca → **Settings → Remote Orca Servers → Add Server**):
     ```sh
     ORCA_USER_DATA_PATH="$HOME/.config/orca" ~/.local/bin/orca-ide pair --address <your-pairing-address>
     ```
   - **Phone / Orca Mobile** (prints a terminal QR code + link):
     ```sh
     ORCA_USER_DATA_PATH="$HOME/.config/orca" ~/.local/bin/orca-ide pair --mobile --address <your-pairing-address>
     ```
   - Pass `--rotate` to mint a fresh link if an earlier offer was already consumed, and list/revoke paired devices anytime with `orca-ide pair devices` / `orca-ide pair revoke <id>`.
3. Toggle **Stop** / **Start** whenever you need coding sessions vs. maximum KV-cache headroom — previously paired desktop and mobile clients reconnect automatically across restarts:
   - **Live logs:** Open the **Logs** drawer in Aurora or press `[l]` in
     `chaldea top` (`[v]`) to stream `journalctl --user -u orca-server.service -f`.
   - **KV overlap warnings:** With `warn_on_flare_overlap = true`, launching a
     HyperFlare group that includes `spark-0` while `orca-server` is ready
     surfaces a non-blocking warning so you can decide whether to stop it first.
   - **Quiet Hours vs. safety shutdowns:**
     - `stop_on_quiet_hours = true` (default): scheduled and manual Quiet Hours
       unloads (`[quiet_hours].stop_services = true`) stop `orca-server`.
     - `stop_on_quiet_hours = false`: Quiet Hours skips `orca-server` (shown
       with a `quiet-exempt` badge in Aurora, `chaldea top`, and
       `chaldea service list`), and if a transient UPS outage stops it during
       Quiet Hours, mains restore (`on_restore = "resume_last"`) brings it back
       immediately. **UPS battery shutdown**, **Down Fleet**
       (`POST /api/fleet/down`), **Graceful Power-Cycle**, and **Maintenance
       idle gates** still stop or guard it regardless of `stop_on_quiet_hours`.

---

## 5. Checking for Updates & Upgrading `orca-server`

Because Orca ships frequent releases, Chaldea tracks `orca-server` natively in **System → Doctor & Tools** (`GET /api/tools?check_updates=1` compares your installed `orca-ide` release against the latest `stablyai/orca` GitHub Release).

Install the de-identified updater from `uplink/examples/orca-mgmt/orca-update-server` into `~/.local/bin/orca-update-server` (`chmod 755`):

- **CLI (interactive):** `orca-update-server` (or `orca-update-server --yes` non-interactively).
- **Aurora Web UI:** Open **System → Doctor & Tools → Companion Tools**, click **Check Updates**, and click **Upgrade** on `orca-server` (`POST /api/tools/orca-server/upgrade`, `Admin` scope). Because `orca-update-server` defaults to `~/.local/bin/orca-ide`, no `sudo` is required; if you override `ORCA_BIN_LINK=/usr/local/bin/orca-ide`, grant passwordless `ln -sfn` or configure a matching `[[tools]]` `program` entry. Upgrades run in a detached server task so browser disconnects or short reverse-proxy timeouts (`proxy_read_timeout`) will not interrupt an in-flight install (set `proxy_read_timeout 180s;` in Nginx Proxy Manager if you want the live output summary in the browser).
- Stopped on-demand services stay stopped after upgrading; running services restart, auto-detect `--bind`/`--port` from `ExecStart` (or your registered `[[service]]` URL), and verify TCP readiness before pruning older versions.
