# Running Uplink as a systemd user service

Runs `chaldea uplink` in the foreground under the operator's user session (so it
reads `~/.config/chaldea/uplink.toml`, `~/.config/chaldea/keys.toml`, and
`~/.config/flare/`) and logs to `journald`.

## Install

```sh
install -m 0755 uplink/target/release/chaldea ~/.local/bin/chaldea
mkdir -p ~/.config/systemd/user
cp uplink/examples/systemd/chaldea-uplink.service ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now chaldea-uplink.service
```

Keep it running after you log out:

```sh
sudo loginctl enable-linger "$USER"
```

## Check logs & status

```sh
systemctl --user status chaldea-uplink.service
journalctl --user -u chaldea-uplink.service -f
chaldea uplink status
```

---

# On-demand Orca headless server (`orca-server.service`)

Runs `orca serve` as a **disabled-at-boot** user service so operators can start
and stop it on demand from Aurora (`/services`), `chaldea top` (`[v]`), or
`chaldea service`, avoiding resident RAM usage while large HyperFlare models run.

## Install

1. Extract the native Linux ARM64 headless archive (`orca-server-linux-arm64.tar.gz`)
   under `~/.local/opt/orca-server/current/`.
2. Copy the unit template and replace `<tailscale-or-lan-ip>` with the address
   reachable by paired Orca clients:

```sh
mkdir -p ~/.config/systemd/user
cp uplink/examples/systemd/orca-server.service ~/.config/systemd/user/
$EDITOR ~/.config/systemd/user/orca-server.service
systemctl --user daemon-reload
sudo loginctl enable-linger "$USER"
```

Do **not** run `systemctl --user enable orca-server.service` — leaving the unit
disabled keeps it stopped at boot so Chaldea controls its lifecycle on demand.

3. Register the service in `~/.config/chaldea/uplink.toml` (or via Aurora
   `/services` → **Add Service**, or `chaldea service add --kind tcp`):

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
url = "tcp://127.0.0.1:6768"
warn_on_flare_overlap = true
stop_on_quiet_hours = true
start_timeout_seconds = 30
stop_timeout_seconds = 15
```

If `orca serve --bind <tailscale-or-lan-ip>` binds to a specific interface
instead of `0.0.0.0`, set `url = "tcp://<tailscale-or-lan-ip>:6768"` so the TCP
readiness probe targets that bound address. Set `stop_on_quiet_hours = false`
to keep the server running across scheduled Quiet Hours unloads (UPS battery
shutdown, Down Fleet, and maintenance idle gates still stop it).
