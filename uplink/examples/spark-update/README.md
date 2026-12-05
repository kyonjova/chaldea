# DGX Spark Fleet OS & Firmware Update Helper

Runs the standard DGX Spark update sequence (`apt update`, `apt dist-upgrade`,
`fwupdmgr refresh`, `fwupdmgr update`) across all Sparks without giving Uplink
unrestricted passwordless `sudo`, and **never reboots automatically** — reboot
only runs after explicit operator confirmation (`POST /api/maintenance/reboot`).

## Install on Every Spark (`spark-0`, `spark-1`, `spark-2`, `spark-3`)

```sh
sudo install -o root -g root -m 0755 chaldea-spark-update /usr/local/bin/chaldea-spark-update
sudo install -o root -g root -m 0440 sudoers.example /etc/sudoers.d/chaldea-spark-update
sudo visudo -c
```

## How Uplink Orchestrates It

1. `POST /api/maintenance/update` (refuses with `409` while a Flare model or
   ComfyUI is running unless `{"force": true}`):
   - Runs `upgrade` on all **peer Sparks in parallel** (`3, 2, 1` order) over
     SSH, streaming each node's output live over `GET /api/maintenance/stream`.
   - Runs `upgrade` on the **controller Spark (`0`)** after peers finish.
   - Pauses in state `awaiting_reboot` with per-node `needs_reboot` flags so
     you can review every node's log first.
2. `POST /api/maintenance/reboot` (explicit confirmation):
   - Schedules reboots on peers (`3, 2, 1`) first, then the controller (`0`)
     last using `systemd-run --on-active=2s systemctl reboot` so HTTP/SSH finish
     cleanly before the node goes down.
3. `POST /api/maintenance/dismiss` skips rebooting if you decide to hold off.
