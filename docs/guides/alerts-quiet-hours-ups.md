# Alerts (`ntfy`), Quiet Hours & UPS Protection

Set up push notifications, scheduled off-hours unloads, and automatic UPS
battery shutdown with remote wake-on-power-restore.

## Prerequisites

- Uplink + Aurora running (see [Getting Started](getting-started.md)).
- For alerts: an `ntfy` server (self-hosted or `https://ntfy.sh`) and a topic
  name.
- For UPS protection: a NUT `upsd` server reachable from `spark-0` (and from
  the Aurora host if you want remote **Wake Fleet** / **Graceful Power-Cycle**).

---

## Part 1: Push Notifications (`ntfy`)

### Step 1: Configure in Aurora Settings
1. Open Aurora **System → Settings** and click **Notifications** in the left
   table of contents.
2. Fill in **ntfy topic URL** — **you must include the `/topic` path**, not
   just the server root:
   - Correct: `https://ntfy.example/chaldea` or `http://192.0.2.23:2586/chaldea`
   - Wrong: `https://ntfy.example` (rejected with a validation error / HTTP 400)
3. If your `ntfy` topic requires auth, enter the **raw token** in **ntfy bearer
   token** (do **not** type a leading `Bearer ` prefix—Uplink adds it
   automatically).
4. Toggle the alert events you want (start failures, unexpected exits / OOM,
   download completions, maintenance ready, thermal throttle, unreachable node,
   low memory, Quiet Hours, UPS events).

### Step 2: Test Before Restarting
1. Click **Send Test (Draft)** right in the **Notifications** header to test
   your unsaved URL and token immediately.
2. Once the test push arrives on your phone/desktop, click **Save & Restart
   Uplink**.
3. After Uplink reconnects, click **Send Test Notification** in the green
   banner (or run `chaldea doctor --test-notify` on `spark-0`) to confirm the
   live runtime config works.

---

## Part 2: Scheduled Quiet Hours

Quiet Hours automatically unloads running Flare groups (and optionally ComfyUI
/ auxiliary services) during off-hours to cut idle power draw and reclaim
unified RAM, without deleting any model weights or cores on disk.

### Configure in Aurora
1. Open Aurora **System → Quiet Hours**.
2. Toggle **Enabled**, pick the active weekdays, and set **Start time** and
   **End time** in 24-hour controller local time (overnight windows such as
   `23:00` → `07:00` are supported).
3. Choose workload behavior:
   - **Stop controllable services:** stops ComfyUI and services whose
     `stop_on_quiet_hours` is `true` (exempt individual services such as
     `orca-server` with `stop_on_quiet_hours = false`).
   - **Drain timeout / Force after drain:** leaving **Force after drain** off
     defers Quiet Hours cleanly and retries every 5 minutes if someone is
     actively chatting or running a job.
   - **Resume mode:** `none` (stay idle until requested), `last_running`
     (restore whatever was running before Quiet Hours), or `saved_groups`
     (always boot specific saved group names at window end).
4. Click **Save Schedule** (takes effect immediately—no Uplink restart needed).
   You can also click **Snooze** or **Run Now** anytime from the same panel.

---

## Part 3: NUT UPS Battery Protection & Remote Wake

Chaldea splits UPS safety across two layers:
- **Uplink (read-only NUT monitor on `spark-0`):** watches battery state with
  no NUT credentials; unloads workloads immediately on outage and shuts down
  peers first, then `spark-0`, before battery exhaustion.
- **Aurora (optional server-side NUT controller on an always-on host):** holds
  the restricted NUT instant-command credential to power-cycle outlets and wake
  the Spark fleet after power returns.

### Step 1: Enable Read-Only UPS Monitoring on Uplink
Open Aurora **System → Settings → UPS** (or edit `[ups]` in `uplink.toml`):

```toml
[ups]
enabled = true
host = "192.0.2.50"         # NUT upsd server IP
port = 3493
ups_name = "cyberpower"
poll_interval_seconds = 5
debounce_seconds = 10       # ignores brief power flickers & USB HID DATA-STALE blips
unload_on_battery = true    # immediately frees GPU load on OB
shutdown_after_seconds = 300 # 5 min on battery -> shutdown peers then controller
low_battery_pct = 20        # early shutdown if battery <= 20% (or LB/FSD flags)
on_restore = "stay_idle"    # "stay_idle" (recommended) or "resume_last"
```

Click **Save & Restart Uplink**. Confirm the UPS power readout appears in
Aurora **Overview** and **System → Fleet Update → UPS Battery Protection**.

*(Ensure passwordless shutdown helpers are installed across all Sparks via
`chaldea init --install-spark-update` or `chaldea doctor --fix`.)*

### Step 2: Optional Remote Wake & Graceful Power-Cycle (Aurora)
Run Aurora on an **always-on host separate from the Sparks** (for example a NAS
or homelab server):

1. On each Spark's BIOS/UEFI, set **Restore on AC Power Loss = Power On**.
2. On your NUT server (`upsd.users`), create a least-privilege user limited to
   the outlet cycle command (for CyberPower HID UPSes:
   `instcmds = shutdown.return`).
3. Set the `AURORA_NUT_*` variables in `aurora/.env` (credentials never leave
   the Aurora container):

   ```dotenv
   AURORA_NUT_HOST=192.0.2.50
   AURORA_NUT_PORT=3493
   AURORA_NUT_UPS=cyberpower
   AURORA_NUT_USER=chaldea-power
   AURORA_NUT_PASSWORD=<restricted-nut-password>
   AURORA_NUT_WAKE_CMD=shutdown.return
   ```

4. Recreate the Aurora container (`docker compose up -d`). **Wake Fleet** and
   **Graceful Power-Cycle** now appear on **System → Fleet Update**.

---

## Common Pitfalls

- **`ntfy` returns HTTP 400:** Check that `ntfy_url` includes `/<topic>` and
  has no trailing slash.
- **`ntfy` returns HTTP 401/403:** Enter only the raw access token in Settings
  (no `Bearer ` prefix).
- **UPS shows `stale` (`ERR DATA-STALE`):** Common during USB HID resets on
  `usbhid-ups`. Chaldea treats stale polls as inert and never triggers a false
  shutdown; check `MAXAGE 25` in `upsd.conf` on your NUT host if it recurs.
- **UPS shutdown fails on peers:** Run `chaldea doctor --fix` on `spark-0` to
  sync `chaldea-spark-update` and sudoers rules across every Spark.
