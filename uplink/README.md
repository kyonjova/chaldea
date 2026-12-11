# Uplink

The Chaldea backend: an HTTP API over HyperFlare Orbit. It runs on the Orbit
controller host as the user who owns `~/.config/flare/`. By default
(`orbit_backend = "auto"`), it uses `flare orbit ... --json` and
`flare orbit metrics --watch` when available (fork branch `sparks-integration`)
and automatically falls back to speaking the native encrypted Orbit wire
protocol (v7 with v6 fallback) directly to the agents in
`~/.config/flare/orbit.toml` so stock upstream HyperFlare works out of the box
(control commands `run --name --detach`, `stop`, and `attach` use stock
`flare orbit`).

It reads the cluster's state and metrics, starts, stops and switches saved
groups, and streams a launch's log. Remaining work is in
[../TODO.md](../TODO.md).

## Build and run

```sh
cargo build --release --manifest-path uplink/Cargo.toml
install -Dm755 uplink/target/release/chaldea ~/.local/bin/chaldea
chaldea init                                       # writes uplink.toml, API key, optional TLS & systemd
chaldea doctor                                     # verifies Flare, Orbit, SSH, RDMA, TLS, storage
chaldea uplink --detach
```

| Command | What it does |
|---|---|
| `chaldea init [--yes] [--tls] [--install-systemd] [--install-purge] [--install-spark-update] [--install-comfy] [--comfy-nodes all\|N1,N2] [--models-dir DIR] [--cores-dir DIR] [--notify-url URL]` | Interactive (or `--yes`) first-run setup wizard — when `uplink.toml` already exists, automatically offers an in-place upgrade that preserves all settings, secrets, unknown sections, and mode `0600` while adding newly introduced optional sections (writes `uplink.toml.bak` first with original comments/formatting before re-rendering normalized TOML; use `--force` to regenerate from scratch) |
| `chaldea config [show \| path \| set KEY VALUE]` | Interactive TUI menu (or scriptable `show`/`set`/`path`) for editing `uplink.toml` later — including `[notify]` (`ntfy` URL, Bearer token, alert trigger checkboxes, and live test-alert sender), storage paths, topology, SSH, and `astrolabe` |
| `chaldea doctor [--json] [--fix]` | Checks config, API key/TLS permissions, `flare`, `orbit.toml`, peer SSH reachability, ConnectX-7 RDMA links, models storage, tools, services, and helper script parity (`--fix` / `--sync-helpers` updates `chaldea-drop-caches`, `chaldea-spark-update`, `comfy`, and sudoers locally + across peers) |
| `chaldea update [--repo DIR] [--force] [--no-restart] [--allow-dirty]` | Auto-detects the `chaldea` git checkout, runs `git pull --ff-only`, builds the release binary, atomically installs it, restarts `chaldea-uplink.service` if active, prints `chaldea --version` + `uplink status`, and reminds you to run `chaldea init` / `chaldea doctor` |
| `chaldea uninstall [--purge-config] [--yes]` | Stops Uplink, disables/removes the systemd user unit and runtime state (and optionally purges `<config-dir>`) |
| `chaldea uplink [--listen ADDR] [--flare PATH] [--cluster NAME] [--log-format text\|json] [--log-level FILTER] [--strict-config]` | Serves in the foreground until Ctrl-C with structured `tracing` logs on `stderr` (also respects `CHALDEA_LOG_FORMAT` and `RUST_LOG`; `--strict-config` rejects unknown `uplink.toml` keys instead of warning) |
| `chaldea uplink --detach ...` | Serves in the background; structured output goes to `~/.local/state/chaldea/uplink.log` |
| `chaldea uplink stop` | Stops the running server |
| `chaldea uplink status` | Shows running PID and probes local `/api/health` (exit 3 when stopped) |
| `chaldea top [--url URL] [--key KEY] [--ca-cert PATH] [--theme NAME]` | Opens the interactive multi-node terminal cockpit (`--demo` previews without a server, `--once` prints one frame; `Tab`/`[`/`]` switches concurrent models) |
| `chaldea service list \| add \| rm` | Lists, registers (`docker`, `systemd`, `command`, `monitor`), or removes dynamic auxiliary GPU services |
| `chaldea key new [NAME] [--scope read\|control\|admin] [--expires-in DUR]` | Creates a scoped API key (default `admin`, optional expiry e.g. `24h`, `30d`) and prints its secret once |
| `chaldea key reset [NAME] [--scope ...] [--expires-in DUR \| --no-expiry]` | Replaces a key's secret (and optionally updates scope/expiry); refuses expired keys unless an expiry flag is supplied |
| `chaldea key scope NAME <read\|control\|admin>` | Updates an existing key's privilege scope without rotating its secret |
| `chaldea key expire NAME <--expires-in DUR \| --no-expiry>` | Updates or clears an existing key's expiry without rotating its secret |
| `chaldea key list`, `chaldea key revoke NAME` | Lists (with scope & expiry status) and removes keys |
| `chaldea tls init [--san HOST_OR_IP]...` | Generates a local CA + signed server TLS cert & `0600` key in `<config-dir>/tls/` |

A running server follows `keys.toml`, so `new`, `reset`, `scope`, `expire`, and
`revoke` take effect without a restart. A secret cannot be shown again; a lost
one is replaced with `chaldea key reset`.

Uplink refuses to serve until a key exists. The default listen address is
`127.0.0.1:7575`. When listening beyond loopback, configure `[tls]` (generate a
self-signed cert with `chaldea tls init --san 192.0.2.11 --san spark-0`) or
front loopback with Caddy / Tailscale — see [examples/deploy](examples/deploy/README.md).

**Memory footprint:** `chaldea uplink` runs on a lean 2-worker Tokio pool
(~13–17 MiB `VmRSS` on a 2-node fixture; ~20–28 MiB steady-state RSS on a
4-node DGX Spark ring with a full hour of metrics history — see
[Measured Footprint](../README.md#measured-footprint-x86_64-linux-release-build-fake_flare_state-2-node-fixture)),
avoiding any meaningful impact on Spark unified memory / KV cache.

## Configuration

`~/.config/chaldea/` (or `--config-dir DIR`):

- `uplink.toml`, optional, every field optional:

  ```toml
  flare = "/home/operator/.local/bin/flare"   # default: flare on PATH
  cluster = "sparks"                      # default: Orbit's own default
  orbit_backend = "auto"                  # "auto" (CLI then native wire fallback), "cli", or "wire"
  # orbit_config = "/home/operator/.config/flare/orbit.toml"
  # orbit_key = "/home/operator/.config/flare/orbit/controller.key"
  # orbit_protocol_version = 7            # omit to auto-negotiate [7, 6]
  listen = "0.0.0.0:7575"                 # default: 127.0.0.1:7575
  public_host = "192.0.2.11"              # host shown in model URLs
  flare_metrics_url = "http://127.0.0.1:7777" # optional override for direct /v1/models & /metrics scraping
  pre_start = ["/home/operator/.local/bin/chaldea-purge-all"]   # run before every start
  pre_start_timeout_seconds = 120
  start_timeout_seconds = 1800            # how long a launch may take to serve

  [topology]                              # physical CX-7 fabric topology for multi-node placement
  kind = "ring"                           # "ring", "chain", or "switched"
  nodes = ["spark-0", "spark-1", "spark-2", "spark-3"]
  shared_models_mount = "/mnt/models"     # shared cold storage; stages to local NVMe by default (opt-in read_in_place=true prefixes <rank0>:)

  [ssh]                                   # optional peer-node ControlMaster telemetry
  enabled = true
  user = "operator"                            # optional default SSH username
  interval_seconds = 2

  [ssh.nodes]                             # optional node-name -> ~/.ssh/config alias map
  spark-1 = "spark-1-fabric"
  spark-2 = "spark-2-fabric"
  spark-3 = "spark-3-fabric"

  [notify]                                # optional ntfy alerts on failures, OOM crashes, downloads, maintenance, thermals, node health
  ntfy_url = "http://192.0.2.10:8080/chaldea"
  # token = "tk_..."
  on_start_failure = true
  on_unexpected_exit = true
  on_download_complete = true
  on_maintenance_ready = true
  on_thermal_throttle = true
  on_node_unreachable = true
  node_unreachable_after_seconds = 30
  on_low_memory = true
  low_memory_gib = 6
  on_quiet_hours = true
  on_ups = true

  [astrolabe]                             # optional astrolabe smoke/benchmark runner
  program = "/home/operator/.local/bin/astrolabe"
  timeout_seconds = 1800

  [comfy]                                 # optional ComfyUI management on the controller node
  url = "http://127.0.0.1:7676"
  # public_url = "http://192.0.2.11:7676"
  start = ["/home/operator/.local/bin/comfy", "start"]
  stop = ["/home/operator/.local/bin/comfy", "stop"]
  log = "/srv/comfyui/comfyui.log"
  pid_file = "/srv/comfyui/comfyui.pid"
  default_group = "glm53f"

  [tls]                                   # optional native HTTPS (see `chaldea tls init`)
  cert = "/home/operator/.config/chaldea/tls/cert.pem"
  key = "/home/operator/.config/chaldea/tls/key.pem"

  [maintenance]                           # optional overrides for `POST /api/maintenance/*`
  upgrade_cmd = ["sudo", "-n", "/usr/local/bin/chaldea-spark-update", "upgrade"]
  reboot_cmd = ["sudo", "-n", "/usr/local/bin/chaldea-spark-update", "reboot"]
  shutdown_cmd = ["sudo", "-n", "/usr/local/bin/chaldea-spark-update", "shutdown"]
  timeout_seconds = 1800

  # [[tools]]                             # optional: expand, override, or hide (`enabled = false`) `GET /api/tools`
  # name = "corona"
  # enabled = false

  [catalog]                               # Ignition source checkpoints vs local NVMe FLARE cores
  models_dir = "/mnt/models"              # shared NFS/NAS storage for Ignition source checkpoints
  cores_dir = "/home/operator/flare-cores" # fast local NVMe for HF FLARE cores (avoids NFS streaming)
  hf_program = "hf"
  cache_ttl_seconds = 1800

  [[catalog.recipes]]
  name = "main"
  repo = "local-inference-lab/hyperflare-recipes"
  branch = "main"

  # [[catalog.recipes]]                   # add any community or personal fork
  # name = "jmni"
  # repo = "JMNI-Labs/hyperflare-recipes"
  # branch = "main"

  [[catalog.cores]]                       # published FLARE core HF orgs / repos (`GET /api/catalog/cores`)
  name = "local-inference-lab"
  org = "local-inference-lab"

  [[catalog.cores]]
  name = "jmni-labs"
  org = "JMNI-Labs"

  # [[service]]                           # optional multi-node auxiliary GPU services (or `chaldea service add`)
  # id = "nemotron-embed"
  # name = "Nemotron 3.5 Embed (NVFP4)"
  # kind = "http"                         # "http" or "comfy"
  # category = "embeddings"
  # driver = "docker"                     # "docker", "systemd", "command", or "monitor"
  # container = "nemotron-embed"
  # node = "spark-2"
  # url = "http://192.0.2.12:8010"
  # warn_on_flare_overlap = true

  # [quiet_hours]                         # optional default schedule (editable live in Aurora -> System -> Quiet Hours)
  # enabled = false
  # days = ["mon", "tue", "wed", "thu", "fri", "sat", "sun"]
  # start_time = "02:00"                  # 24-hour host local time (supports overnight e.g. 23:00 -> 07:00)
  # end_time = "08:00"
  # stop_services = true                  # also stop ComfyUI & controllable auxiliary services
  # purge_caches = false                  # drop OS page caches after unload (requires pre_start)
  # drain_timeout_seconds = 120           # graceful drain window before deferring (or forcing)
  # force_after_drain = false             # false = defer & retry in 5m while active inference runs
  # resume_mode = "none"                  # "none" | "last_running" | "saved_groups"
  # resume_groups = []                    # saved group name(s) when resume_mode = "saved_groups"
  # resume_services = false               # also restart services stopped at unload time

  # [ups]                                 # optional read-only NUT upsd monitor (no credentials needed in uplink.toml)
  # enabled = false
  # host = "192.0.2.50"                   # NUT netserver IP (e.g. Raspberry Pi)
  # port = 3493
  # ups_name = "cyberpower"
  # poll_interval_seconds = 5
  # debounce_seconds = 10                 # ignore brief power flickers & ERR DATA-STALE blips
  # unload_on_battery = true              # immediately unload models & controllable services on OB
  # shutdown_after_seconds = 300          # 5 min on battery -> shutdown peers then controller (0 = disable timer; LB/FSD/low_battery_pct still trigger)
  # low_battery_pct = 20                  # early shutdown if battery drops to <= 20% (or LB flag)
  # on_restore = "stay_idle"              # "stay_idle" (default) | "resume_last"
  # restore_settle_seconds = 60           # stable OL wait before resume_last restarts unloaded groups

  # [flare_update]                        # optional fleet-wide HyperFlare updater (editable live in Aurora -> System -> Maintenance)
  # enabled = true
  # core_dir = "~/data/projects/hyperflare-inference"
  # core_repo_url = "https://github.com/NVIDIA/hyperflare-inference.git"  # or your fork
  # core_branch = "main"                  # e.g. "develop"
  # build_selene = true                   # also build selene-manager sharing flare-cli/target
  # install_agent = true                  # run `flare agent install` only after all Sparks build cleanly
  # update_recipes = true                 # also sync hyperflare-recipes + uv sync + heliopause/ignition overlay
  # recipes_nodes = "all"                 # "all" (for multi-node Ignition) or "controller"
  # recipes_dir = "~/data/projects/hyperflare-recipes"
  # recipes_repo_url = "https://github.com/local-inference-lab/hyperflare-recipes.git"
  # recipes_branch = "main"
  # build_timeout_seconds = 1800

  # [retention]                           # optional disk caps for audit, benchmarks, and --detach logs
  # audit_max_bytes = 5242880             # 5 MiB per file (rotates to .1..N)
  # audit_keep_files = 3
  # audit_retention_days = 90             # 0 = size/count only
  # benchmark_keep_files = 50
  # benchmark_retention_days = 90
  # log_max_bytes = 10485760              # 10 MiB (--detach only; systemd uses journald)
  # log_keep_files = 3
  ```

- `keys.toml`, written by `chaldea key`: key names and SHA-256 digests.

Command-line options override `uplink.toml`.

## API

Full request/response payloads and SSE event formats are documented in
[../docs/api.md](../docs/api.md). Every route but health needs
`Authorization: Bearer KEY`. Errors are `{"error": "..."}`. Times are Unix
milliseconds, sizes are bytes.

| Route | Returns |
|---|---|
| `GET /api/health` | Uplink's version, the `flare` version, and the state of the metrics stream |
| `GET /api/cluster` | Per node: reachable, memory total and free, mean GPU utilization, hottest GPU, free disk of the core cache, local + SSH host/NVML extras (including ConnectX-7 RDMA link state & speed), and each GPU with the group holding it |
| `GET /api/cluster/placements?tp=N` | Computes all physically valid free node placements for `tp` ranks under `[topology]` (`ring`, `chain`, `switched`), returning the required RoCE flag (`--roce-ring` / `--roce-chain` / direct) and next free serving port |
| `POST /api/cluster/purge` | Runs the configured `pre_start` cache purge command on demand across cluster nodes (202 operation, live SSE logs, audited) |
| `GET /api/cores` | Per node: cached model cores, total cache bytes, and free disk space (`flare orbit cores --json`) |
| `GET /api/cores/local?node=NAME` | Lists cached prepared FLARE models via `flare models list --json --offline` (controller or named peer over SSH) |
| `POST /api/cores/push` | Stages a HF FLARE core (`ORG/REPO`) or cold-storage core (`/mnt/models/.../model.safetensors`) directly into target Sparks' local NVMe caches over CX-7 via `flare orbit push --to N1,N2` (202 job, live SSE on `/api/downloads/stream`) |
| `POST /api/cores/remove` | Safely removes a cached FLARE model version via `flare models remove MODEL@VERSION [--clear-default]` (`confirm: true` required; supports controller or peer `nodes`) |
| `POST /api/cores/gc` | Runs `flare models gc [--prune] [--downloads] --json` on the controller or named peer `nodes` to reclaim unused core cache storage |
| `GET /api/groups` | Saved groups with state, served model name, URL, and the running launch with its ranks and whether rank zero serves; retained runs that exited; unreachable nodes |
| `GET /api/metrics?window=SECONDS&group=NAME` | The live view plus columns of history (default 600 s, at most 3600 s) for groups and nodes |
| `GET /api/metrics/stream` | Server-sent `sample` events, one per second, with the live view |
| `GET /api/self-metrics[?format=prometheus\|json]` | Auth-gated (`read` scope) Uplink operational self-metrics in Prometheus `0.0.4` text format (default) or JSON |
| `POST /api/groups/NAME/start` | Starts a saved group. 409 with `holders` when other groups hold its nodes |
| `POST /api/groups/NAME/stop` | Stops a running group. Accepts `{"drain": true, "drain_timeout_seconds": 120}` to wait in phase `"draining"` until requests finish, or `{"force": true}` to stop immediately |
| `POST /api/groups/build-command` | Validates a structured `OrbitRunSpec` and returns the exact allowlisted `flare orbit run` command/args (supporting dynamic `--nodes`, `--name`, `--persistent`, Engram/MTP/KV-codec flags, CX-7 RDMA link-down warnings, and `--dry-run`) without editing `orbit.toml` |
| `POST /api/groups/launch` | Runs a structured `flare orbit run` — returns `200` placement output when `dry_run: true`, or `202` async operation (respecting node-scoped `holders`, `--persistent` lets Flare itself save to `orbit.toml`) |
| `DELETE /api/groups/NAME` | Removes a stopped saved group via `flare orbit rm NAME` (refuses running groups with `409`; never edits `orbit.toml` directly) |
| `POST /api/groups/NAME/ping` | Live end-to-end OpenAI inference ping (`GET /v1/models` + `POST /v1/chat/completions` with `max_tokens: 1`) returning HTTP status, model ID, latency (`ms`), and reply snippet |
| `POST /api/switch` | Body `{"to": "NAME"}`, optionally `"drain": true` / `"drain_timeout_seconds"` or `"force": true`: stops the groups holding NAME's nodes, then starts it |
| `GET /api/audit?limit=100&category=...&event=...` | Recent operator actions from `audit.jsonl`, newest first (up to 500 entries), filterable by `category` (`auth`, `control`, `schedule`, `gateway`, `maintenance`, `downloads`, `benchmarks`, `cores`, `services`, `notify`) and `event` |
| `GET /api/audit/stream?category=...` | Server-sent `entry` events streaming operator actions in real time |
| `GET /api/config` | Active Uplink configuration with `schema_version`, forward-compatibility `warnings`, and all secrets redacted (`notify.token` -> `has_token`, TLS private key omitted) |
| `GET /api/doctor?ssh=1` | Preflight diagnostic report over HTTP (same checks as `chaldea doctor`) |
| `POST /api/notify/test` | Sends a test `ntfy` alert using `[notify]` (`404` when unconfigured; audited under `notify`) |
| `GET /api/operation` | The operation in progress or the last one, with its phase, result and log |
| `GET /api/operation/stream` | Server-sent `state` and `line` events for live operation phases and command logs |
| `POST /api/operation/cancel` | Cancels the operation currently in progress (409 when idle) |
| `GET /api/benchmark` | Whether `astrolabe` is available, the active/last benchmark run (JSON report + Discord card), and recent history |
| `GET /api/benchmark/stream` | Server-sent `state` and `line` events for live `astrolabe` benchmark logs and completion |
| `POST /api/benchmark` | Body `{"group":"NAME","profile":"quick","suites":["smoke"],"thinking":"auto64"}` (all optional; `group` required only when 2+ groups serve concurrently): runs `astrolabe` against the target serving group |
| `POST /api/benchmark/cancel` | Cancels the running benchmark |
| `GET /api/tools?check_updates=1` | Companion tool diagnostics (`flare`, `astrolabe`, `hf`, `corona`, plus custom `[[tools]]`), with optional cached upstream update checks |
| `GET /api/maintenance` | Current/last Spark OS & firmware update job (`upgrading_peers`, `upgrading_controller`, `awaiting_reboot`, `rebooting_*`, `succeeded`) |
| `POST /api/maintenance/update` | Runs non-rebooting `apt` + `fwupdmgr` upgrades on peer Sparks (`3, 2, 1`) in parallel then controller (`0`), pausing in `awaiting_reboot` |
| `POST /api/maintenance/reboot` | Reboots the fleet or selected `nodes` (`admin` scope), either after an upgrade (`awaiting_reboot`) or standalone (peers first, controller last) |
| `POST /api/maintenance/shutdown` | Cleanly powers off the fleet or selected `nodes` (`admin` scope), either after an upgrade (`awaiting_reboot`) or standalone (peers first, controller last) |
| `POST /api/maintenance/dismiss`, `cancel` | Dismisses the reboot prompt without rebooting, or cancels an active upgrade |
| `GET /api/maintenance/stream` | Server-sent `state` and per-node `line` events for live multi-pane update logs |
| `GET /api/quiet-hours`, `POST /api/quiet-hours` | Read (`read`) or update (`admin`) the Scheduled Quiet Hours off-hours unload & optional auto-resume schedule (`state_dir/quiet-hours.json`; runtime unload only, never deletes disk weights/cores) |
| `POST /api/quiet-hours/snooze`, `POST /api/quiet-hours/run-now` | Skip/clear the next quiet window or trigger an immediate runtime unload pass (`control` scope) |
| `GET /api/ups` | Live read-only NUT UPS status, battery/load telemetry, and automatic on-battery unload/shutdown countdown (`read` scope) |
| `GET /api/catalog/recipes?refresh=1` | Statically parsed Ignition recipes from `main` + configured forks (`main`/`fork_new`/`fork_override` badges), local `/mnt/models` revision/`CONFIG_SHA256` status, disk free space, and formatted `hf download` commands |
| `GET /api/catalog/cores?refresh=1` | Published `*-FLARE` core repos from configured HF orgs/repos (`local-inference-lab`, `JMNI-Labs`, etc.) with hardware branch detection (`gb10`, `gb202`, `gb300`, `-tpN`), `cached_on_nodes` badges, and automatic cluster compatibility matching |
| `GET /api/catalog/cores/inspect?url=...` | Dynamically inspects any pasted Hugging Face FLARE core URL or `owner/repo[@rev]` and returns a pre-download confirmation report: supported hardware branches, `cached_on_nodes`, sizes, disk free-space check (`cores_dir`), Engram files, README-extracted recommended `gb10` run flags, suggested free cluster nodes (`tp_size`), and `flare download` / `hf download` commands |
| `GET /api/catalog/inventory` | Unified storage & model inventory across cold storage (`models_dir`), controller `cores_dir`, per-Spark hot NVMe Orbit caches (`nodes[]`), and a cross-node `by_core` matrix |
| `GET /api/downloads`, `POST /api/downloads`, `POST /api/downloads/cancel`, `GET /api/downloads/stream` | Allowlisted `hf download` (`mode: "hf"` -> `models_dir` or `cores_dir`), `flare download` (`mode: "flare"`), or `flare orbit push` (`mode: "flare"` + `nodes: [...]`) runner with disk-space precheck, live SSE progress, `.chaldea-source.json` revision tracking, and cancellation |
| `POST /api/models/delete` | Safely deletes a model directory inside `catalog.models_dir` (default) or `catalog.cores_dir` (`{"dir_name":"...","target":"models"|"cores","confirm":true}`), rejecting traversal/symlinks/in-use models |
| `GET /api/comfy` | ComfyUI state (`stopped`/`starting`/`ready`), version, memory, running/pending queue counts (404 when `[comfy]` is absent) |
| `POST /api/comfy/start`, `POST /api/comfy/stop` | Start or stop ComfyUI via the configured `comfy` script (`{"force": true}` needed while jobs run/queue) |
| `GET /api/comfy/logs` | Server-sent `line` events tailing `[comfy].log` |
| `GET /api/services?refresh=1`, `GET /api/services/ID` | Multi-node auxiliary GPU service registry (`[[service]]` + `services.json`, legacy `[comfy]` included automatically) with live HTTP/ComfyUI status, latency, busy queue counts, and loaded model IDs |
| `POST /api/services`, `DELETE /api/services/ID` | Dynamically register or deregister auxiliary services (`docker`, `systemd`, or `monitor` drivers over HTTP; `command` driver via `uplink.toml` or `chaldea service add`) |
| `POST /api/services/ID/start`, `POST /api/services/ID/stop` | Start or stop any registered service locally or over SSH on its Spark `node` (busy-aware stop refusal on ComfyUI services unless `{"force": true}`) |
| `GET /api/services/ID/logs` | Server-sent `line` events streaming `docker logs -f`, `journalctl -f`, or log file `tail -F` (locally or over SSH) |
| `POST /api/full/start`, `POST /api/full/stop`, `POST /api/full/restart` | Combined Flare + ComfyUI lifecycle operations (Flare starts first; ComfyUI stops first; busy checks cover both) |
| `GET /api/groups/NAME/logs?launch=ID` | Server-sent `line` events with one launch's output (the running launch by default), then `end` |

### Starting, stopping, switching

The three `POST` routes answer at once with `202` and
`{"operation": {...}}`; the work continues in the background and
`GET /api/operation` follows it. One operation runs at a time: a request
during another gets `409` with the running operation.

An operation has a `state` (`running`, `succeeded`, `failed`), a `phase`
(`stopping`, `preparing`, `starting`, `loading`, then `serving` or
`stopped`), the `launch` a start created, an `error` when it failed, and a
`log` with the output of every command it ran. A start has succeeded when
rank zero of the new launch answers its metrics. When a launch exits before
that, the operation fails and its log ends with the launch's own output.
Nothing is restarted or rolled back.

A request is refused with `409` and an explanation instead of being started
when the group is already in the requested state, when a plain start would
need another group stopped (`holders` lists them; use switch), or when a
group that would be stopped is busy: `busy` then gives the group and its
`active` and `pending` request counts, and repeating the request with
`"force": true` stops it anyway. `GET /api/groups` shows the same counts for
the running launch, so a client can ask the operator before it sends the
request.

`pre_start` in `uplink.toml` names a command to run before every start, after
the previous group stopped. It receives the group in `CHALDEA_GROUP` and its
nodes in `CHALDEA_NODES`; its output goes to the operation's log and its
failure does not stop the start. [examples/purge](examples/purge) uses it to
drop the file cache on every node.

Starts, stops and switches are appended to
`~/.local/state/chaldea/audit.jsonl` with the name of the key that asked.

On a GB10 the GPU shares host memory, so a node's `memory_total` and
`memory_free` are its RAM (`memory_kind` is `unified`).

Group rates (`prefill_tps`, `generation_tps`, `acceptance`, `depth`) are
measured over the last two seconds, as the Flare terminal dashboard does.
`peaks` holds the highest prefill and generation rates of the running launch
since Uplink first saw it.

## Development without a cluster

`tests/fake-flare` replays the recorded output in `tests/fixtures/`, or, with
`FAKE_FLARE_STATE=DIR` in the environment, acts as a small cluster whose
groups can be started and stopped:

```sh
cargo test --manifest-path uplink/Cargo.toml
chaldea --config-dir /tmp/chaldea key new
FAKE_FLARE_PERIOD=1 chaldea --config-dir /tmp/chaldea uplink --flare "$PWD/uplink/tests/fake-flare"
```
