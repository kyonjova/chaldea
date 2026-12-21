# Uplink

The Chaldea backend: an HTTP API over HyperFlare Orbit. It runs on the Orbit
controller host as the user who owns `~/.config/flare/`. By default
(`orbit_backend = "auto"`), it runs `flare orbit ... --json` first and
automatically falls back to speaking HyperFlare's native encrypted Orbit wire
protocol (v7 with v6 fallback) directly to the agents in
`~/.config/flare/orbit.toml` when the CLI does not support `--json`
(`orbit_backend = "wire"` skips the per-query failed CLI subprocess attempt on
stock upstream; control commands `run --name --detach`, `stop`, and `attach` use
stock `flare orbit`).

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
| `chaldea init [--yes] [--tls] [--install-systemd] [--install-purge] [--install-spark-update] [--install-comfy] [--comfy-nodes all\|N1,N2] [--models-dir DIR] [--cores-dir DIR] [--notify-url URL]` | Interactive (or `--yes`) first-run setup wizard. Fresh init and in-place upgrades offer optional feature groups (OpenAI Router & Hotswap, Notifications with live test push, Quiet Hours, UPS, Flare Update, Retention) with recommended defaults and optional per-field customization. Before prompting or writing to an existing `uplink.toml`, prints a secret-redacted summary of existing non-default settings; upgrades preserve settings, secrets, unknown sections, comments, and formatting, keep mode `0600`, and write `uplink.toml.bak`; interactive `--force` requires explicit overwrite confirmation |
| `chaldea config [show \| path \| set KEY VALUE]` | Interactive TUI menu (or scriptable `show`/`set`/`path`) for editing `uplink.toml` later — including `[openai]` / `[openai.hotswap]`, `[quiet_hours]`, `[ups]`, `[flare_update]`, `[notify]` (`ntfy` URL, Bearer token, alert trigger checkboxes, and live test-alert sender), storage paths, topology, SSH, and `astrolabe` |
| `chaldea doctor [--json] [--fix] [--test-notify] [--fabric [MODE]]` | Checks config, API key/TLS/`uplink.env` permissions, `[openai]` / `[[gateway_hook]]` env vars, `[ups]`, `[quiet_hours]`, `flare`, `orbit.toml`, peer SSH reachability, ConnectX-7 RDMA links, models storage, stray `$HOME` Astrolabe Tetris HTML artifacts, tools (`orca-server`), services, and helper script parity (`--fix` / `--sync-helpers` prints a redacted summary of existing non-default config, updates `chaldea-drop-caches`, `chaldea-spark-update`, `comfy`, and sudoers locally + across peers, and migrates stray `$HOME` Tetris HTML artifacts into `[astrolabe].output_dir`; `--test-notify` sends a live test ntfy push using `[notify]` + `uplink.env`; `--fabric [MODE]` runs read-only `flare orbit discover`/`check`) |
| `chaldea update [--repo DIR] [--release] [--version TAG] [--github-repo OWNER/REPO] [--force] [--no-restart] [--allow-dirty]` | Auto-detects a local `chaldea` git checkout (`git pull --ff-only` + `cargo build --release --locked`), or falls back automatically (or via `--release`) to downloading & SHA-256-verifying the prebuilt GitHub Release binary (`linux-arm64` / `linux-x86_64`), atomically installs it, restarts `chaldea-uplink.service` if active, and prints post-update hints |
| `chaldea uninstall [--purge-config] [--yes]` | Stops Uplink, disables/removes the systemd user unit and runtime state (and optionally purges `<config-dir>`) |
| `chaldea uplink [--listen ADDR] [--flare PATH] [--cluster NAME] [--log-format text\|json] [--log-level FILTER] [--strict-config]` | Serves in the foreground until Ctrl-C with structured `tracing` logs on `stderr` (also respects `CHALDEA_LOG_FORMAT` and `RUST_LOG`; `--strict-config` rejects unknown `uplink.toml` keys instead of warning) |
| `chaldea uplink --detach ...` | Serves in the background; structured output goes to `~/.local/state/chaldea/uplink.log` |
| `chaldea uplink stop` | Stops the running server |
| `chaldea uplink status` | Shows running PID and probes local `/api/health` (exit 3 when stopped) |
| `chaldea restart` (`chaldea uplink restart`) | Restarts `chaldea-uplink.service` (auto-detected) or restarts the detached daemon and prints live status |
| `chaldea logs [-f] [-n N]` (`chaldea uplink logs`) | Tails Uplink logs from `journalctl --user -u chaldea-uplink.service` or bounded `uplink.log` |
| `chaldea openai keygen [--write-env] [--env-var VAR] [--force]` | Generates a cryptographically random `sk-chaldea-<hex>` inference key for `:7979` and optionally upserts it into mode-`0600` `<config-dir>/uplink.env` |
| `chaldea top [--url URL] [--key KEY] [--ca-cert PATH] [--theme NAME]` | Opens the interactive multi-node terminal cockpit (`--demo` previews without a server, `--once` prints one frame; `Tab`/`[`/`]` switches concurrent models) |
| `chaldea service list \| add \| rm` | Lists, registers (`docker`, `systemd`, `command`, `monitor`), or removes dynamic auxiliary GPU services |
| `chaldea key new [NAME] [--scope read\|control\|admin] [--expires-in DUR]` | Creates a scoped API key (default `admin`, optional expiry e.g. `24h`, `30d`) and prints its secret once |
| `chaldea key reset [NAME] [--scope ...] [--expires-in DUR \| --no-expiry]` | Replaces a key's secret (and optionally updates scope/expiry); refuses expired keys unless an expiry flag is supplied |
| `chaldea key scope NAME <read\|control\|admin>` | Updates an existing key's privilege scope without rotating its secret |
| `chaldea key expire NAME <--expires-in DUR \| --no-expiry>` | Updates or clears an existing key's expiry without rotating its secret |
| `chaldea key list`, `chaldea key revoke NAME` | Lists (with scope & expiry status) and removes keys |
| `chaldea tls init [--san HOST_OR_IP]...` | Generates a local CA + signed server TLS cert & `0600` key in `<config-dir>/tls/` |
| `chaldea backup [--output PATH] [--include-history]` | Creates a verified `0600` `.tar.gz` backup of config, keys, TLS, and state with SHA-256 manifest (see [../docs/operations.md](../docs/operations.md)) |
| `chaldea restore ARCHIVE [--dry-run] [--force]` | Verifies manifest integrity and restores a Chaldea backup (creating a `.bak` snapshot first) |

A running server follows `keys.toml`, so `new`, `reset`, `scope`, `expire`, and
`revoke` take effect without a restart. A secret cannot be shown again; a lost
one is replaced with `chaldea key reset`.

Uplink refuses to serve until a key exists. The default listen address is
`127.0.0.1:7575`. When listening beyond loopback, configure `[tls]` (generate a
self-signed cert with `chaldea tls init --san 192.0.2.11 --san spark-0`) or
front loopback with Caddy / Tailscale — see [examples/deploy](examples/deploy/README.md).

**Memory footprint:** `chaldea uplink` runs on a lean 2-worker Tokio pool
(~10.9–11.7 MiB `VmRSS` on a 2-node fixture; ~20–28 MiB steady-state RSS on a
4-node DGX Spark ring with a full hour of metrics history — see
[Measured Footprint](../README.md#measured-footprint)),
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
  token_env = "CHALDEA_NTFY_TOKEN"          # preferred: token lives in uplink.env (chmod 0600)
  # token = "tk_..."                         # legacy direct token (takes precedence over token_env)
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
  # output_dir = "/var/lib/chaldea/benchmarks/artifacts" # optional artifact dir (default: <state_dir>/benchmarks/artifacts)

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
  cores_dir = "/home/operator/hyperflare/flare-cores" # fast local NVMe for HF FLARE cores (avoids NFS streaming)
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

  # [[service]]                           # optional multi-node auxiliary services (or `chaldea service add [--kind tcp] [--no-quiet-hours-stop]`)
  # id = "nemotron-embed"
  # name = "Nemotron 3.5 Embed (NVFP4)"
  # kind = "http"                         # "http", "comfy", or "tcp" (TCP connect probe on tcp://host:port)
  # category = "embeddings"
  # driver = "docker"                     # "docker", "systemd", "command", or "monitor"
  # container = "nemotron-embed"
  # node = "spark-2"
  # url = "http://192.0.2.12:8010"        # use tcp://<host>:<port> when kind = "tcp"
  # warn_on_flare_overlap = true
  # stop_on_quiet_hours = true            # set false to exempt from Quiet Hours (UPS/Down Fleet/maintenance still stop it)
  # See examples/systemd/orca-server.service for an on-demand TCP systemd user service template.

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
  # core_dir = "~/hyperflare/repos/hyperflare-inference"
  # core_repo_url = "https://github.com/NVIDIA/hyperflare-inference.git"  # or your fork
  # core_branch = "main"                  # e.g. "develop"
  # build_selene = true                   # also build selene-manager sharing flare-cli/target
  # install_agent = true                  # run `flare agent install` only after all Sparks build cleanly
  # update_recipes = true                 # also sync hyperflare-recipes + uv sync + heliopause/ignition overlay
  # recipes_nodes = "all"                 # "all" (for multi-node Ignition) or "controller"
  # recipes_dir = "~/hyperflare/repos/hyperflare-recipes"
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

  - Unified `:7979` OpenAI router (`[openai]`, `[openai.hotswap]` including `wake_sleeping_groups` and `idle_unload_action`) and outbound gateway sync (`[[gateway_hook]]`): see [../docs/gateways.md](../docs/gateways.md).
  - Fleet HyperFlare updater (`[flare_update]`, including `update_diffusion_recipes` and fork/branch overrides) and post-reboot verification (`[maintenance].verify_reboot_*`): see [../docs/api.md](../docs/api.md).

- `keys.toml`, written by `chaldea key`: key names and SHA-256 digests.

Command-line options override `uplink.toml`.

## API

The complete, authoritative HTTP and SSE contract — including every route,
privilege scope (`read` / `control` / `admin`), request/response schema, and
error code — lives in **[../docs/api.md](../docs/api.md)**.

Every route except `GET /api/health` and `GET /api/ready` requires
`Authorization: Bearer KEY`. Errors return `{"error": "..."}`. Times are Unix
milliseconds and sizes are bytes.

Capability groups exposed under `/api/*`:
- **Health, Config, Settings & Fleet Lease:** `/api/health`, `/api/ready`, `/api/config`, `/api/settings`, `/api/settings/notify/test`, `/api/system/restart`, `/api/fleet/lease`, `/api/fleet/lease/break`, `/api/fleet/down`, `/api/doctor`, `/api/doctor/fabric`, `/api/tools`, `/api/tools/{orca-server,hf,astrolabe}/upgrade`, `/api/notify/test`, `/api/gateway`, `/api/gateway/sync`, `/api/gateway/idle-unload`
- **Cluster, Placements & Groups:** `/api/cluster`, `/api/cluster/placements`, `/api/cluster/purge`, `/api/groups`, `/api/groups/crash/dismiss`, `/api/groups/{name}` (`DELETE`), `/api/groups/{name}/{start,stop,sleep,wake,ping,logs}`, `/api/groups/{build-command,launch}`, `/api/switch`, `/api/operation`, `/api/operation/{stream,cancel}`
- **Metrics & Observability:** `/api/metrics`, `/api/metrics/stream`, `/api/metrics/prometheus`, `/api/self-metrics`
- **Catalog, Cores & Storage:** `/api/cores*` (`local`, `inspect-trust`, `push`, `relocate`, `remove`, `gc`), `/api/catalog/{recipes,cores,cores/inspect,inventory,ignition*}`, `/api/downloads*`, `/api/models/delete`
- **Services, Benchmarks & Fleet Ops:** `/api/services*`, `/api/comfy*`, `/api/full/*`, `/api/benchmark*`, `/api/maintenance*`, `/api/flare-update*`, `/api/quiet-hours*`, `/api/ups`, `/api/audit*`

### Starting, stopping, switching

The control `POST` routes answer at once with `202` and
`{"operation": {...}}`; the work continues in the background and
`GET /api/operation` follows it. One operation runs at a time: a request
during another gets `409` with the running operation.

An operation has a `state` (`running`, `succeeded`, `failed`, `cancelled`), a
`phase` (`draining`, `stopping`, `stopping_comfy`, `stopping_service`,
`preparing`, `starting`, `loading`, `starting_comfy`, `starting_service`, then
`serving`, `ready`, `purged`, `removed`, or `stopped`), the `launch` a start
created, an `error` when it failed, and a `log` with the output of every command
it ran. A start has succeeded when rank zero of the new launch answers its
metrics. When a launch exits before that, the operation fails and its log ends
with the launch's own output. Nothing is restarted or rolled back.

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
`memory_free` are its RAM (`memory_kind` is `unified`). Before a GPU sample is
observed (including reachable nodes with `gpus: []`), `memory_kind` is
`unknown`; explicit Helios level-1 sleep is refused until discrete memory is
verified.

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
