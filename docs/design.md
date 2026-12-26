# Chaldea: design notes

Chaldea is an operator console for a Flare (HyperFlare) cluster: see what the
nodes and the running model are doing, and switch which saved model group is
serving, without typing `flare orbit` commands. Both Uplink and Aurora are
implemented; see [TODO.md](../TODO.md) for current status and
[docs/api.md](api.md) for the full HTTP/SSE API surface.

## Parts

| Part | Directory | What it is |
|---|---|---|
| Uplink | `uplink/` | Backend. The `chaldea` binary on the Orbit controller host: it wraps the `flare orbit` CLI and serves an HTTP API |
| Aurora | `aurora/` | Frontend. A Docker image with the dashboard, node and GPU information, and model start and stop |

## The cluster it is built against

Originally prototyped against two DGX Sparks (GB10, unified memory) and now
deployed and verified on 4-Spark GB10 rings (`spark-0`..`spark-3`, `spark-0` as
Orbit controller, cluster name `sparks`) supporting single-group TP4 as well as
concurrent multi-group topologies (`TP2+TP2`, `TP3+TP1`, `4×TP1`). The
development machine is a separate x86 box that cannot reach the Sparks: Uplink
is tested against recorded captures and `tests/fake-flare`, then built and run
on `spark-0` by the operator.

## Uplink

1. **Uplink drives `flare orbit` CLI and includes a read-only native Orbit wire
   fallback (`orbit.rs`).** Uplink runs:
   - `flare orbit ls --json`, `status --json`, `cores --json` for state (or
     falls back automatically to encrypted Orbit v7/v6 read queries via
     `orbit_backend = "auto" | "cli" | "wire"` against stock upstream
     HyperFlare);
   - one long-lived `flare orbit metrics --watch` child (or persistent Orbit
     wire poller) for live GPU readings and each group's serving metrics;
   - `flare orbit run --name NAME --detach`, allowlisted `POST /api/groups/launch`
     commands, and `flare orbit stop NAME` for control;
   - a `flare orbit attach NAME` child for the rank log stream, whose lines
     carry a `[rank N host]` prefix.
2. **Stock upstream HyperFlare support via native Orbit wire fallback.**
   By default (`orbit_backend = "auto"`), Uplink attempts `flare orbit ... --json`
   first and automatically falls back to HyperFlare's native encrypted Orbit wire
   protocol (v7 with v6 fallback) when the CLI does not support `--json`
   (`orbit_backend = "wire"` skips the per-query failed CLI subprocess attempt
   on stock upstream). No custom HyperFlare fork or upstream `--json` patch is
   required.
3. **It runs as the operator's user on the controller host.** Saved group
   definitions and the controller key live in `~/.config/flare/`. Uplink never
   edits `orbit.toml` directly (`--persistent` and `flare orbit rm` delegate
   ownership to Flare); the optional native wire backend reads `orbit.toml` and
   `controller.key` strictly in-memory for read-only status/metrics queries.
4. **Command structure follows `flare` and `flare orbit`.** The binary is
   `chaldea`, with `uplink` (foreground, `--detach`, `stop`, `status`,
   `restart`, `logs`), top-level `restart`, `logs`, `openai` (`keygen`), `top`,
   `init`, `config`, `doctor`, `tls`, `key`, `service`, `backup`, `restore`,
   `update`, and `uninstall`. `uplink/examples/systemd/chaldea-uplink.service`
   provides an optional systemd user unit. The default port is 7575, bound to
   loopback unless configured otherwise.
5. **Authentication is a scoped API key.** `chaldea key new NAME [--scope read|control|admin] [--expires-in DUR]`
   prints the secret once and stores its SHA-256 digest, scope (`read < control < admin`),
   and optional expiry in `~/.config/chaldea/keys.toml`; `key reset`, `key scope`,
   `key expire`, and `key revoke` take effect in a running server without restart.
   Uplink refuses to start without a key. No username or password on Uplink.
   Configuration lives beside it in `uplink.toml`: operators can edit it directly
   (or via `chaldea init` / `chaldea config`), and Admin-scoped
   `GET`/`POST /api/settings` exposes a validated whitelist of non-executable
   keys (including webhook `[[gateway_hook]]` entries and `[astrolabe]`
   `output_dir`/`timeout_seconds`) with comment-preserving atomic `0600` writes
   and safe `POST /api/system/restart` apply/reconnect while keeping executable
   paths, `kind = "command"` hooks, and env-var selectors config-file-only.
6. **A "model" is an Orbit group.** Uplink starts, stops, sleeps, and wakes saved
   definitions by name, persists observed `group -> (model_id, ModelMetadata, core)`
   provenance in `state/group-models.json` (mode `0600`), previews single-host
   deployments offline via `POST /api/groups/plan` (`flare plan --offline --json`),
   and `POST /api/groups/launch` builds allowlisted `flare orbit run` commands
   (with structured fields including repeatable `core_parameters` ->
   `--core-parameter NAME=VALUE`, `allow_origins` -> `--allow-origin <origin>`,
   Helios sleep/wake flags, and `--audio-voices-dir`, strict token/flag
   validation, banned `--dangerously-*` flags, `--` option termination, and
   `--persistent` so Flare itself owns `orbit.toml`). Multi-host Ignition
   builds stage ephemeral `0600` `--checkpoint-token-file` tokens over SSH
   `stdin` for HyperFlare `v0.7.10+` Protocol 7 rendezvous authentication and
   clean them up on finish or cancel.
7. **Starting never stops anything implicitly.** `start` refuses when another
   group holds the nodes and says which one. `switch` is the explicit
   operation: stop the holders, start the target, wait until rank zero
   serves. A failed start is reported with the launch's output; **nothing is
   restarted automatically**, neither the previous group after a failed
   switch nor a group that crashes.
   - One operation at a time, carried by a background task; clients read its
     progress from `GET /api/operation`.
   - **Stopping a busy group drains or needs `force`.** Uplink knows the running
     launch's requests in progress and queued from its metrics. `stop` and
     `switch` are refused with those counts while they are not zero unless the
     request passes `"drain": true` (waiting up to `"drain_timeout_seconds"` in
     phase `"draining"` before stopping) or `"force": true`. Aurora turns the
     refusal into its drain/force confirmation modal.
   - **A configured command runs before every start** (`pre_start`), after
     the previous group stopped. It is the operator's hook for preparing the
     nodes, such as dropping the file cache; clients cannot set or change it.
8. **Metrics history is one hour at one sample per second, in memory.** Lost
   on restart; no database. Beside it Uplink keeps the highest prefill and
   generation rates of the running launch since it first saw that launch, plus
   live Prometheus `/metrics` enrichment from rank zero (step latency, per-depth
   MTP, CUDA graphs, prefix cache, Engram/KV-codec, v0.7.5 KV-page and
   `process_*` gauges, and v0.7.7 request latency histograms, token sizes,
   prefix-cache token hit rates, parked requests, and admission rejections).
9. **Memory is reported per node from the GPU readings.** A GB10 shares
   memory between CPU and GPU, and Orbit reports the host's total and
   available memory as the GPU's, so those two numbers are the node's RAM
   usage (`memory_kind` is `unified`, `device`, or `unknown` until a GPU sample
   establishes it; HyperFlare `v0.7.9+` supports multi-host
   `Execution.async_transfers` tiered-MoE and pure-diffusion GPU sleep/wake,
   while Helios sleep guards fail closed on explicit level 1 when `unified` or
   `unknown`). KV cache use comes from the group's page counters
   (`total_pages`, `free_pages`, `cached_pages`, `page_tokens`).
10. **The served URL is overridable.** Orbit reports the URL with the node's
    name as recorded in the orbit file (`http://spark-0:7777`). Uplink
    takes an optional public host to show instead.
11. **Rust, axum, tokio.** Same toolchain as Flare. Uplink recomputes the
    rates of the Flare terminal dashboard from successive samples (change
    over the last two seconds, as `flare_helios::server::view::History`
    does) instead of depending on the Flare crates.
12. **A launch is "serving" when rank zero's metrics document is present.**
    The agent reads it from the serving process, so it appears once the HTTP
    server answers; no log parsing is involved.

### Core API (v1 subset)

All routes require the API key as a bearer token except `GET /api/health` and
`GET /api/ready`. The table below captures the original core v1 routes; for the
complete route specification (settings, safe restart, sleep/wake, cores,
catalog, Ignition, services, maintenance, Quiet Hours, UPS, benchmarks &
artifacts, gateway hooks, and the dedicated `:7979` OpenAI router with stateful
`/v1/responses`, multi-model TTS voices, `/v1/videos`, hotswap, and optional
`wake_sleeping_groups`), see [docs/api.md](api.md) and
[docs/gateways.md](gateways.md).

| Method and path | Purpose | State |
|---|---|---|
| `GET /api/health` | Uplink's version, `instance_id`, `flare` version, and honest `ok` / `degraded` status | done |
| `GET /api/ready` | Readiness probe (`200 OK` when healthy, `503` when degraded; includes `instance_id`) | done |
| `GET /api/cluster` | Nodes: reachable, memory total and free, disk free, GPUs, the group holding each GPU | done |
| `GET /api/groups` | Saved groups: state, served model name, URL, running launch; retained runs with exit status | done |
| `GET /api/metrics` | Live view and up to an hour of history for groups and nodes | done |
| `GET /api/metrics/stream` | Server-sent events, one sample per second | done |
| `POST /api/groups/{name}/start` | Start a saved group; 409 naming the holder when the GPUs are held | done |
| `POST /api/groups/{name}/stop` | Stop a running group (with busy refusal, graceful drain, or `force`) | done |
| `POST /api/switch` | `{to}`: stop the holder, start `to`, report progress | done |
| `GET /api/groups/{name}/logs` | Server-sent events from an `attach` child, by launch identifier | done |
| `GET /api/operation` | The operation in progress or the last one, with phase, result and log | done |

### What the control commands do (captured 2026-11-19)

From `uplink/tests/fixtures/captures/flare-20261119T035209Z/`. Every command
writes its messages to standard error and nothing to standard output, and
prints no banner when it is not on a terminal.

| Command | Situation | Exit | Last line of standard error |
|---|---|---|---|
| `flare orbit run --name NAME --detach` | GPUs free | 0 | `group NAME-<UTC time>-<4 hex> started; once loaded, rank zero on NODE serves URL`, then a hint line |
| same | NAME already runs | 1 | `Error: "persistent group NAME is already running; stop it before starting it again"` |
| same | another group holds the GPUs | 1 | `Error: "rank 0 cannot run on NODE: gpu 0 NVIDIA GB10 is held by group <launch>"` |
| `flare orbit stop NAME` | NAME runs | 0 | `group <launch> stopped` |
| same | nothing runs | 0 | `no group runs on cluster CLUSTER` |

- A refused start changes nothing: the listing afterwards is the same.
- `stop` returns once the ranks have exited, and the nodes' memory is free
  again in the first metrics sample after it.
- A stopped launch stays in `ls` and in the metrics samples with
  `running: false` and its exit status (0 after a stop) for five minutes.
- A warm start of the directory-form GLM core serves 17 seconds after `run`
  returns: rank zero's metrics document appears in that sample.
- `flare orbit attach NAME` prints the retained log of every launch with
  that name, interleaved. The log stream must attach by launch identifier.

### KV cache size (measured 2026-11-19)

The KV pool is sized at launch from the memory free at that moment and both
ranks take the smaller rank's size. With the default 4 GiB reserve the
budget on these nodes was the free memory minus about 106.8 GiB (the loaded
model, the reserve and fixed allowances): 116.6 GiB free on rank 0 gave
9.88 GiB and 1,366,272 tokens; about a gibibyte more free on earlier
launches gave 10.9 GiB and 1,524,992 tokens. Waiting twenty seconds between
stop and start changed nothing, so the pool depends on what else uses the
node's memory, not on timing.

`--memory-limit SIZE` replaces the reserve with a cap on what Flare occupies.
A launch with `--memory-limit 117G` got 14.9 GiB and 2,172,416 tokens and
left 6.8 GiB free on rank 0; that cap was not the binding limit, free memory
was. A cap pins the pool only when it binds, which on these nodes means
roughly SIZE minus 96 GiB being smaller than free memory minus 102 GiB.

## Aurora

1. **A Docker image with a server side.** Aurora's server takes the Uplink
   address and API key from its environment (`UPLINK_URL`, `UPLINK_API_KEY`)
   and forwards `/api` to Uplink.
   The browser talks only to Aurora, so no cross-origin configuration is
   needed and the Uplink key never reaches the browser.
2. **Its own login: email and password.** Session cookie after login.
3. **Starting a model while another runs asks first.** The start button opens
   a confirmation along the lines of "Stop the current model to run this
   one?" and then calls Uplink's switch.
4. **Views:** Overview (`/`: running model rates/requests/KV/MTP/Engram,
   Request Latency & Pressure histograms/counters, UPS wall power, per-node
   GPU/RDMA telemetry, and 1-hour uPlot history), Models (`/models`: saved
   groups, unified `:7979` OpenAI router & hotswap/wake status, structured
   command builder including `--core-parameter`, `--allow-origin`, and
   single-host `flare plan` previews, `Video-In` / `Vision` capability markers,
   start/stop/sleep/wake/switch, auto-clearing/dismissible `last_crash`, and
   live logs), Services (`/services`: multi-node ComfyUI & auxiliary GPU
   containers), Benchmarks (`/benchmarks`: Astrolabe suite runner, history,
   per-request `timings` digest, and sandboxed artifact downloads from
   `[astrolabe].output_dir`), Catalog (`/catalog`: Ignition recipes, FLARE core
   inspector with offline `reasoning_effort` inspection, storage inventory,
   downloads & relocations), and System (`/system`: Down Fleet, OS/firmware &
   HyperFlare fleet updaters, UPS power controls, Quiet Hours, Doctor, Tools,
   Audit, redacted Config, and validated Settings with webhook `[[gateway_hook]]`
   editing, draft/saved `ntfy` test, and Save & Restart Uplink). Inline error
   and notice banners use a shared dismissible/auto-expiring alert pattern.
5. **Stack:** Implemented with SvelteKit (`@sveltejs/adapter-node`), Tailwind
   CSS v4, and uPlot under `aurora/`, with `Dockerfile` and `docker-compose.yml`.

## Security boundary

- Orbit has no read-only controller role: anyone holding an authorized
  controller key can run code as the agent's user on every node. Uplink acts
  with the operator's controller, so a hole in Uplink is cluster control.
  The hardening is therefore on Uplink's surface: Bearer API key on every
  control/read route (except `/api/health` and `/api/ready`), strict token and
  path/node allowlists on structured launch/catalog/relocate routes, `--`
  option termination on subprocess invocations, `0600` private credential files
  under a `0700` state dir, and a categorized audit log of operator actions.
- Uplink has to listen beyond loopback for Aurora to reach it (e.g. a remote
  dashboard host over LAN to the Orbit controller). Native optional `[tls]`
  (`tokio-rustls` +
  `chaldea tls init`, generating a local CA `ca.pem` + leaf `cert.pem` / `0600`
  `key.pem`) encrypts traffic end-to-end without needing a separate reverse
  proxy on the Sparks; Caddy and Tailscale proxy examples are also provided
  under `uplink/examples/deploy/`.
- **Memory footprint:** Uplink uses a 2-worker Tokio pool (~10.9–11.7 MiB `VmRSS`
  on a 2-node fixture; ~**20–28 MiB steady-state RSS** estimated on a 4-node DGX
  Spark ring with a full hour of metrics history — see [README.md](../README.md)),
  keeping negligible pressure on unified memory and KV cache.
- Node public keys, fingerprints and file contents are not served by the API.

## Later

- Optional Quiet Hours deep-sleep (graceful Spark shutdown + UPS/WOL wake on
  schedule) for hardware setups that tolerate power-cycling.
