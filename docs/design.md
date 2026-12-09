# Chaldea: design notes

Chaldea is an operator console for a Flare (HyperFlare) cluster: see what the
nodes and the running model are doing, and switch which saved model group is
serving, without typing `flare orbit` commands. Both Uplink and Aurora are
implemented; see [TODO.md](../TODO.md) for current status and
[docs/api.md](api.md) for the full HTTP/SSE API surface.

Decisions below were taken between 2026-11-06 and 2026-11-18. The earlier
working name of the project was Satellite; older scratch notes under
`~/projects/satellite/` use it.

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
2. **Fork `--json` support plus stock-upstream wire fallback.** `--json` on
   `status`, `ls` and `cores`, and the `metrics` subcommand, originated on
   `kyonjova/flare-local-inference` branch `sparks-integration` (source branch
   `orbit-json-output`). When running against stock upstream HyperFlare without
   those flags, `orbit_backend = "auto"` transparently falls back to the native
   read-only Orbit wire backend.
3. **It runs as the operator's user on the controller host.** Saved group
   definitions and the controller key live in `~/.config/flare/`. Uplink never
   edits `orbit.toml` directly (`--persistent` and `flare orbit rm` delegate
   ownership to Flare); the optional native wire backend reads `orbit.toml` and
   `controller.key` strictly in-memory for read-only status/metrics queries.
4. **Command structure follows `flare` and `flare orbit`.** The binary is
   `chaldea`, with `uplink` (foreground, `--detach`, `stop`, `status`), `top`,
   `init`, `config`, `doctor`, `tls`, `key`, `service`, `update`, and
   `uninstall`. `uplink/examples/systemd/chaldea-uplink.service` provides an
   optional systemd user unit. The default port is 7575, bound to loopback
   unless configured otherwise.
5. **Authentication is a scoped API key.** `chaldea key new NAME [--scope read|control|admin] [--expires-in DUR]`
   prints the secret once and stores its SHA-256 digest, scope (`read < control < admin`),
   and optional expiry in `~/.config/chaldea/keys.toml`; `key reset`, `key scope`,
   `key expire`, and `key revoke` take effect in a running server without restart.
   Uplink refuses to start without a key. No username or password on Uplink. Hand-edited
   settings live beside it in `uplink.toml`.
6. **A "model" is an Orbit group.** Uplink starts and stops saved definitions
   by name, and `POST /api/groups/launch` also builds allowlisted `flare orbit
   run` commands (with structured fields, strict token/flag validation, banned
   `--dangerously-*` flags, `--` option termination, and `--persistent` so
   Flare itself owns `orbit.toml`).
7. **Starting never stops anything implicitly.** `start` refuses when another
   group holds the nodes and says which one. `switch` is the explicit
   operation: stop the holders, start the target, wait until rank zero
   serves. A failed start is reported with the launch's output; **nothing is
   restarted automatically**, neither the previous group after a failed
   switch nor a group that crashes.
   - One operation at a time, carried by a background task; clients read its
     progress from `GET /api/operation`.
   - **Stopping a busy group needs `force`.** Uplink knows the running
     launch's requests in progress and queued from its metrics. `stop` and
     `switch` are refused with those counts while they are not zero, unless
     the request carries `"force": true`. Aurora turns the refusal into its
     "are you sure" question.
   - **A configured command runs before every start** (`pre_start`), after
     the previous group stopped. It is the operator's hook for preparing the
     nodes, such as dropping the file cache; clients cannot set or change it.
8. **Metrics history is one hour at one sample per second, in memory.** Lost
   on restart; no database. Beside it Uplink keeps the highest prefill and
   generation rates of the running launch since it first saw that launch.
9. **Memory is reported per node from the GPU readings.** A GB10 shares
   memory between CPU and GPU, and Orbit reports the host's total and
   available memory as the GPU's, so those two numbers are the node's RAM
   usage. KV cache use comes from the group's page counters (`total_pages`,
   `free_pages`, `cached_pages`, `page_tokens`).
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
complete route specification (cores, catalog, services, maintenance, benchmarks,
gateway hooks, OpenAI router, audit, doctor, config), see [docs/api.md](api.md).

| Method and path | Purpose | State |
|---|---|---|
| `GET /api/health` | Uplink's version, `flare` version, and honest `ok` / `degraded` status | done |
| `GET /api/ready` | Readiness probe (`200 OK` when healthy, `503` when degraded) | done |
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
4. **Views:** overview (the running model, rates, requests, KV use; per node
   memory, GPU utilization, temperature), models (saved groups, start, stop,
   switch, live log during startup), metrics (the hour of history as plots).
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
- **Memory footprint:** Uplink uses a 2-worker Tokio pool and runs at
  ~**20–28 MiB steady-state RSS** on a 4-node DGX Spark ring with a full hour
  of metrics history, keeping negligible pressure on unified memory and KV cache.
- Node public keys, fingerprints and file contents are not served by the API.

## Later

- Upstream pull request for the Orbit `--json` output in HyperFlare (a native
  read-only Orbit controller capability would complement Uplink's own
  `read`/`control`/`admin` API key scopes).
- Scheduled quiet hours / off-hours unload (gracefully stopping running Flare
  groups and AI services on user-configured schedules without deleting cores).
- Optional allowlisted Ignition job runner with live SSE logs.
