# Chaldea: design notes

Chaldea is an operator console for a Flare (HyperFlare) cluster: see what the
nodes and the running model are doing, and switch which saved model group is
serving, without typing `flare orbit` commands. Uplink's read-only routes are
implemented; control and Aurora are not. The task list is
[TODO.md](../TODO.md).

Decisions below were taken between 2026-11-06 and 2026-11-18. The earlier
working name of the project was Satellite; older scratch notes under
`~/projects/satellite/` use it.

## Parts

| Part | Directory | What it is |
|---|---|---|
| Uplink | `uplink/` | Backend. The `chaldea` binary on the Orbit controller host: it wraps the `flare orbit` CLI and serves an HTTP API |
| Aurora | `aurora/` | Frontend. A Docker image with the dashboard, node and GPU information, and model start and stop |

## The cluster it is built against

Two DGX Sparks (GB10, unified memory), `spark-ky00` (rank 0, Orbit controller)
and `spark-ky01` (rank 1), Orbit cluster name `sparks`. Three saved groups,
`mimo26f`, `dsv4f` and `glm53f`, each spanning both nodes at tensor parallel
2. They use the same GPUs and the same port (7777), so one serves at a time.
The development machine is a separate x86 box that cannot reach the Sparks:
Uplink is developed against recorded command output and built and run on
`spark-ky00` by the operator.

## Uplink

1. **Uplink wraps the `flare orbit` CLI; it does not speak the agent
   protocol.** Agent sessions are encrypted and mutually authenticated;
   reimplementing that is a maintenance liability. Uplink runs:
   - `flare orbit ls --json`, `status --json`, `cores --json` for state;
   - one long-lived `flare orbit metrics --watch` child for live GPU readings
     and each group's serving metrics, one JSON line per second;
   - `flare orbit run --name NAME --detach` and `flare orbit stop NAME` for
     control;
   - a `flare orbit attach NAME` child for the rank log stream, whose lines
     carry a `[rank N host]` prefix.
2. **It depends on JSON output that exists only on the fork.** `--json` on
   `status`, `ls` and `cores`, and the `metrics` subcommand, are on
   `kyonjova/flare-local-inference` branch `sparks-integration` (source branch
   `orbit-json-output`). They are not upstream; a pull request follows once
   Uplink has exercised them. Their shapes are documented in that branch's
   `docs/orbit.md` ("Metrics and the dashboard", and the `ls` section).
3. **It runs as the operator's user on the controller host.** Saved group
   definitions and the controller key live in that user's `~/.config/flare/`;
   the `flare` CLI reads them. Uplink never parses `orbit.toml` or opens
   `controller.key`.
4. **Command structure follows `flare` and `flare orbit`: a foreground CLI
   with subcommands, no service installer.** The binary is `chaldea`, named
   after the project as `flare` is; Uplink is its serving role, as the agent
   is `flare agent`. `chaldea uplink --listen ADDR` runs in the foreground,
   `--detach` puts it in the background (log and pid file under
   `~/.local/state/chaldea/`) and `chaldea uplink stop` ends it. No systemd
   unit for now. The default port is 7575, bound to loopback unless told
   otherwise.
5. **Authentication is an API key only.** `chaldea key new NAME` prints the
   secret once and stores its SHA-256 digest in `~/.config/chaldea/keys.toml`;
   `key revoke` takes effect in a running server. Uplink refuses to start
   without a key. No username or password on Uplink. Hand-edited settings
   live beside it in `uplink.toml`.
6. **A "model" is a saved Orbit group.** Uplink starts and stops saved
   definitions by name. It never accepts core paths or launch flags from a
   client: the operator creates definitions with `flare orbit run
   --persistent` from the shell.
7. **Starting never stops anything implicitly.** `start` refuses when another
   group holds the GPUs and says which one. `switch` is the explicit
   operation: stop the holder, start the target, wait until rank zero
   serves. A failed start is reported with its log; **nothing is restarted
   automatically**, neither the previous group after a failed switch nor a
   group that crashes.
8. **Metrics history is one hour at one sample per second, in memory.** Lost
   on restart; no database. Beside it Uplink keeps the highest prefill and
   generation rates of the running launch since it first saw that launch.
9. **Memory is reported per node from the GPU readings.** A GB10 shares
   memory between CPU and GPU, and Orbit reports the host's total and
   available memory as the GPU's, so those two numbers are the node's RAM
   usage. KV cache use comes from the group's page counters (`total_pages`,
   `free_pages`, `cached_pages`, `page_tokens`).
10. **The served URL is overridable.** Orbit reports the URL with the node's
    name as recorded in the orbit file (`http://spark-ky00:7777`). Uplink
    takes an optional public host to show instead.
11. **Rust, axum, tokio.** Same toolchain as Flare. Uplink recomputes the
    rates of the Flare terminal dashboard from successive samples (change
    over the last two seconds, as `flare_helios::server::view::History`
    does) instead of depending on the Flare crates.
12. **A launch is "serving" when rank zero's metrics document is present.**
    The agent reads it from the serving process, so it appears once the HTTP
    server answers; no log parsing is involved.

### API (v1)

All routes require the API key as a bearer token except `GET /api/health`.
The implemented routes are described in [uplink/README.md](../uplink/README.md).

| Method and path | Purpose | State |
|---|---|---|
| `GET /api/health` | Uplink's version, the `flare` version, whether the metrics child delivers | done |
| `GET /api/cluster` | Nodes: reachable, memory total and free, disk free, GPUs, the group holding each GPU | done |
| `GET /api/groups` | Saved groups: state, served model name, URL, running launch; retained runs with exit status | done |
| `GET /api/metrics` | Live view and up to an hour of history for groups and nodes | done |
| `GET /api/metrics/stream` | Server-sent events, one sample per second | done |
| `POST /api/groups/{name}/start` | Start a saved group; 409 naming the holder when the GPUs are held | to do |
| `POST /api/groups/{name}/stop` | Stop a running group | to do |
| `POST /api/switch` | `{to}`: stop the holder, start `to`, report progress | to do |
| `GET /api/groups/{name}/logs` | Server-sent events from an `attach` child | to do |

Later: cores and cache disk use per node (`flare orbit cores --json`).

### What the control commands print (observed 2026-11-18)

- `flare orbit run --name NAME --detach` prints a banner and the placement,
  then `group NAME-<UTC time>-<4 hex> started; once loaded, rank zero on NODE
  serves URL`. The launch identifier is the word after `group`.
- Run on a group that is already running, it ends with
  `Error: "persistent group NAME is already running; stop it before starting
  it again"`.
- `flare orbit stop NAME` prints `stopping rank 0 on NODE; waiting for it to
  drain`, `rank 0 on NODE exited`, `group <launch> stopped`. With nothing
  running it prints `no group runs on cluster CLUSTER`.
- Exit statuses were not recorded, and neither was a start while a different
  group holds the GPUs. Uplink checks the state itself before it runs either
  command and does not rely on these messages.
- A warm start of the directory-form GLM core reaches `Start server` in about
  fifteen seconds.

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
5. **Stack:** SvelteKit with Tailwind and uPlot was the earlier choice; to be
   confirmed when Aurora starts.

## Security boundary

- Orbit has no read-only controller role: anyone holding an authorized
  controller key can run code as the agent's user on every node. Uplink acts
  with the operator's controller, so a hole in Uplink is cluster control.
  The hardening is therefore on Uplink's surface: API key on every route,
  no route that takes paths or flags, saved definitions only, an audit log of
  starts, stops and switches.
- Uplink has to listen beyond loopback for Aurora to reach it. Until TLS is
  added it is plain HTTP with the API key on a trusted LAN only.
- Node public keys, fingerprints and file contents are not served by the API.

## Later

- TLS on Uplink (or documented reverse-proxy setup).
- Notifications through ntfy when a start fails or a serving group exits
  unexpectedly.
- Running Uplink as a service.
- Host metrics Orbit does not carry: power, network, CPU, disk I/O.
- Upstream pull request for the Orbit JSON output; a read-only controller
  capability would let the read-only views run without start/stop authority.
