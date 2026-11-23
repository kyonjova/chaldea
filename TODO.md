# Chaldea TODO

Design and the reasons behind it: [docs/design.md](docs/design.md). Uplink
usage: [uplink/README.md](uplink/README.md). Updated 2026-11-22.

## State

Uplink reads the cluster and controls it: health, cluster, groups, metrics,
the event stream, start, stop, switch, the operation status and a launch's
log stream. 25 tests pass on the development machine, the control ones
against a fake cluster (`uplink/tests/fake-flare` with `FAKE_FLARE_STATE`)
whose messages and exit statuses follow the captures. The read-only side has
run on `spark-ky00`, and under load its rates equalled rates recomputed from
raw `flare orbit metrics`. **The control routes have not run against the
real cluster.** Aurora is not started.

## Next

Pinned for now: the first run of the control routes on the real cluster, and
installing the cache purge. Both wait in "On spark-ky00, when resumed".

- [ ] ComfyUI: settle the questions at the end of
      [docs/comfyui.md](docs/comfyui.md), then build it in the order given
      there.
- [ ] Aurora: confirm the stack and start it (section below).

## On spark-ky00, when resumed

After a pull and rebuild:

- [ ] First real control run: `POST /api/switch` between two groups, a
      refused plain start, a stop, and `GET /api/groups/NAME/logs` during a
      start. Send `GET /api/operation` after each.
- [ ] Install `uplink/examples/purge` on both nodes and read the
      `MemAvailable` figures it prints: they show whether dropping the file
      cache gives a launch more KV cache. Then set `pre_start`.
- [ ] What holds about a gibibyte more memory on rank 0 than on earlier
      launches (`free -m`, `ps -eo rss,args --sort=-rss | head`). ComfyUI on
      port 7676 is the first suspect.

## Open points

- [ ] KV cache size per group. It follows free memory at launch
      (docs/design.md, "KV cache size"). Decide whether the saved groups
      carry `--memory-limit SIZE` with a cap low enough to bind, for a pool
      that is the same on every launch, and how much memory to leave for
      everything else on the node.
- [ ] The start timeout is `start_timeout_seconds`, 1800 by default, and
      covers `flare orbit run` and loading each. Revisit once the slow cases
      (packed cores, plain-path definitions that copy the core) have been
      timed through Uplink.
- [ ] Operation progress is polled from `GET /api/operation`. Add an event
      stream for it if Aurora's polling turns out clumsy.

## Uplink

Done:
- [x] `chaldea` binary: `uplink` (foreground, `--detach`, `stop`) and `key`
      (`new`, `reset`, `list`, `revoke`).
- [x] `~/.config/chaldea/uplink.toml` (flare path, cluster, listen address,
      public host for URLs) and `keys.toml` (digests only, mode 0600).
- [x] Bearer key on every route but health; revocation followed while
      running.
- [x] `flare` adapter for `ls`, `status` and `metrics --watch`, tolerant of
      added fields.
- [x] Watch child supervised and restarted with backoff; stall detection;
      state in health.
- [x] One hour of history per group and node; rates over two seconds as the
      Flare dashboard computes them; peak prefill and generation rates per
      launch.
- [x] `GET /api/health`, `/api/cluster`, `/api/groups`, `/api/metrics`,
      `/api/metrics/stream`.

Control, done:
- [x] `POST /api/groups/{name}/start`, refused with the holders' names when
      other groups hold the nodes.
- [x] `POST /api/groups/{name}/stop` and `POST /api/switch`, refused while
      the group to stop works on requests unless `force` is set.
- [x] `GET /api/operation`; one operation at a time; no automatic restart;
      a failed start carries the launch's output.
- [x] `GET /api/groups/{name}/logs`, attached by launch identifier.
- [x] `pre_start` command before every start, with an example that drops the
      file cache on every node (`uplink/examples/purge`).
- [x] Audit log of starts, stops and switches with the key name that asked.

Control, to do:
- [ ] When the metrics stream is down a start cannot see rank zero serve and
      runs into its timeout; fall back to one-shot `flare orbit metrics`.
- [ ] A way to cancel a running operation.

Smaller:
- [ ] Cores and cache disk use per node (`flare orbit cores --json`).
- [ ] Rotate or cap `~/.local/state/chaldea/uplink.log`.

## Aurora

- [ ] Confirm the stack (SvelteKit, Tailwind, uPlot) and the image layout.
- [ ] Server side: `/api` proxy to Uplink using `UPLINK_URL` and
      `UPLINK_API_KEY` from the environment; email and password login with a
      session cookie.
- [ ] Overview, models and metrics views, including the peak rates.
- [ ] Start button on a stopped model while another runs: confirmation
      "Stop the current model to run this one?", then switch.
- [ ] When the model to stop is busy (`active` or `pending` above zero in
      `/api/groups`, or a 409 with `busy`): a second, stronger confirmation
      naming the number of requests that would be cut off, then the request
      again with `force`. Show idle or active beside the running model.
- [ ] Dockerfile and a compose example. The development machine has no
      Docker installed.

## ComfyUI

Scoped in [docs/comfyui.md](docs/comfyui.md); nothing is built. ComfyUI runs
on `spark-ky00` and shares its memory with the serving model. It is managed
today by the `comfy` script (`~/projects/scripts/comfy` on the development
machine, with `comfySetup_uv.sh` beside it).

- [ ] Answer the six questions in the scope document.
- [ ] `[comfy]` configuration, state poller, `GET /api/comfy`, ComfyUI in
      the cluster view and event stream.
- [ ] `POST /api/comfy/start` and `stop` (refused mid-generation unless
      forced, from ComfyUI's `/queue`), and the log stream.
- [ ] Combined operations: full start (Flare, then ComfyUI), full stop
      (ComfyUI, then Flare), full restart.
- [ ] Aurora: ComfyUI tile, idle or active, the three combined buttons.

## Later

- [ ] TLS on Uplink, or a documented reverse proxy in front of it.
- [ ] ntfy notification when a start fails or a serving group exits
      unexpectedly.
- [ ] Run Uplink as a service (systemd user unit), once the foreground
      command has settled.
- [ ] Host metrics Orbit does not carry: power, network, CPU, disk I/O.
- [ ] Upstream pull request for the Orbit JSON output in HyperFlare.
