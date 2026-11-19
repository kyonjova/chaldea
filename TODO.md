# Chaldea TODO

Design and the reasons behind it: [docs/design.md](docs/design.md). Uplink
usage: [uplink/README.md](uplink/README.md). Updated 2026-11-18.

## State

Uplink's read-only side is written and tested (17 tests), partly against
byte-exact captures from the cluster. On `spark-ky00` it serves health,
cluster, groups, metrics and the stream, and under a load of four requests
its prefill and generation rates equalled rates recomputed from raw
`flare orbit metrics` at all 44 reads. Control (start, stop, switch, logs)
and Aurora are not started.

## Next

- [ ] Control in Uplink (section below). The captures settle what the
      commands print and return; see docs/design.md.
- [ ] On `spark-ky00`: what holds about a gibibyte more memory on rank 0 than
      on earlier launches (`free -m`, `ps -eo rss,args --sort=-rss | head`).
      ComfyUI listening on port 7676 is the first suspect.

## Open points

- [ ] KV cache size per group. It follows free memory at launch
      (docs/design.md, "KV cache size"). Decide whether the saved groups
      carry `--memory-limit SIZE` with a cap low enough to bind, for a pool
      that is the same on every launch, and how much memory to leave for
      everything else on the node.
- [ ] How `switch` reports progress: a job to poll, or one server-sent event
      stream that ends when rank zero serves or the start fails. Leaning to
      the stream, with the job's last state also readable from
      `/api/groups`.
- [ ] How long a start may take before Uplink calls it failed. A cold start
      of a packed core spends minutes verifying, and a plain-path definition
      copies the core first; the directory-form GLM core serves in 17 s.

## Uplink

Done:
- [x] `chaldea` binary: `uplink` (foreground, `--detach`, `stop`) and `key`
      (`new`, `list`, `revoke`).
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

Control:
- [ ] `POST /api/groups/{name}/start`: refuse with the holder's name when
      another group holds the GPUs.
- [ ] `POST /api/groups/{name}/stop`.
- [ ] `POST /api/switch`: stop the holder, start the target, wait until
      rank zero serves. One control operation at a time.
- [ ] `GET /api/groups/{name}/logs`: server-sent events from a
      `flare orbit attach` child, attached by launch identifier (attaching
      by name interleaves every retained launch of that name).
- [ ] No automatic restart anywhere; a failed start returns its log tail.
- [ ] Audit log of starts, stops and switches with the key name that asked.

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
- [ ] Dockerfile and a compose example. The development machine has no
      Docker installed.

## ComfyUI

- [ ] Fold ComfyUI server handling into Chaldea. ComfyUI runs on the same
      Sparks and shares their memory with the serving model, so it changes
      how much KV cache a launch gets. Today it is managed by the `comfy`
      bash script (`~/projects/scripts/comfy` on the development machine,
      with `comfySetup_uv.sh` beside it): `start`, `stop`, `restart`,
      `update`, `attach`, `status`; pid file and logs under the ComfyUI
      checkout; readiness probed at `/system_stats`; port 7676. To design:
      whether Uplink calls that script or takes over its job; status, start
      and stop routes; its memory use in the cluster view; and what the
      model start should say when ComfyUI is running.

## Later

- [ ] TLS on Uplink, or a documented reverse proxy in front of it.
- [ ] ntfy notification when a start fails or a serving group exits
      unexpectedly.
- [ ] Run Uplink as a service (systemd user unit), once the foreground
      command has settled.
- [ ] Host metrics Orbit does not carry: power, network, CPU, disk I/O.
- [ ] Upstream pull request for the Orbit JSON output in HyperFlare.
