# Chaldea TODO

Design and the reasons behind it: [docs/design.md](docs/design.md). Uplink
usage: [uplink/README.md](uplink/README.md). Updated 2026-11-18.

## State

Uplink's read-only side is written, tested on the development machine against
recorded `flare orbit` output (14 tests, replayed through
`uplink/tests/fake-flare`), and ran on `spark-ky00` on 2026-11-18 with
`glm53f` serving idle: health, cluster, groups, metrics and the stream all
answered with plausible values. Not yet compared against
`flare orbit dashboard` under load. Control (start, stop, switch, logs) and
Aurora are not started.

## Next

- [ ] Commit and push the `flare-capture-*` directory `capture.sh` wrote on
      `spark-ky00` on 2026-11-18 (the run was interrupted with Ctrl-C, so
      some files may be short or missing), or run it again: byte-exact
      fixtures, plus the output and exit statuses of `run` and `stop`.
- [ ] Under load, compare `prefill_tps` and `generation_tps` from
      `/api/metrics` with `flare orbit dashboard`.
- [ ] Find out why a start right after a stop gets a smaller KV pool (see
      Open points) before writing `switch`.

## Open points

- [ ] Settling time between stop and start. On 2026-11-18 `capture.sh`
      started `glm53f` within a second of stopping it, and that launch
      allocated 1,358,336 KV tokens per rank instead of the usual 1,524,992:
      rank 0 planned a 9.84 GiB cache budget where it normally plans about
      10.9 GiB, and both ranks take the smaller pool. The likely cause is
      memory of the stopped process not yet returned on rank 0, not
      confirmed. `switch` should wait until the nodes' free memory has
      stopped rising (or a fixed delay) before starting; measure how long
      that takes.
- [ ] How `switch` reports progress: a job to poll, or one server-sent event
      stream that ends when rank zero serves or the start fails. Leaning to
      the stream, with the job's last state also readable from
      `/api/groups`.
- [ ] How long a start may take before Uplink calls it failed. A cold start
      of a packed core spends minutes verifying; a directory-form core is up
      in about fifteen seconds.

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
      `flare orbit attach` child.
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

## Later

- [ ] TLS on Uplink, or a documented reverse proxy in front of it.
- [ ] ntfy notification when a start fails or a serving group exits
      unexpectedly.
- [ ] Run Uplink as a service (systemd user unit), once the foreground
      command has settled.
- [ ] Host metrics Orbit does not carry: power, network, CPU, disk I/O.
- [ ] Upstream pull request for the Orbit JSON output in HyperFlare.
