# Chaldea TODO

Design and the reasons behind it: [docs/design.md](docs/design.md). Uplink
usage: [uplink/README.md](uplink/README.md). Updated 2026-11-18.

## State

Uplink's read-only side is written and tested on the development machine
against recorded `flare orbit` output (14 tests, replayed through
`uplink/tests/fake-flare`). It is pushed to `main`; it has not run on
`spark-ky00` yet. Control
(start, stop, switch, logs) and Aurora are not started.

## Next: first run on spark-ky00

- [ ] Build on `spark-ky00`, create a key, run `chaldea uplink --listen
      0.0.0.0:7676 --cluster sparks`, and check `/api/health`,
      `/api/cluster`, `/api/groups`, `/api/metrics` and the stream against
      `flare orbit dashboard` while a group serves.
- [ ] Run `uplink/tests/fixtures/capture.sh sparks glm53f mimo26f` while
      `glm53f` serves and commit its directory: byte-exact fixtures, plus the
      output and exit statuses of `run` and `stop` (including a start of
      `mimo26f` while `glm53f` holds the GPUs) that Uplink's control code
      needs.

## Open points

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
