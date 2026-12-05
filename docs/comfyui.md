# ComfyUI in Chaldea

Implemented in Uplink (`[comfy]` controller shorthand plus multi-node
`[[service]]` / `services.json`), with packaged setup and management scripts
under [uplink/examples/comfyui/](../uplink/examples/comfyui/README.md) and
optional installation during `chaldea init`.

## Why it belongs here

ComfyUI runs on `spark-0` beside rank 0 of whichever Flare group serves.
A Spark's GPU shares the host's memory, so the two compete for it: Flare sizes
its KV cache from the memory available when it launches, and ComfyUI takes
memory later, when a workflow loads its models. Whoever starts and stops one
should see the other. Today ComfyUI is managed separately, by the `comfy`
shell script.

## What exists

`comfy` (a small host management script installed on `PATH`, e.g. `~/.local/bin/comfy`)
manages one ComfyUI checkout:

| Command | Behaviour that matters to Uplink |
|---|---|
| `comfy start` | Starts it in the background in its own process group, waits up to 180 s for the web server. Exit 0 when ready, already running, or still starting; 1 when it died (it prints the last log lines) |
| `comfy stop` | TERM to the process group, KILL after 30 s. Exit 0, also when it was not running. Asks for confirmation only on a terminal |
| `comfy status` | Exit 3 when not running |
| `comfy attach` | Follows `comfyui.log` in the checkout |
| `comfy update` | `git pull` and requirements; restarts ComfyUI |

It listens on port 7676 on all addresses, keeps `comfyui.pid`, `comfyui.log`
and `comfyui.prev.log` in the checkout, and probes readiness at
`/system_stats`.

ComfyUI's own HTTP API gives the rest without the script: `/system_stats`
(version, memory) and `/queue` (jobs running and pending).

## Proposal

### 1. Uplink drives the `comfy` script; it does not replace it

Uplink runs configured commands to start and stop ComfyUI, the way it runs
`flare orbit` and `pre_start`, and reads state from ComfyUI's HTTP API. The
script keeps the knowledge of the virtual environment, the flags and the
process group, and stays usable by hand.

```toml
[comfy]
url = "http://127.0.0.1:7676"
start = ["/home/operator/.local/bin/comfy", "start"]
stop = ["/home/operator/.local/bin/comfy", "stop"]
log = "/srv/comfyui/comfyui.log"
```

Without a `[comfy]` table Uplink knows nothing about ComfyUI and none of the
routes below exist.

Limit: ComfyUI must run on the host Uplink runs on. A ComfyUI on another
node would need the same ssh arrangement as the cache purge.

### 2. State

A background task asks ComfyUI every two seconds and Uplink serves the
answer:

| Field | From |
|---|---|
| `state`: `stopped`, `starting`, `ready` | No answer and no process; process but no answer; `/system_stats` answers |
| `version`, memory figures | `/system_stats` |
| `running`, `pending` jobs | `/queue` |
| `busy` | `running + pending > 0` |

`GET /api/comfy` returns it; the cluster view and the event stream carry it
too, so the dashboard shows ComfyUI beside the node it shares.

"Process but no answer" needs the pid file. Either Uplink reads
`comfyui.pid` (one more configured path) or it runs `comfy status`; reading
the file is cheaper and has no output to parse.

### 3. Routes for ComfyUI alone

| Route | Does |
|---|---|
| `POST /api/comfy/start` | Runs the start command; succeeds when `/system_stats` answers |
| `POST /api/comfy/stop` | Refused while `busy` unless `"force": true`; runs the stop command |
| `GET /api/comfy/logs` | Server-sent events following the log file |

They are operations like the group ones: one at a time across groups and
ComfyUI, progress in `GET /api/operation`, output in the operation's log,
recorded in the audit log.

### 4. Combined operations

| Operation | Steps, in order |
|---|---|
| Full start | `pre_start`, start the Flare group, wait until it serves, start ComfyUI, wait until ready |
| Full stop | Stop ComfyUI, stop the Flare group |
| Full restart | Stop ComfyUI, stop the Flare group, then the steps of a full start |

Routes: `POST /api/full/start` with `{"group": "NAME"}`, `POST /api/full/stop`,
`POST /api/full/restart` with an optional `{"group": "NAME"}` (default: the
group that was running).

- **Flare starts first**, so its KV cache is sized before ComfyUI holds
  anything. ComfyUI stops first for the mirror reason: nothing then loads a
  model into memory Flare is about to give back.
- **A step that fails ends the operation there.** Flare failing to serve
  means ComfyUI is not started. ComfyUI failing to start leaves Flare
  serving. Nothing is rolled back, as everywhere else in Uplink.
- **Busy checks cover both.** Full stop and full restart are refused while
  the Flare group has requests in progress or queued, or ComfyUI has jobs
  running or pending, unless `force` is set. The refusal names which one is
  busy and the counts.
- A full start when the group already serves only starts ComfyUI, and the
  other way round; when both run it is refused as already done.

### 5. What Uplink cannot solve

Starting Flare first gives it the largest KV cache and leaves ComfyUI what
remains: by default the 4 GiB reserve minus what the system uses. A workflow
that loads large models then has too little, and on a shared-memory node the
failure is the kernel killing a process. Leaving room is a property of the
group definition (`--memory-limit` with a cap that binds, see
`docs/design.md`, "KV cache size"), set per group by the operator. Uplink can
only show the numbers: memory free after both started, and ComfyUI's own
figure from `/system_stats`.

### 6. Aurora

A ComfyUI tile beside the model: state, idle or active with the job counts,
start and stop, a link to its web page. Three buttons for the combined
operations. The same confirmation as for models when something busy would be
stopped.

## Not in the first version

- `comfy update` from the UI.
- Installing or configuring ComfyUI (`comfySetup_uv.sh`).
- ComfyUI on a node other than Uplink's.
- More than one ComfyUI.

## Questions to settle first

1. Drive the `comfy` script (proposed) or have Uplink manage the process
   itself?
2. Which group does a full start launch: chosen each time (proposed), or a
   configured default so the button needs no choice?
3. Full stop order: ComfyUI then Flare (proposed) or Flare then ComfyUI?
4. Should a plain model start or switch warn when ComfyUI is running, since
   the new launch then gets less KV cache?
5. Does ComfyUI ever run on `spark-1`, or only on `spark-0`?
6. Should ComfyUI's port and listen address stay as the script sets them, or
   should Aurora proxy its page?

## Order of work, once agreed

1. `[comfy]` configuration, the state poller, `GET /api/comfy`, ComfyUI in
   the cluster view and the event stream.
2. `POST /api/comfy/start`, `stop` with the busy check, and the log stream.
3. The three combined operations.
4. Aurora's tile and buttons.
