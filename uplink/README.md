# Uplink

The Chaldea backend: an HTTP API over the `flare orbit` CLI. It runs on the
Orbit controller host as the user who owns `~/.config/flare/`, and needs a
`flare` that has `--json` on `flare orbit status`, `ls` and `cores` and the
`flare orbit metrics` subcommand (fork branch `sparks-integration`).

It reads the cluster's state and metrics, starts, stops and switches saved
groups, and streams a launch's log. Remaining work is in
[../TODO.md](../TODO.md).

## Build and run

```sh
cargo build --release --manifest-path uplink/Cargo.toml
uplink/target/release/chaldea key new aurora      # prints the key once
uplink/target/release/chaldea uplink --listen 0.0.0.0:7575 --cluster sparks
```

| Command | What it does |
|---|---|
| `chaldea uplink [--listen ADDR] [--flare PATH] [--cluster NAME]` | Serves in the foreground until Ctrl-C |
| `chaldea uplink --detach ...` | Serves in the background; output goes to `~/.local/state/chaldea/uplink.log` |
| `chaldea uplink stop` | Stops the running server |
| `chaldea key new [NAME]` | Creates an API key and prints its secret once |
| `chaldea key reset [NAME]` | Replaces a key's secret and prints the new one once; the old one stops working |
| `chaldea key list`, `chaldea key revoke NAME` | Lists and removes keys |

A running server follows `keys.toml`, so `new`, `reset` and `revoke` take
effect without a restart. A secret cannot be shown again; a lost one is
replaced with `chaldea key reset`.

Uplink refuses to serve until a key exists. The default listen address is
`127.0.0.1:7575`. Listening on another address is plain HTTP: keep it on a
trusted network until TLS is added.

## Configuration

`~/.config/chaldea/` (or `--config-dir DIR`):

- `uplink.toml`, optional, every field optional:

  ```toml
  flare = "/home/operator/.local/bin/flare"   # default: flare on PATH
  cluster = "sparks"                      # default: Orbit's own default
  listen = "0.0.0.0:7575"                 # default: 127.0.0.1:7575
  public_host = "192.0.2.11"              # host shown in model URLs
  pre_start = ["/home/operator/.local/bin/chaldea-purge-all"]   # run before every start
  pre_start_timeout_seconds = 120
  start_timeout_seconds = 1800            # how long a launch may take to serve
  ```

- `keys.toml`, written by `chaldea key`: key names and SHA-256 digests.

Command-line options override `uplink.toml`.

## API

Every route but health needs `Authorization: Bearer KEY`. Errors are
`{"error": "..."}`. Times are Unix milliseconds, sizes are bytes.

| Route | Returns |
|---|---|
| `GET /api/health` | Uplink's version, the `flare` version, and the state of the metrics stream |
| `GET /api/cluster` | Per node: reachable, memory total and free, mean GPU utilization, hottest GPU, free disk of the core cache, and each GPU with the group holding it |
| `GET /api/groups` | Saved groups with state, served model name, URL, and the running launch with its ranks and whether rank zero serves; retained runs that exited; unreachable nodes |
| `GET /api/metrics?window=SECONDS&group=NAME` | The live view plus columns of history (default 600 s, at most 3600 s) for groups and nodes |
| `GET /api/metrics/stream` | Server-sent `sample` events, one per second, with the live view |
| `POST /api/groups/NAME/start` | Starts a saved group. 409 with `holders` when other groups hold its nodes |
| `POST /api/groups/NAME/stop` | Stops a running group. Body `{"force": true}` is needed while it works on requests |
| `POST /api/switch` | Body `{"to": "NAME"}`, optionally `"force": true`: stops the groups holding NAME's nodes, then starts it |
| `GET /api/operation` | The operation in progress or the last one, with its phase, result and log |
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
