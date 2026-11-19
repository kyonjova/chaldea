# Uplink

The Chaldea backend: an HTTP API over the `flare orbit` CLI. It runs on the
Orbit controller host as the user who owns `~/.config/flare/`, and needs a
`flare` that has `--json` on `flare orbit status`, `ls` and `cores` and the
`flare orbit metrics` subcommand (fork branch `sparks-integration`).

Implemented: the read-only routes. Starting, stopping and switching groups and
the log stream are not implemented yet; see [../TODO.md](../TODO.md).

## Build and run

```sh
cargo build --release --manifest-path uplink/Cargo.toml
uplink/target/release/chaldea key new aurora      # prints the key once
uplink/target/release/chaldea uplink --listen 0.0.0.0:7676 --cluster sparks
```

| Command | What it does |
|---|---|
| `chaldea uplink [--listen ADDR] [--flare PATH] [--cluster NAME]` | Serves in the foreground until Ctrl-C |
| `chaldea uplink --detach ...` | Serves in the background; output goes to `~/.local/state/chaldea/uplink.log` |
| `chaldea uplink stop` | Stops the running server |
| `chaldea key new [NAME]` | Creates an API key and prints its secret once |
| `chaldea key list`, `chaldea key revoke NAME` | Lists and removes keys; a running server follows the file |

Uplink refuses to serve until a key exists. The default listen address is
`127.0.0.1:7676`. Listening on another address is plain HTTP: keep it on a
trusted network until TLS is added.

## Configuration

`~/.config/chaldea/` (or `--config-dir DIR`):

- `uplink.toml`, optional, every field optional:

  ```toml
  flare = "/home/operator/.local/bin/flare"   # default: flare on PATH
  cluster = "sparks"                      # default: Orbit's own default
  listen = "0.0.0.0:7676"                 # default: 127.0.0.1:7676
  public_host = "192.0.2.11"              # host shown in model URLs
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

On a GB10 the GPU shares host memory, so a node's `memory_total` and
`memory_free` are its RAM (`memory_kind` is `unified`).

Group rates (`prefill_tps`, `generation_tps`, `acceptance`, `depth`) are
measured over the last two seconds, as the Flare terminal dashboard does.
`peaks` holds the highest prefill and generation rates of the running launch
since Uplink first saw it.

## Development without a cluster

`tests/fake-flare` replays the recorded output in `tests/fixtures/`:

```sh
cargo test --manifest-path uplink/Cargo.toml
chaldea --config-dir /tmp/chaldea key new
FAKE_FLARE_PERIOD=1 chaldea --config-dir /tmp/chaldea uplink --flare "$PWD/uplink/tests/fake-flare"
```
