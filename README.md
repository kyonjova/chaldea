# chaldea

An operator console for a Flare (HyperFlare) cluster: watch the nodes and the
serving model, and switch which saved model group runs.

- `uplink/`: the backend. The `chaldea` binary runs on the Orbit controller
  host, wraps the `flare orbit` CLI and serves an HTTP API. Its read-only
  routes are implemented; see [uplink/README.md](uplink/README.md).
- `aurora/`: the frontend, a Docker image with the dashboard and the model
  start and stop controls. Not started.

See [docs/design.md](docs/design.md) for the design and [TODO.md](TODO.md)
for the work list.
