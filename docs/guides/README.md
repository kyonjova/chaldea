# Chaldea Setup Guides

Task-oriented walkthroughs for setting up and operating a HyperFlare Orbit
cluster with Chaldea Uplink and Aurora. Each guide lists prerequisites,
step-by-step commands, verification checks, and common pitfalls, and links to
the full reference specs when you need every field or endpoint.

| Guide | What You Will Set Up |
|---|---|
| [Getting Started](getting-started.md) | Build and initialize Uplink on `spark-0`, verify the cluster with `chaldea doctor`, launch `chaldea top`, and deploy the Aurora web cockpit via Docker Compose |
| [Connecting Inference Clients & `flare code`](inference-clients.md) | Enable the `:7979` OpenAI/gRPC router, configure `active_model_alias`, hotswap, idle auto-unload, and connect Open WebUI, Bifrost, LiteLLM, Anthropic clients, or remote `flare code` |
| [Models, Preview Plan & Ignition](models-and-ignition.md) | Download and inspect FLARE cores (`Specs` and `reasoning_effort`), preview memory budgets with `Preview Plan`, manage NVMe vs. NFS storage, and run single- or multi-node Ignition builds |
| [Alerts, Quiet Hours & UPS Protection](alerts-quiet-hours-ups.md) | Wire `ntfy` push notifications (with live test), configure off-hours Quiet Hours, and set up NUT UPS auto-shutdown plus Aurora remote fleet wake |
| [Fleet Maintenance, Services & Backups](fleet-maintenance.md) | Run safe OS/firmware upgrades, atomic Fleet HyperFlare Updates, auxiliary services/ComfyUI, and validated `chaldea backup` / `restore` |
| [Upgrading from v1.3 to v1.5](upgrading-v1.3-to-v1.5.md) | Migrate `v1.3.x`/`v1.4.0` clusters to `v1.5.0`: root Cargo workspace paths, Node 24 + `server.ts`, `:3001` gateway env vars & virtual keys, reverse-proxy cutover, and HyperFlare `v0.7.11` features |

## Reference Documentation

- Complete HTTP/SSE API contract: [docs/api.md](../api.md)
- Day-2 operations, key rotation, and troubleshooting: [docs/operations.md](../operations.md)
- Router internals and gateway webhooks: [docs/gateways.md](../gateways.md)
- Multi-Spark fabric topology (`ring` / `chain` / `switched`): [docs/multi-node.md](../multi-node.md)
- Auxiliary services (`[[service]]`): [docs/aux-services.md](../aux-services.md), [docs/comfyui.md](../comfyui.md), [docs/orca-server.md](../orca-server.md)
