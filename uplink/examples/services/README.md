# Auxiliary GPU Service Examples for DGX Spark (GB10 / ARM64)

Starter Docker Compose templates for GPU-accelerated services that pair well
with HyperFlare Orbit on DGX Spark nodes (128 GiB unified RAM). See
[docs/aux-services.md](../../../docs/aux-services.md) for architecture notes and
modality comparisons.

## Quick Start (Any Spark Node)

1. Create the container once on the target Spark (e.g. `spark-2`):

   ```sh
   docker compose -f nemotron-embed-rerank.compose.yml up -d
   ```

2. Register it with Chaldea Uplink (either via CLI or `POST /api/services`):

   ```sh
   chaldea service add nemotron-embed \
     --driver docker \
     --container nemotron-embed \
     --node spark-2 \
     --url http://192.0.2.12:8010 \
     --category embeddings \
     --warn-overlap
   ```

   Or declaratively in `~/.config/chaldea/uplink.toml`:

   ```toml
   [[service]]
   id = "nemotron-embed"
   name = "Nemotron 3.5 Embed (NVFP4)"
   kind = "http"
   category = "embeddings"
   driver = "docker"
   container = "nemotron-embed"
   node = "spark-2"
   url = "http://192.0.2.12:8010"
   warn_on_flare_overlap = true
   ```

Once registered, Uplink polls its HTTP health & loaded models every 2 seconds,
starts/stops it over SSH (`docker start` / `docker stop`), streams `docker logs -f`
over SSE (`GET /api/services/{id}/logs`), and warns when launching a Flare group
onto a Spark running an overlapping heavy service.
