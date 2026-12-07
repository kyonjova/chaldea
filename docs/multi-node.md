# Multi-Node Topologies & Concurrent Workloads

Chaldea Uplink supports arbitrary clusters of $X$ DGX Sparks (2, 3, 4, or more),
running multiple independent HyperFlare groups and auxiliary GPU services
simultaneously across disjoint subsets of nodes.

---

## 1. Orbit Architecture: One Controller, Any Spark as Rank 0

Only **one host** acts as the Orbit controller (`~/.config/flare/orbit.toml`,
`controller.key`, and `chaldea uplink`). Every Spark node runs `flare agent`,
paired to that controller over the management LAN.

- Individual peer Sparks do **not** need `orbit.toml` or `controller.key` to act
  as rank 0 (leader) of a group.
- Launching `flare orbit run CORE --nodes spark-2,spark-3 --port 7778` from the
  controller starts rank 0 on `spark-2` (serving OpenAI HTTP on `spark-2:7778`)
  and rank 1 on `spark-3`, transferring shards over their direct CX-7 link.
- Orbit agents enforce GPU exclusivity per node, so disjoint groups (e.g.
  `spark-0 + spark-1` and `spark-2 + spark-3`) run concurrently without
  interfering with each other.

---

## 2. Fabric Topologies (`ring`, `chain`, `switched`)

Configure `[topology]` in `~/.config/chaldea/uplink.toml`:

```toml
[topology]
kind = "ring"                                      # "ring", "chain", or "switched"
nodes = ["spark-0", "spark-1", "spark-2", "spark-3"] # physical cable order
shared_models_mount = "/mnt/models"                # optional shared NAS mount
```

### Example: 4-Node Switchless Closed Ring

```
[spark-0] ═══ Cable 1 ═══ [spark-1]
    ║                         ║
 Cable 4                   Cable 2
    ║                         ║
[spark-3] ═══ Cable 3 ═══ [spark-2]
```

Diagonal pairs (`spark-0 ↔ spark-2` and `spark-1 ↔ spark-3`) have **no direct
CX-7 cable**. Management SSH and Orbit control always run over the management
LAN, while tensor-parallel collectives run over adjacent CX-7 cables.

| Tensor Parallel Size | Valid Placements on a 4-Node Ring | HyperFlare Fabric Flag | Notes |
|---|---|---|---|
| **TP1** ($K = 1$) | Any single free node (`0`, `1`, `2`, `3`) | *(none)* | Up to 4 independent single-node models |
| **TP2** ($K = 2$) | Adjacent pairs only (`0-1`, `1-2`, `2-3`, `3-0`) | *(none — direct CX-7)* | Up to 2 concurrent TP2 models (`0-1` + `2-3` or `1-2` + `3-0`); diagonals rejected |
| **TP3** ($2 < K < X$) | Any 3-node contiguous arc (`0-1-2`, `1-2-3`, `2-3-0`, `3-0-1`) | **`--roce-chain`** | Open chain (ends share no cable); middle node relays while the 4th Spark stays free for TP1 or ComfyUI |
| **TP4** ($K = X$) | Full ring in physical order (`0-1-2-3`) | **`--roce-ring`** | Closed loop; every rank has 2 direct neighbors |

For **switched** fabrics (`kind = "switched"`), any subset of $K$ free nodes is
valid in direct mode. For **open chains** (`kind = "chain"`), wrap-around
(`N-1 → 0`) is disallowed and any contiguous slice of $K \ge 3$ uses
`--roce-chain`.

Chaldea's placement endpoint (`GET /api/cluster/placements?tp=N`), core
inspector (`GET /api/catalog/cores/inspect`), and command builder
(`POST /api/groups/build-command`) all apply these rules automatically, reject
invalid diagonals or mismatched `--roce-ring` flags, and suggest the next free
serving port (`7777`, `7778`, …).

---

## 3. Cold Storage (`/mnt/models`) vs. Hot Local NVMe Staging

Keep slow shared storage (e.g. NFS `/mnt/models`) for **Ignition source
checkpoints and cold-archived cores**, and run Flare out of each Spark's **local
NVMe Orbit cache** (`~/.cache/flare/cores`):

- **Direct HF core staging (recommended for published cores):** Call
  `POST /api/cores/push` (or `POST /api/downloads` with `mode: "flare"` and
  `nodes: ["spark-2", "spark-3"]`). Rank 0 (`spark-2`) downloads directly from
  Hugging Face onto its own local NVMe and transfers only peer rank slices to
  `spark-3` over 200 Gb/s CX-7 (8 streams). Zero controller disk or NFS traffic.
- **Promoting from cold storage (NFS → local NVMe):** Call
  `POST /api/cores/push` with `core: "/mnt/models/.../model.safetensors"` and
  `nodes: ["spark-2", "spark-3"]` (or view promotable paths in
  `GET /api/catalog/inventory`). Orbit stages the complete core onto rank 0's
  NVMe and sparse shards onto peers once; every subsequent launch is 100% local
  NVMe (and safe for disk-offloaded Engram tables).
- **Opt-in NFS in-place reads (`read_in_place: true`):** When
  `shared_models_mount = "/mnt/models"` is set in `[topology]`, passing
  `read_in_place: true` to `POST /api/groups/build-command` or `launch` rewrites
  the path to `<rank0>:/mnt/models/...` so rank 0 streams directly from NFS
  without consuming local NVMe cache space (default `false` stages to local NVMe
  for full speed).

---

## 4. Concurrent Telemetry, Benchmarks, TUI & Auxiliary Services

- **Prometheus & `/v1/models` scraping (`prom.rs`):** Tracks every concurrently
  serving group independently (saved and ephemeral launches) and resolves peer
  rank-0 hostnames via `orbit.toml` addresses when LAN DNS is absent.
- **Targetable benchmarks (`POST /api/benchmark`):** Auto-selects the serving
  group when 1 is running; pass `{"group": "NAME"}` when 2+ groups serve
  simultaneously.
- **`chaldea top`:** Press `Tab`, `]`, or `[` to switch the Flare Engine panel
  between concurrently serving groups. Pressing `m` (Models) only prompts to
  stop other running groups if their nodes overlap the target group.
- **Node-aware auxiliary GPU services (`[[service]]`):** Register ComfyUI or
  Docker/systemd microservices on specific Sparks (`node = "spark-3"`).
  Launching a Flare model on `spark-0 + spark-1` will not warn about ComfyUI on
  `spark-3`, and `POST /api/services/{id}/start|stop` + `/logs` operate over SSH
  automatically.
