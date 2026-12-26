# Models, Preview Plan & Ignition Builds

Download published FLARE cores onto fast local NVMe, inspect supported
`reasoning_effort` levels, preview memory budgets before launch, and build
custom cores with single- or multi-node Ignition.

## Prerequisites

- Uplink + Aurora running with `[topology]` and `[catalog]` configured in
  `uplink.toml`.
- For Ignition builds: `hyperflare-recipes` and `ignition` installed on the
  participating Sparks (configured automatically by `[flare_update]`).

---

## Step 1: Understand Two-Tier Storage

Configure `[catalog]` in `uplink.toml` (or **System → Settings → Catalog**):

| Tier | Config Key | Default Path | Purpose |
|---|---|---|---|
| **Cold / Shared** | `models_dir` | `/mnt/models` | Large raw Hugging Face source checkpoints used as Ignition inputs (NFS/NAS is fine) |
| **Hot / Local NVMe** | `cores_dir` | `~/hyperflare/flare-cores` | Prepared FLARE cores served by HyperFlare (local NVMe avoids NFS weight streaming) |
| **Flare Native Cache** | `paths.core_cache` | `~/.cache/flare/cores` | Cores pulled via `flare download` / `flare orbit push` |

---

## Step 2: Download & Inspect Published FLARE Cores

1. Open Aurora **Catalog → FLARE Cores**.
2. Browse configured HF organizations or paste any Hugging Face FLARE repo URL
   into the **Pre-Download Inspector** (`Inspect Core`) to check architecture,
   file sizes, and recommended run flags before downloading.
3. Click **Download** on a variant matching your cluster platform (for example
   `gb10`). FLARE cores automatically target `cores_dir` (local NVMe).
4. Once cached locally, click **Specs** on any variant row to run offline
   `flare inspect --frontend --json` without loading weights into VRAM. This
   shows:
   - Declared `reasoning_effort` values and default level
   - Available deployments (for multi-deployment cores, switch deployments in
     the inline selector)
   - Reasoning parser and speech metadata

---

## Step 3: Preview a Serving Plan & Launch a Group

1. Open Aurora **Models → Launch / Build** to open the Command Builder.
2. Pick your core (local NVMe, Flare cache, or shared mount), select target
   nodes (Chaldea automatically computes valid adjacent pairs/chains/rings for
   your `[topology]`), and adjust optional flags:
   - **Memory limit (`--memory-limit`):** Accepts absolute bytes (`96G`),
     headroom reserved for OS/co-resident workloads (`-16G`), fraction
     (`0.85`), or `greedy`.
   - **Core parameters (`--core-parameter`):** Add repeatable `NAME=VALUE`
     runtime parameters (e.g., audio/vision/scheduler knobs).
   - **Sleep & Wake:** Configure `--sleep-on-idle`, `--sleep-on-idle-level`
     (`auto` selects level 2 on GB10 unified memory; level 1 is discrete-GPU
     only), and `--wake-on-request`.
   - **Direct browser access (`--allow-origin`):** Only needed if browsers talk
     directly to Helios `:7777` instead of Uplink `:7979`.
3. For single-host (`TP1`) launches, click **Preview Plan** before launching:
   - Runs offline `flare plan CORE --offline --json` on the target Spark
     without starting a server or touching trust stores.
   - Displays the selected deployment, rejected candidate reasons, memory class
     (`integrated` / `discrete`), per-rank pool bytes, estimated concurrency
     (and concurrency-limiting reason), and device/host KV token budgets.
4. Click **Launch** (enable **Persistent** to save the group for switching,
   hotswapping, and `flare orbit ls`).

---

## Step 4: Build a Custom FLARE Core With Ignition

1. Open **Catalog → Ignition Recipes**.
2. Download the source checkpoint to `models_dir` (`/mnt/models`) if it is not
   already present.
3. Optional: run the **Ignition Validator** card to verify the checkpoint
   architecture (including native Diffusers `model_index.json` pipelines) and
   check TP/VRAM fit.
4. Click **Ignite** on a recipe, choose TP size (`TP1` single-node or `TP2`/`TP4`
   multi-node), pick free Sparks (multiple disjoint builds such as `2× TP2`
   can run concurrently), and start the build.
   - For multi-node builds (`TP > 1`) on HyperFlare `v0.7.10+`, Uplink
     automatically generates an ephemeral mode-`0600` checkpoint rendezvous
     token, stages it over SSH `stdin` to every participating Spark, passes
     `--checkpoint-token-file`, and deletes every copy on finish or cancel.
5. Watch live per-rank logs in the Ignition slot card. When finished, push or
   relocate cores under **Catalog → Storage & Downloads** (every destructive
   delete/relocate shows a dry-run preview first).

---

## Common Pitfalls

- **`Preview Plan` disabled or returns `400`:** `flare plan` is single-host
  only; select a single Spark (`TP1`) to preview plans.
- **Ring topology rejects `spark-0,spark-2`:** On a 4-Spark ring, diagonal
  nodes have no direct ConnectX-7 cable. Pick adjacent pairs (`spark-0,spark-1`
  or `spark-2,spark-3`) or check `GET /api/cluster/placements?tp=2`.
- **Multi-node Ignition fails handshake (`PROTOCOL 7`):** Every participating
  Spark must run the same HyperFlare/Ignition version. Run **Fleet HyperFlare
  Update** (see [Fleet Maintenance](fleet-maintenance.md)) to bring all Sparks
  into parity first.
- **Legacy `qwen38` / `step5` / `kimi3` core fails to load on post-`v0.7.11`
  HyperFlare:** Upstream removed automatic load-time chat-template mark
  patches; rebuild or pull an annotated core.

For fabric topology details and shared mount tuning, see
[docs/multi-node.md](../multi-node.md).
