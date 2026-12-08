# ComfyUI Setup & Server Manager for Chaldea

Packaged scripts for installing and operating ComfyUI alongside HyperFlare on
DGX Spark (GB10 / `sm_121`) or general CUDA Linux nodes.

## Files

- `comfy-setup.sh` — Idempotent `uv`-based installer (Python 3.13, CUDA 13.0
  PyTorch pinned via constraints, SageAttention 2++/3 source build — skipped
  automatically when already installed unless `--rebuild-sage` is passed —
  curated custom nodes, and preconfigured `user/__manager/config.ini` with
  `use_uv = True`).
- `comfy` — Lightweight server manager (`start`, `stop`, `restart`, `update`,
  `attach`, `status`) using `setsid` process groups and `comfyui.pid`/`comfyui.log`.

## Quick Install

```bash
chmod +x comfy comfy-setup.sh
./comfy-setup.sh --dir ~/ComfyUI --port 7676
```

If you store models/inputs/outputs on shared or external storage (e.g. an NVMe
or NFS mount containing `models/`, `input/`, and `output/`):

```bash
./comfy-setup.sh --dir ~/ComfyUI --storage-dir /mnt/comfy-storage --port 7676
```

`comfy-setup.sh` installs `~/.local/bin/comfy` and writes `~/.config/comfy/env`
so `comfy start` works from any shell without repeating env vars.

Or run `chaldea init` interactively — it can install `comfy` + ComfyUI and wire
`[comfy]` into `~/.config/chaldea/uplink.toml` automatically.

## Wiring into Chaldea (`uplink.toml`)

Single-node controller shorthand (`[comfy]`):

```toml
[comfy]
url = "http://127.0.0.1:7676"
start = ["/home/operator/.local/bin/comfy", "start"]
stop = ["/home/operator/.local/bin/comfy", "-y", "stop"]
log = "/home/operator/ComfyUI/comfyui.log"
pid_file = "/home/operator/ComfyUI/comfyui.pid"
```

Multi-node (one ComfyUI per Spark via `[[service]]`):

```toml
[[service]]
id = "comfy-spark-1"
name = "ComfyUI (spark-1)"
kind = "comfy"
driver = "command"
category = "media"
node = "spark-1"
url = "http://192.0.2.12:7676"
start = ["comfy", "start"]
stop = ["comfy", "-y", "stop"]
log = "/home/operator/ComfyUI/comfyui.log"
warn_on_flare_overlap = true
```
