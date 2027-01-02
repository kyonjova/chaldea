# Fleet HyperFlare Update Helper (`chaldea-flare-update`)

User-owned helper script installed at `~/.local/bin/chaldea-flare-update` (mode `0755`, no `sudo` needed) on the controller and every peer Spark by `chaldea init` and kept identical across the fleet by `chaldea doctor --fix`.

## Two-Stage Atomic Rollout

When triggered via `POST /api/flare-update/start` (or **Aurora → System → Maintenance → Fleet HyperFlare Update**):

1. **SHA Pinning:** Controller resolves the target branch's exact commit SHA once via `git ls-remote` so every Spark builds the exact same revision (zero mid-rollout drift).
2. **Stage 1 (`build` — Parallel across all Sparks):** Fetches and checks out the pinned commit in `core_dir` (and `recipes_dir` / `diffusion_recipes_dir` when enabled), runs `cargo build --locked --release` for `flare` (`helios` + `flare-cli`) plus legacy standalone `selene-manager` on pre-v0.8.0 checkouts (HyperFlare v0.8.0+ folds `selene` into `flare selene`), and refreshes the enabled recipes `uv` environments with local `heliopause` + `ignition` overlays. If *any* Spark fails, the rollout halts before Stage 2 — **no `flare-agent` is restarted** and the fleet stays on its previous consistent version.
3. **Stage 2 (`install` — Peers first, controller last):** Atomically updates `~/.local/bin/flare` (and removes any stale checkout-local `~/.local/bin/selene` symlink on v0.8.0+, or updates it on older checkouts) and runs `flare agent install`.
4. **Stage 3 (`verify` — Fleet Parity Summary):** Probes every Spark for `core_sha`, `recipes_sha`, `diffusion_recipes_sha`, `flare --version`, `selene` status (`builtin`, `installed`, or `missing`), and `flare-agent.service` active status, confirming all nodes match.
