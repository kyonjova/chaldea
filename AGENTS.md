# AGENTS.md — Contributor & Coding-Agent Guide for Chaldea

Concise architecture, build/test commands, and invariants for humans and coding
agents working in this repository.

## Repository Layout

- **`Cargo.toml` / `Cargo.lock`** — Root virtual Rust 2024 workspace (`resolver = "3"`) managing `crates/chaldea-prism`, `uplink`, and `gateway`, plus shared workspace dependencies and `[profile.release]`.
- **`crates/chaldea-prism/`** — Pure protocol library (`chaldea-prism`) shared by Uplink and Gateway (`http` and `serde` only, plus `serde_json` dev-dependency; zero async runtime or database dependencies) for header classification, proto3 wire inspection, gRPC framing, and multipart model rewriting.
- **`gateway/`** — Standalone Rust inference gateway crate (`chaldea-gateway` binary and `chaldea_gateway` library) backed by bundled `rusqlite`.
- **`uplink/`** — Rust 2024 crate (`chaldea-uplink` package, `chaldea` binary; never depends on `rusqlite` or `libsqlite3-sys`):
  - `src/api/` — Axum HTTP/SSE control & telemetry server (`:7575`, explicit route scope table via `define_protected_routes!`).
  - `src/openai/` — Dedicated OpenAI-compatible inference router (`:7979`, zero `/api/*` control routes): streaming LLM completions, `/v1/images/*`, sticky async `/v1/videos*` + `Range` streaming, dormant saved-group hotswap, standalone per-group idle auto-unload.
  - `src/control/` — Single-flight cluster operations (`start`, `stop`, `switch`, `fleet_down`, ComfyUI/service lifecycle, graceful drain, cancellation, restart-safe `last-operation.json`).
  - `src/catalog/` — Recipe/core catalog, content-addressed core fingerprinting, download/relocate jobs, and single/multi-node parallel `IgnitionPool`.
  - `src/maint/` & `src/flare_update/` — Fleet OS/firmware updates, decoupled reboot/shutdown with `boot_id` verification, atomic two-stage HyperFlare builds.
  - `src/services.rs`, `src/workload.rs`, `src/quiet_hours.rs`, `src/ups.rs` — Multi-node `[[service]]` registry (`comfy`, `http`, `tcp`), unified workload snapshot, Quiet Hours scheduler, and read-only NUT UPS monitor.
  - `src/prom.rs`, `src/orbit.rs`, `src/ssh.rs`, `src/sys.rs`, `src/metrics.rs` — Rank-0 `/v1/models` + Prometheus scraping, native Orbit v7/v6 wire fallback, SSH ControlMaster peer telemetry, NVML/RDMA metrics.
  - `src/tui/` — `chaldea top` terminal cockpit (raw ANSI, 9 Corona themes, interactive modals, live SSE logs).
  - `src/init/`, `src/cli.rs`, `src/self_update.rs`, `src/proc_runner.rs` — Setup wizard, doctor, backup/restore, CLI subcommands, process-group runner (`ProcessGroupGuard`).
- **`aurora/`** — SvelteKit 2 + Svelte 5 (runes) + Tailwind CSS v4 + uPlot web cockpit (`@sveltejs/adapter-node`):
  - `src/lib/server/` — Server-side Uplink proxy (`uplink.ts`), scrypt session auth (`auth.ts`), NUT/webhook power controller (`power.ts`, `nut.ts`), full mock backend (`mock.ts`, `mock-fixtures.ts`).
  - `src/lib/stores/cluster.svelte.ts` — Live 1 Hz SSE telemetry store & history buffers.
  - `src/lib/api.ts`, `src/lib/sse.ts`, `src/lib/format.ts`, `src/lib/types.ts` — Shared client fetch, managed EventSource/job stream helpers, and wire types.
  - `src/routes/` & `src/lib/components/` — Overview, Models, Services, Catalog (Cores, Recipes, Ignition, Downloads/Storage), Benchmarks, System (Maintenance, Quiet Hours, UPS, Doctor/Tools/Audit/Config), and Gateway.
- **`docs/`** — Authoritative specs (`api.md`, `design.md`, `gateways.md`, `operations.md`, `multi-node.md`, `aux-services.md`, `orca-server.md`, `comfyui.md`).

## Verification Commands

Always run all checks before committing:

```sh
# Rust workspace (uplink, crates/chaldea-prism, gateway)
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked

# Aurora (SvelteKit / TypeScript)
pnpm --dir aurora check
pnpm --dir aurora test
pnpm --dir aurora build
```

Offline development without a Spark cluster:
- Uplink mock cluster: `FAKE_FLARE_STATE=/tmp/fake-flare cargo run -p chaldea-uplink -- uplink --flare "$PWD/uplink/tests/fake-flare"`
- TUI demo: `cargo run -p chaldea-uplink -- top --demo`
- Aurora mock UI: `pnpm --dir aurora dev:mock`

## Core Invariants (Do Not Violate)

1. **No blocking locks across `.await`:** Never hold a `std::sync::MutexGuard` across an `.await` point. Keep lock scopes minimal and consistent (`FleetLease` → subsystem mutex).
2. **Explicit route scope classification:** Every new `/api/*` route MUST be declared through `define_protected_routes!` with explicit `Read`, `Control`, or `Admin` scope (enforced by unit test `every_registered_route_has_explicit_scope_classification`).
3. **Listener isolation:** The `:7979` OpenAI router (`src/openai/`) MUST never expose `/api/*` control routes, and `ServiceKind::Tcp` MUST never be advertised or proxied on `:7979`.
4. **HTTP service-registration boundaries:** Over HTTP (`allow_command_driver = false`), `driver = "command"` and `driver = "systemd"` with `systemd_user = false` MUST always be rejected with `400`.
5. **Safe subprocess & SSH execution:** Never interpolate untrusted paths, IDs, or flags into shell strings. Validate identifiers strictly and pass remote SSH arguments as single-quoted positional parameters or fixed allowlisted commands. Use `proc_runner::ProcessGroupGuard` for kill-on-timeout/cancel cleanup.
6. **File & secret hygiene:** Persisted state directories use mode `0700` and state/credential/key files use mode `0600` written atomically (`write_atomic_*`). Never leak tokens, API keys, or private key paths in `/api/config`, logs, or errors.
7. **`panic = "unwind"` in release builds:** Keep `panic = "unwind"` in root `Cargo.toml` `[profile.release]` (and define zero `[profile.*]` sections in member manifests, which Cargo ignores) so `spawn_supervised` can catch background-task panics and restart them cleanly.
8. **Aurora proxy headers are opt-in:** Never bake `PROTOCOL_HEADER`, `HOST_HEADER`, or `ADDRESS_HEADER` into `aurora/Dockerfile`; `isRequestHttps()` and client-IP extraction MUST only trust forwarded headers when their corresponding env vars are explicitly configured.
9. **API + Mock + Docs parity:** When changing any Uplink HTTP/SSE endpoint or wire type, update `aurora/src/lib/types.ts`, `aurora/src/lib/server/mock.ts`, and `docs/api.md` in the same change.
10. **Privacy & standalone prose:** Use only RFC 5737 example IPs (`192.0.2.x`, `198.51.100.x`, `203.0.113.x`) and generic node names (`spark-0`..`spark-3`) in docs, examples, and tests. Write docs, comments, and commits as standalone present-state prose without referencing private chat history or temporary review artifacts.
