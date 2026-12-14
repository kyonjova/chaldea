# Contributing to Chaldea

Thank you for contributing to Chaldea! Both `uplink/` (Rust 2024) and `aurora/`
(SvelteKit 2 / TypeScript) can be developed and tested locally without physical
DGX Spark hardware.

## Prerequisites

- **Rust** stable toolchain with `rustfmt` and `clippy` (edition 2024)
- **Node.js** 22+ and **pnpm** `12.26.0` (via `corepack enable`)

## Local Development Without a Cluster

```sh
# 1. Run Uplink against the built-in fake-flare simulator
cargo run --manifest-path uplink/Cargo.toml -- --config-dir /tmp/chaldea-dev key new dev --scope admin
FAKE_FLARE_STATE=/tmp/chaldea-fake-state FAKE_FLARE_PERIOD=1 \
  cargo run --manifest-path uplink/Cargo.toml -- --config-dir /tmp/chaldea-dev \
  uplink --flare "$PWD/uplink/tests/fake-flare"

# 2. Try `chaldea top` offline demo mode
cargo run --manifest-path uplink/Cargo.toml -- top --demo

# 3. Run Aurora with its built-in 4-Spark simulator
pnpm --dir aurora install
pnpm --dir aurora dev:mock
```

## Before Opening a Pull Request

Run the full verification suite locally:

```sh
cargo fmt --manifest-path uplink/Cargo.toml --check
cargo clippy --manifest-path uplink/Cargo.toml --all-targets -- -D warnings
cargo test --manifest-path uplink/Cargo.toml

pnpm --dir aurora check
pnpm --dir aurora test
pnpm --dir aurora build
```

### Guidelines

- **Keep changes focused:** One logical feature or fix per pull request, with
  unit or integration tests covering new behavior and edge cases.
- **Maintain contract parity:** If you add or change an Uplink API route or
  payload field, update `docs/api.md`, `aurora/src/lib/types.ts`, and
  `aurora/src/lib/server/mock.ts` together.
- **Follow architecture & security invariants:** See [AGENTS.md](AGENTS.md) for
  locking, route-scope, SSH argument, and reverse-proxy header rules.
- **No private infrastructure data:** Use RFC 5737 documentation IPs
  (`192.0.2.x`, `198.51.100.x`, `203.0.113.x`) and generic node names
  (`spark-0`..`spark-3`) in examples, fixtures, and tests.
- **Standalone commit messages & docs:** Write clear present-state descriptions
  that make sense without external context (conventional prefixes such as
  `feat(...)`, `fix(...)`, `docs(...)`, `chore(...)` are preferred).
