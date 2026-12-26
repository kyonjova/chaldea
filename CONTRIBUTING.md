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
cargo run -p chaldea-uplink -- --config-dir /tmp/chaldea-dev key new dev --scope admin
FAKE_FLARE_STATE=/tmp/chaldea-fake-state FAKE_FLARE_PERIOD=1 \
  cargo run -p chaldea-uplink -- --config-dir /tmp/chaldea-dev \
  uplink --flare "$PWD/uplink/tests/fake-flare"

# 2. Try `chaldea top` offline demo mode
cargo run -p chaldea-uplink -- top --demo

# 3. Run Aurora with its built-in 4-Spark simulator
pnpm --dir aurora install
pnpm --dir aurora dev:mock
```

## Before Opening a Pull Request

Run the full verification suite locally:

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked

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

## Release Process

Chaldea uses Semantic Versioning (`MAJOR.MINOR.PATCH`). Release notes and
history are maintained in two places:

- **`CHANGELOG.md`** is the canonical cumulative history for every release,
  grouped as Added / Changed / Fixed / Security with upgrade notes where
  needed. Move entries from `Unreleased` into a dated version section.
- **`docs/release-notes/vX.Y.Z.md`** is the short release-specific preamble
  (highlights, compatibility notes, and any upgrade notices). The release
  workflow injects the matching file into the GitHub Release body when the tag
  is published; GitHub also appends generated release notes.

Before tagging a release:

1. Run the full verification suite above and update the Rust/Aurora test
   counts in `README.md` and `TODO.md`.
2. Move `CHANGELOG.md` entries into the dated version section and add or
   update `docs/release-notes/vX.Y.Z.md`.
3. Set the same version in root `Cargo.toml` (`[workspace.package]`), the
   workspace packages (`chaldea-uplink`, `chaldea-prism`, `chaldea-gateway`) in
   root `Cargo.lock`, and `aurora/package.json`.
4. Commit, tag `vX.Y.Z`, and push the tag. The release workflow builds the
   `chaldea` and `chaldea-gateway` tarballs, publishes checksums and the Aurora
   container image, and creates the GitHub Release. Tags containing `-` are
   published as prereleases.

CI runs `.github/scripts/check-release-metadata.sh` on every push/PR and in
the release workflow's `verify` job. It checks that the version is identical
in root `Cargo.toml`, root `Cargo.lock` (`chaldea-uplink`, `chaldea-prism`,
`chaldea-gateway`), and `aurora/package.json`, that root `Cargo.toml`
`[profile.release]` sets `panic = "unwind"` with zero `[profile.*]` sections in
member manifests, that `chaldea-uplink` does not pull in `rusqlite` or
`libsqlite3-sys`, that `CHANGELOG.md` has a matching section, and (for tag
builds) that the tag is `v<version>` with a non-empty
`docs/release-notes/<tag>.md` file.
