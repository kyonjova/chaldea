# Third-Party Licenses & Attributions

Chaldea itself is licensed under the MIT License (see `LICENSE` in the
repository root or release archive).

## Design & Protocol Attributions

- **NVIDIA HyperFlare Inference / Orbit (`NVIDIA/hyperflare-inference`):**
  Chaldea integrates with HyperFlare's CLI, Prometheus metrics, OpenAI
  endpoints, and Orbit wire protocol as an independent operator console.
- **Corona TUI (`chaldea top` palettes & dashboard inspiration):**
  The 9 built-in color palettes and compact flight-deck layout of `chaldea top`
  draw visual inspiration from Corona.

## Bundled Dependency Licenses

### Rust Workspace (`Cargo.toml`, `uplink/`, `gateway/`, `crates/chaldea-prism/`)
Direct dependencies are permissively licensed under MIT, Apache-2.0, ISC,
BSD-3-Clause, CDLA-Permissive-2.0 (`webpki-roots`), or Public Domain (bundled
SQLite), including:
- `axum`, `base64`, `bytes`, `clap`, `futures-util`, `getrandom`, `http`,
  `http-body`, `http-body-util`, `hyper`, `hyper-util`, `libc`, `rcgen`,
  `reqwest`, `rustls`, `rustls-pki-types`, `serde`, `serde_ignored`,
  `serde_json`, `sha2`, `tokio`, `tokio-rustls`, `tokio-stream`, `toml`,
  `toml_edit`, `tracing`, `tracing-subscriber` (MIT / Apache-2.0 / ISC)
- `hyper-rustls` (`gateway/` only) (`Apache-2.0 OR ISC OR MIT`)
- `rusqlite` (`gateway/` only) (MIT)
- Bundled SQLite C amalgamation via `libsqlite3-sys` (`gateway/` only) (Public Domain)
- `ring` (`Apache-2.0 AND ISC`, BoringSSL / ISC notices; full notices in
  [RING-BORINGSSL-ISC.txt](RING-BORINGSSL-ISC.txt))
- `webpki-roots` (`CDLA-Permissive-2.0`; full text in
  [CDLA-PERMISSIVE-2.0.txt](CDLA-PERMISSIVE-2.0.txt))

### Aurora (`aurora/package.json`, Node / SvelteKit)
Runtime and build dependencies are permissively licensed under MIT or ISC:
- `svelte`, `@sveltejs/kit`, `@sveltejs/adapter-node`, `tailwindcss`,
  `@tailwindcss/vite`, `vite`, `uplot` (MIT)
- `@lucide/svelte` (ISC)

## Bundled License Texts

- Apache License 2.0: [APACHE-2.0.txt](APACHE-2.0.txt)
- `ring` / BoringSSL / ISC notices: [RING-BORINGSSL-ISC.txt](RING-BORINGSSL-ISC.txt)
- Community Data License Agreement - Permissive - Version 2.0 (`webpki-roots`):
  [CDLA-PERMISSIVE-2.0.txt](CDLA-PERMISSIVE-2.0.txt)
