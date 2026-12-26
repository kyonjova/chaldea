# Third-Party Licenses & Attributions

Chaldea itself is licensed under the [MIT License](../LICENSE).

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
BSD-3-Clause, MPL-2.0 (`webpki-roots`), or Public Domain (bundled SQLite),
including:
- `axum`, `base64`, `bytes`, `clap`, `futures-util`, `getrandom`, `http`,
  `http-body`, `http-body-util`, `hyper`, `hyper-util`, `libc`, `rcgen`,
  `reqwest`, `rustls`, `rustls-pki-types`, `serde`, `serde_ignored`,
  `serde_json`, `sha2`, `tokio`, `tokio-rustls`, `tokio-stream`, `toml`,
  `toml_edit`, `tracing`, `tracing-subscriber` (MIT / Apache-2.0)
- `rusqlite` (`gateway/` only) (MIT)
- Bundled SQLite C amalgamation via `libsqlite3-sys` (`gateway/` only) (Public Domain)
- `ring` (ISC / OpenSSL / BoringSSL permissive license)
- `webpki-roots` (MPL-2.0)

### Aurora (`aurora/package.json`, Node / SvelteKit)
Runtime and build dependencies are permissively licensed under MIT or ISC:
- `svelte`, `@sveltejs/kit`, `@sveltejs/adapter-node`, `tailwindcss`,
  `@tailwindcss/vite`, `vite`, `uplot` (MIT)
- `@lucide/svelte` (ISC)

The full Apache License 2.0 text is included in [APACHE-2.0.txt](APACHE-2.0.txt).
