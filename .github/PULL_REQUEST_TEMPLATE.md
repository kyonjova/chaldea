## Summary

- What changed and why?

## Verification

- [ ] `cargo fmt --manifest-path uplink/Cargo.toml --check`
- [ ] `cargo clippy --manifest-path uplink/Cargo.toml --all-targets -- -D warnings`
- [ ] `cargo test --manifest-path uplink/Cargo.toml`
- [ ] `pnpm --dir aurora check && pnpm --dir aurora test && pnpm --dir aurora build`
- [ ] Updated `docs/api.md`, `aurora/src/lib/types.ts`, and `aurora/src/lib/server/mock.ts` (if API/wire contracts changed)
- [ ] Verified no secrets, private IPs, or personal hostnames were introduced
