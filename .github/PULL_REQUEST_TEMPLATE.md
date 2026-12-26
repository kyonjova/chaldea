## Summary

- What changed and why?

## Verification

- [ ] `cargo fmt --all -- --check`
- [ ] `cargo clippy --workspace --all-targets --locked -- -D warnings`
- [ ] `cargo test --workspace --locked`
- [ ] `pnpm --dir aurora check && pnpm --dir aurora test && pnpm --dir aurora build`
- [ ] Updated `docs/api.md`, `aurora/src/lib/types.ts`, and `aurora/src/lib/server/mock.ts` (if API/wire contracts changed)
- [ ] Verified no secrets, private IPs, or personal hostnames were introduced
