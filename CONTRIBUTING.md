# Contributing

Before opening a pull request, run what CI runs:

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps
```

- **Changes to I/O or its ordering** need a crash test. Check that the test
  fails without your change; a durability test that cannot fail proves nothing.
- **Performance changes** need `cargo bench` results from before and after, on
  the same machine.
- **Format changes** must bump the version constant in the affected module.
- **Significant design choices** get a short record in `docs/decisions/`.
- `unsafe` code is forbidden in this crate.

To release, update the version and `CHANGELOG.md`, then push a `vX.Y.Z` tag.
