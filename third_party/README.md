# Rama DNS compatibility bridge

Codex 0.171.0 uses Rama 0.3.0-alpha.4. Its published DNS crate requires
Hickory 0.25. The fork's Cargo path patch keeps the Rama API and moves the
resolver to Hickory 0.26.3, the protocol version already used by the Linux
sandbox.

Only the vendored crate's manifest and `src/hickory.rs` differ from its
published source. The adapter uses Hickory's updated runtime and resolver
configuration and extracts typed DNS answers. The existing infallible
builder remains available. `try_build` returns configuration errors.
The loopback tests in `codex-rs/network-proxy/tests/dns_compatibility.rs`
exercise the adapter.

`PROVENANCE.json` records the published crate checksum, original Git
revision, modified-file list and hashes of the vendored files. The original
MIT and Apache notices are included. Remove the path patch and its formatting
exclusions when a compatible upstream Rama release passes the focused checks,
then regenerate both the Cargo and Bazel locks.

The 0.171.0 workspace already pins the SQLx revision that supports
`libsqlite3-sys` 0.39.1. The SQLite WAL regression test lives in
`codex-rs/state/src/sqlite_tests.rs`.
