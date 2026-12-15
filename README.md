# Threadline

The [`threadline-store` crate](crates/store/README.md) stores capture data
and retrieves it by SHA-256. Its README includes a runnable example and
describes the on-disk format.

Build and test the workspace with Rust 1.89 or later and a C compiler.

```sh
cargo build --workspace --locked
cargo test --workspace --locked
```
