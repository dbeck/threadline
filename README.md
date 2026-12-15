# Threadline

The [`threadline-store` crate](crates/store/README.md) stores capture data
and retrieves it by SHA-256. Its README includes a runnable example and
describes the on-disk format.

Build and test the workspace with Rust 1.89 or later and a C compiler.

```sh
cargo build --workspace --locked
cargo test --workspace --locked
```

## Verify a capture

To check a completed or copied capture, run the built executable from the
workspace root with the directory containing `store.db` and `blobs/`.

```sh
target/debug/threadline --store ./capture store verify
```

The command opens the database read-only and checks each indexed file's path,
codec, size, and SHA-256 digest. The check covers files listed in the blob index.

| Exit code | Output |
| --- | --- |
| 0 | The number of verified indexed blobs on stdout. An empty index reports zero. |
| 1 | Store errors or damaged blobs on stderr. Blob problems are listed in digest order. |
| 2 | A command-line usage error on stderr. |
