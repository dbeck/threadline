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

## Read the content of a step

List up to 20 steps with a content hash, newest first. Each line identifies
one occurrence. Steps with the same timestamp are ordered by step ID, and
steps with unknown timestamps come last.

```sh
target/debug/threadline --store ./capture step list
```

Copy one reference into `step content` to extract its verified bytes. Single
quotes preserve the dollar sign.

```sh
target/debug/threadline --store ./capture step content '$Prose:00000000-044c-7de3-a903-022c8be51523:2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824'
```

The command opens the capture read-only and checks all three fields against
one recorded step. On success it writes the verified bytes to stdout exactly
as stored, including binary content. A lookup or integrity error leaves stdout
empty, prints the error on stderr, and exits with code 1. Usage errors exit
with code 2. New stores start with an empty step table. Putting a blob stores
its bytes without recording a step. SQLite may create `store.db-wal` and `store.db-shm`
when a reader opens a database configured for write-ahead logging.
