# Threadline storage

`threadline-store` is a Rust library for storing bytes in a Threadline capture
directory and reading them back by SHA-256. SQLite is bundled with the crate.

```rust
use threadline_store::Store;

fn main() -> anyhow::Result<()> {
    let store = Store::open("capture")?;
    let hash = store.put("text", b"hello")?;
    assert_eq!(store.get(&hash)?, b"hello");
    Ok(())
}
```

A `Store` holds the exclusive `writer.lock` until the handle is dropped.
`put` returns the lowercase hex digest of the exact bytes. Identical bytes
share one file and keep their first recorded kind. `get` checks the index
entry, byte count, and digest before returning the bytes.

## Run the example

With Rust 1.89 or later and a C compiler, run these commands from the workspace root.
The example writes the same bytes twice, reopens the store, and prints
`2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824`.

```sh
store_dir=$(mktemp -d)
cargo run --locked -p threadline-store --example round_trip -- "$store_dir"
```

## Disk layout

Every store has the same tables and indexes in `store.db`. Opening a store
that differs, or has another schema version, returns an error and leaves its
data unchanged.

A blob with a hash beginning in `2cf2` lives at `blobs/2c/f2/<hash>`. The
`blob` table records the path relative to `blobs/`, the kind, byte count, and
codec (`none`).

Each row in the `step` table identifies a recorded occurrence and can reference
its content by hash. Use `read_step_content(root, reference)` to read the
verified bytes for one recorded step, or `search_steps` to find steps whose
content contains a text. The `session` table records when each session started
and received its last request. `list_sessions` returns both with the number of
turns. The `turn` table records each turn’s owning session, sequence, kind,
status, and timing. `list_turns` reads these rows across sessions or for one
session.
The `context_entry` table links an opening context step to the occurrences it recalls.
`turn_context_by_id` returns those entries in position order with their target references.

The `section` table stores occurrences owned by a step. `turn_sections_by_id` lists
the sections attached to the opening context, and `read_section_content` reads
the verified bytes for a section reference.

`ConversationStore` records parsed conversations in these tables. It can also
retain the original transport events in the `event` table.

The writer places a complete file under `tmp/`, then publishes it at its hash
path before inserting the index row. If registration fails, repeating the put
verifies the existing file and registers it. A damaged file or inconsistent
index entry produces an error.
