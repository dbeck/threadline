use std::path::PathBuf;

use anyhow::{Context, Result, ensure};
use threadline_store::Store;

fn main() -> Result<()> {
    let root = PathBuf::from(
        std::env::args_os()
            .nth(1)
            .context("usage: round_trip STORE_DIR")?,
    );
    let store = Store::open(&root)?;
    let hash = store.put("text", b"hello")?;
    ensure!(store.put("text", b"hello")? == hash, "digest changed");
    drop(store);

    let store = Store::open(&root)?;
    ensure!(
        store.get(&hash)? == b"hello",
        "round trip changed the content"
    );
    println!("{hash}");
    Ok(())
}
