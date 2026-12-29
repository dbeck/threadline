use std::path::Path;

use anyhow::Result;
use rusqlite::Connection;
use tokio::net::TcpListener;
use tokio::process::Command;

use super::proxy::{BIN, Proxy};

pub async fn record(root: &Path, origin: &TcpListener, raw: bool) -> Result<Proxy> {
    let mut cmd = Command::new(BIN);
    cmd.arg("record").arg("--store").arg(root).args([
        "--route",
        &format!("openai=127.0.0.1:0=http://{}", origin.local_addr()?),
    ]);
    if raw {
        cmd.arg("--raw");
    }
    Proxy::launch(&mut cmd).await
}

pub fn count(db: &Connection, table: &str) -> Result<i64> {
    Ok(db.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?)
}
