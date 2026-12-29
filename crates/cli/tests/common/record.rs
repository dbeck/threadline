use std::path::Path;

use anyhow::Result;
use rusqlite::Connection;
use tokio::net::TcpListener;
use tokio::process::Command;

use super::proxy::{BIN, Proxy};

pub async fn record(root: &Path, origin: &TcpListener, raw: bool) -> Result<Proxy> {
    record_routes(root, &[origin], raw).await
}

pub async fn record_routes(root: &Path, origins: &[&TcpListener], raw: bool) -> Result<Proxy> {
    let mut cmd = Command::new(BIN);
    cmd.arg("record").arg("--store").arg(root);
    for origin in origins {
        cmd.arg("--route").arg(format!(
            "openai=127.0.0.1:0=http://{}",
            origin.local_addr()?
        ));
    }
    if raw {
        cmd.arg("--raw");
    }
    Proxy::launch_routes(&mut cmd, origins.len()).await
}

pub fn count(db: &Connection, table: &str) -> Result<i64> {
    Ok(db.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?)
}
