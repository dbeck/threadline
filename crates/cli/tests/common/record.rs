use std::path::Path;

use anyhow::Result;
use rusqlite::Connection;
use tokio::net::TcpListener;

use super::proxy::Proxy;

pub async fn record(root: &Path, origin: &TcpListener, raw: bool) -> Result<Proxy> {
    record_routes(root, &[origin], raw).await
}

pub async fn record_routes(root: &Path, origins: &[&TcpListener], raw: bool) -> Result<Proxy> {
    let mut urls = Vec::with_capacity(origins.len());
    for origin in origins {
        urls.push(format!("http://{}", origin.local_addr()?));
    }
    Proxy::record(root, &urls, raw).await
}

pub fn count(db: &Connection, table: &str) -> Result<i64> {
    Ok(db.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?)
}
