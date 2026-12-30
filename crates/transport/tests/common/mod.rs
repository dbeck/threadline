use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

pub async fn listener() -> Result<TcpListener> {
    Ok(TcpListener::bind("127.0.0.1:0").await?)
}

pub struct Proxy {
    pub addr: SocketAddr,
    pub shutdown: oneshot::Sender<()>,
    pub task: JoinHandle<Result<()>>,
}

pub async fn start(upstream: SocketAddr) -> Result<Proxy> {
    let listener = listener().await?;
    let addr = listener.local_addr()?;
    let (shutdown, stopped) = oneshot::channel();
    let url = format!("http://{upstream}/base/").parse()?;
    let task = tokio::spawn(threadline_transport::serve_with_events(
        listener,
        url,
        threadline_transport::events::Protocol::Raw,
        async {
            let _ = stopped.await;
        },
        Default::default(),
    ));
    Ok(Proxy {
        addr,
        shutdown,
        task,
    })
}

pub async fn headers<R: AsyncRead + Unpin>(stream: &mut BufReader<R>) -> Result<String> {
    let mut result = String::new();
    loop {
        let mut line = String::new();
        ensure!(stream.read_line(&mut line).await? > 0, "incomplete headers");
        if line == "\r\n" {
            return Ok(result);
        }
        result.push_str(&line);
    }
}

pub async fn request(addr: SocketAddr, wire: &[u8]) -> Result<BufReader<TcpStream>> {
    let mut stream = TcpStream::connect(addr).await?;
    stream.write_all(wire).await?;
    Ok(BufReader::new(stream))
}

pub async fn chunked(stream: &mut BufReader<TcpStream>) -> Result<(Vec<u8>, String)> {
    let mut body = Vec::new();
    loop {
        let mut line = String::new();
        stream.read_line(&mut line).await?;
        let size = usize::from_str_radix(line.trim(), 16)?;
        if size == 0 {
            return Ok((body, headers(stream).await?));
        }
        let offset = body.len();
        body.resize(offset + size, 0);
        stream.read_exact(&mut body[offset..]).await?;
        let mut crlf = [0; 2];
        stream.read_exact(&mut crlf).await?;
        ensure!(crlf == *b"\r\n", "invalid chunk terminator");
    }
}

pub async fn bounded(work: impl Future<Output = Result<()>>) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(8), work)
        .await
        .context("loopback exchange stalled")?
}
