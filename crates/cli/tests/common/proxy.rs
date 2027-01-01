use std::net::SocketAddr;
use std::path::Path;
use std::process::{Command, Stdio};

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OpenFlags};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command as AsyncCommand};

pub const BIN: &str = env!("CARGO_BIN_EXE_threadline");

pub struct Proxy {
    pub child: Child,
    pub addresses: Vec<SocketAddr>,
}

impl Proxy {
    pub async fn record(root: &Path, urls: &[String], raw: bool) -> Result<Self> {
        let routes: Vec<_> = urls.iter().map(|url| ("openai", url.clone())).collect();
        Self::record_protocols(root, &routes, raw, None).await
    }

    pub async fn record_protocols(
        root: &Path,
        routes: &[(&str, String)],
        raw: bool,
        inline_thinking: Option<&str>,
    ) -> Result<Self> {
        let mut cmd = AsyncCommand::new(BIN);
        cmd.arg("proxy").arg("--store").arg(root);
        for (protocol, url) in routes {
            let prefix = if protocol.is_empty() { "" } else { "=" };
            cmd.arg("--route")
                .arg(format!("{protocol}{prefix}127.0.0.1:0={url}"));
        }
        if raw {
            cmd.arg("--raw");
        }
        if let Some(mode) = inline_thinking {
            cmd.args(["--inline-thinking", mode]);
        }
        Self::launch_routes(&mut cmd, routes.len()).await
    }

    pub async fn launch_routes(cmd: &mut AsyncCommand, routes: usize) -> Result<Self> {
        Ok(Self::launch(cmd, routes, false).await?.0)
    }

    /// With `ui`, the browser starts too, and its address is returned.
    pub async fn launch(cmd: &mut AsyncCommand, routes: usize, ui: bool) -> Result<(Self, String)> {
        let mut child = cmd
            .kill_on_drop(true)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()?;
        let mut log = BufReader::new(child.stderr.take().unwrap());
        let mut addresses = Vec::with_capacity(routes);
        for _ in 0..routes {
            let mut line = String::new();
            ensure!(
                log.read_line(&mut line).await? > 0,
                "missing listener address"
            );
            addresses.push(
                line.trim()
                    .strip_prefix("Listening on ")
                    .with_context(|| line.clone())?
                    .parse()?,
            );
        }
        let mut browser = String::new();
        if ui {
            log.read_line(&mut browser).await?;
            browser = browser
                .trim()
                .strip_prefix("captured-data browser: http://")
                .with_context(|| browser.clone())?
                .to_owned();
        }
        ensure!(
            log.buffer().is_empty(),
            "unexpected output after listener addresses"
        );
        child.stderr = Some(log.into_inner());
        Ok((Self { child, addresses }, browser))
    }

    pub async fn request(&self, wire: &[u8]) -> Result<BufReader<TcpStream>> {
        request_at(self.addresses[0], wire).await
    }

    pub fn interrupt(&self) -> Result<()> {
        ensure!(
            Command::new("kill")
                .args([
                    "-INT",
                    &self.child.id().context("proxy exited")?.to_string()
                ])
                .status()?
                .success(),
            "signal failed"
        );
        Ok(())
    }

    pub async fn stop(self) -> Result<()> {
        self.interrupt()?;
        let output = self.child.wait_with_output().await?;
        ensure!(
            output.status.success() && output.stderr.is_empty(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        Ok(())
    }
}

pub async fn request_at(address: SocketAddr, wire: &[u8]) -> Result<BufReader<TcpStream>> {
    let mut socket = TcpStream::connect(address).await?;
    socket.write_all(wire).await?;
    Ok(BufReader::new(socket))
}

pub async fn headers(peer: &mut BufReader<TcpStream>) -> Result<String> {
    let mut result = String::new();
    loop {
        let mut line = String::new();
        ensure!(peer.read_line(&mut line).await? > 0, "incomplete headers");
        if line == "\r\n" {
            return Ok(result);
        }
        result.push_str(&line);
    }
}

pub async fn read_chunk(peer: &mut BufReader<TcpStream>) -> Result<Vec<u8>> {
    let mut line = String::new();
    peer.read_line(&mut line).await?;
    let size = usize::from_str_radix(line.trim().split(';').next().unwrap_or(""), 16)?;
    if size == 0 {
        headers(peer).await?;
        return Ok(Vec::new());
    }
    let mut bytes = vec![0; size];
    peer.read_exact(&mut bytes).await?;
    let mut end = [0; 2];
    peer.read_exact(&mut end).await?;
    ensure!(&end == b"\r\n", "missing chunk delimiter");
    Ok(bytes)
}

pub async fn peer(origin: &TcpListener) -> Result<BufReader<TcpStream>> {
    let mut peer = BufReader::new(origin.accept().await?.0);
    headers(&mut peer).await?;
    Ok(peer)
}

pub fn db(root: &Path) -> Result<Connection> {
    Ok(Connection::open_with_flags(
        root.join("store.db"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?)
}

pub fn exchange(root: &Path, command: &str) -> Command {
    let mut cmd = Command::new(BIN);
    cmd.arg("--store").arg(root).args(["exchange", command]);
    cmd
}

pub fn listed(root: &Path, path: &str) -> Result<Vec<String>> {
    let output = exchange(root, "list").output()?;
    ensure!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stderr.is_empty());
    String::from_utf8(output.stdout)?
        .lines()
        .map(|line| line.split('\t').map(str::to_owned).collect::<Vec<_>>())
        .find(|fields| fields[3] == path)
        .with_context(|| format!("no exchange for {path}"))
}

pub fn check_content(
    root: &Path,
    id: &str,
    direction: &str,
    expected: &[u8],
    complete: bool,
    flags: &[&str],
) -> Result<()> {
    let mut cmd = exchange(root, "content");
    cmd.args(flags);
    cmd.args(["--exchange-id", id, "--direction", direction]);
    let output = cmd.output()?;
    if complete {
        assert!(output.status.success(), "{output:?}");
        assert!(output.stderr.is_empty());
        assert_eq!(output.stdout, expected);
    } else {
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        assert!(String::from_utf8(output.stderr)?.contains(direction));
        let partial = cmd.arg("--allow-partial").output()?;
        assert!(partial.status.success(), "{partial:?}");
        assert_eq!(partial.stdout, expected);
        assert_eq!(
            String::from_utf8(partial.stderr)?,
            format!("exchange {id} {direction} body is incomplete; returning observed prefix\n")
        );
    }
    Ok(())
}
