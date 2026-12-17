use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command as AsyncCommand};
use tokio_rustls::{TlsAcceptor, rustls};

const BIN: &str = env!("CARGO_BIN_EXE_threadline");

#[tokio::test]
async fn rejects_an_ineligible_store_before_binding_the_listener() -> Result<()> {
    let root = tempfile::tempdir()?;
    drop(threadline_store::Store::open(root.path())?);
    let occupied = TcpListener::bind("127.0.0.1:0").await?;
    for listen in ["127.0.0.1:0".parse()?, occupied.local_addr()?] {
        let output = tokio::time::timeout(
            Duration::from_secs(5),
            AsyncCommand::new(BIN)
                .arg("--store")
                .arg(root.path())
                .args(["proxy", "--route", &format!("{listen}=http://localhost:1")])
                .kill_on_drop(true)
                .output(),
        )
        .await??;
        assert_eq!(output.status.code(), Some(1));
        let diagnostic = String::from_utf8(output.stderr)?;
        assert!(
            diagnostic.contains("capture requires a new directory"),
            "{diagnostic}"
        );
        assert!(!diagnostic.contains("Listening on"), "{diagnostic}");
        assert!(!diagnostic.contains("bind proxy listener"), "{diagnostic}");
    }
    Ok(())
}

#[test]
fn validates_proxy_arguments_without_touching_the_store_or_binding() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let root = directory.path().join("absent");
    let path = root.to_str().unwrap();
    let occupied = std::net::TcpListener::bind("127.0.0.1:0")?;
    let route = format!("{}=http://localhost:1", occupied.local_addr()?);
    for args in [
        vec!["proxy"],
        vec!["proxy", "--route", &route, "--route", &route],
        vec!["proxy", "--route", "http://localhost"],
        vec!["proxy", "--route", "=http://localhost"],
        vec!["proxy", "--route", "127.0.0.1:0="],
        vec!["proxy", "--route", "localhost:xxx=http://localhost"],
        vec!["proxy", "--route", "127.0.0.1:0=https://localhost:xxx"],
        vec!["proxy", "--route", "127.0.0.1:0=https://secret@example.com"],
        vec![
            "proxy",
            "--listen",
            "127.0.0.1:0",
            "--upstream",
            "http://localhost",
        ],
        vec!["proxy", "--route", &route, "--upstream", "http://localhost"],
        vec!["--store", path, "proxy", "--route", "invalid"],
        vec!["proxy", "--route", "invalid", "--store", path],
    ] {
        let output = Command::new(BIN).args(&args).output()?;
        assert_eq!(output.status.code(), Some(2), "{args:?}");
        assert!(output.stdout.is_empty());
        let error = String::from_utf8(output.stderr)?;
        assert!(error.contains("Usage:"), "{error}");
        assert!(!error.contains("secret"));
    }
    let output = Command::new(BIN)
        .args(["proxy", "--route", &route])
        .output()?;
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert!(!root.exists());
    Ok(())
}

async fn launch(url: &str, ca: Option<&Path>) -> Result<(Child, String)> {
    let mut command = AsyncCommand::new(BIN);
    command
        .args(["proxy", "--route", &format!("127.0.0.1:0={url}")])
        .kill_on_drop(true)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(ca) = ca {
        command.env("SSL_CERT_FILE", ca).env_remove("SSL_CERT_DIR");
    }
    let mut child = command.spawn()?;
    let mut line = String::new();
    BufReader::new(child.stderr.take().unwrap())
        .read_line(&mut line)
        .await?;
    let addr = line
        .trim()
        .strip_prefix("Listening on ")
        .context("missing startup address")?
        .to_owned();
    Ok((child, addr))
}

async fn get(addr: &str) -> Result<String> {
    let mut stream = TcpStream::connect(addr).await?;
    stream
        .write_all(b"GET /a%2Fb?k=1&k=2 HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n")
        .await?;
    let mut response = String::new();
    stream.read_to_string(&mut response).await?;
    Ok(response)
}

#[tokio::test]
async fn serves_one_route_and_reports_the_bound_address() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(8), async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let (proxy, addr) = launch(
            &format!("http://{}/model=x:raw", listener.local_addr()?),
            None,
        )
        .await?;
        let provider = tokio::spawn(async move {
            let mut stream = BufReader::new(listener.accept().await?.0);
            let mut line = String::new();
            stream.read_line(&mut line).await?;
            assert_eq!(line, "GET /model=x:raw/a%2Fb?k=1&k=2 HTTP/1.1\r\n");
            loop {
                line.clear();
                if stream.read_line(&mut line).await? == 0 || line == "\r\n" {
                    break;
                }
            }
            stream
                .get_mut()
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nyes")
                .await?;
            anyhow::Ok(())
        });
        let response = get(&addr).await?;
        provider.await??;
        assert!(response.starts_with("HTTP/1.1 200") && response.ends_with("yes"));
        #[cfg(unix)]
        {
            let signal = Command::new("kill")
                .args(["-INT", &proxy.id().unwrap().to_string()])
                .status()?;
            assert!(signal.success());
            let output = proxy.wait_with_output().await?;
            assert!(output.status.success());
            assert!(output.stdout.is_empty());
        }
        #[cfg(not(unix))]
        {
            let mut proxy = proxy;
            proxy.kill().await?;
        }
        anyhow::Ok(())
    })
    .await?
}

#[tokio::test]
async fn verifies_the_upstream_tls_certificate_and_hostname() -> Result<()> {
    tokio::time::timeout(Duration::from_secs(10), async {
        use rustls::pki_types::{CertificateDer, PrivatePkcs8KeyDer};
        let cert = CertificateDer::from(include_bytes!("fixtures/localhost.der").to_vec());
        let key = PrivatePkcs8KeyDer::from(include_bytes!("fixtures/localhost-key.der").to_vec());
        let config = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert], key.into())?;
        let acceptor = TlsAcceptor::from(Arc::new(config));
        let ca = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/test-ca.pem");
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        for (host, trust, succeeds) in [
            ("localhost", Some(ca.as_path()), true),
            ("127.0.0.1", Some(ca.as_path()), false),
            ("localhost", None, false),
        ] {
            let (_proxy, addr) = launch(&format!("https://{host}:{port}"), trust).await?;
            let provider = async {
                let incoming = listener.accept().await?.0;
                match acceptor.accept(incoming).await {
                    Ok(stream) => {
                        assert!(succeeds);
                        let mut stream = BufReader::new(stream);
                        let mut line = String::new();
                        loop {
                            line.clear();
                            if stream.read_line(&mut line).await? == 0 || line == "\r\n" {
                                break;
                            }
                        }
                        stream
                            .get_mut()
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\ntls")
                            .await?;
                        stream.get_mut().shutdown().await?;
                    }
                    Err(_) => assert!(!succeeds),
                }
                anyhow::Ok(())
            };
            let (response, ()) = tokio::try_join!(get(&addr), provider)?;
            if succeeds {
                assert!(response.starts_with("HTTP/1.1 200") && response.ends_with("tls"));
            } else {
                assert!(response.starts_with("HTTP/1.1 502"), "{response}");
            }
        }
        anyhow::Ok(())
    })
    .await?
}
