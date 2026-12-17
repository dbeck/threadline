mod forward;
mod upstream;

pub use upstream::Upstream;

use std::future::Future;
use std::time::Duration;

use anyhow::{Context, Result};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::{TokioIo, TokioTimer};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinSet;

use forward::Forwarder;

pub async fn serve(
    listener: TcpListener,
    upstream: Upstream,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    let forwarder = Forwarder::new(upstream, Duration::from_secs(10))?;
    serve_connections(listener, forwarder, shutdown, Duration::from_secs(30)).await
}

async fn serve_connections(
    listener: TcpListener,
    forwarder: Forwarder,
    shutdown: impl Future<Output = ()>,
    grace: Duration,
) -> Result<()> {
    let (drain, _) = watch::channel(());
    let mut connections = JoinSet::new();
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            biased;
            () = &mut shutdown => break,
            Some(result) = connections.join_next(), if !connections.is_empty() => { result?; }
            accepted = listener.accept() => {
                let (stream, _) = accepted?;
                connections.spawn(handle(stream, forwarder.clone(), drain.subscribe()));
            }
        }
    }
    drop(listener);
    drop(drain);
    tokio::time::timeout(grace, async {
        while let Some(result) = connections.join_next().await {
            result?;
        }
        Ok::<_, tokio::task::JoinError>(())
    })
    .await
    .context("shutdown deadline expired with active connections")??;
    Ok(())
}

async fn handle(stream: TcpStream, forwarder: Forwarder, mut drain: watch::Receiver<()>) {
    let service = service_fn(|request| forwarder.forward(request));
    let connection = http1::Builder::new()
        .timer(TokioTimer::new())
        .serve_connection(TokioIo::new(stream), service);
    tokio::pin!(connection);
    tokio::select! {
        biased;
        _ = drain.changed() => {
            connection.as_mut().graceful_shutdown();
            let _ = connection.await;
        }
        _ = &mut connection => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn a_stalled_tls_handshake_expires_before_response_headers() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(5), async {
            let origin = TcpListener::bind("127.0.0.1:0").await?;
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let address = listener.local_addr()?;
            let upstream = format!("https://{}", origin.local_addr()?).parse()?;
            let client = Forwarder::new(upstream, Duration::from_millis(150))?;
            let (shutdown, stopped) = tokio::sync::oneshot::channel();
            let server = tokio::spawn(serve_connections(
                listener,
                client,
                async {
                    let _ = stopped.await;
                },
                Duration::from_secs(1),
            ));
            let mut downstream = TcpStream::connect(address).await?;
            downstream
                .write_all(b"GET / HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n")
                .await?;
            let (_stalled_handshake, _) = origin.accept().await?;
            let mut response = String::new();
            downstream.read_to_string(&mut response).await?;
            assert!(response.starts_with("HTTP/1.1 504"), "{response}");
            shutdown.send(()).unwrap();
            server.await??;
            anyhow::Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn shutdown_cancels_an_exchange_that_outlasts_the_grace_period() -> Result<()> {
        tokio::time::timeout(Duration::from_secs(5), async {
            let origin = TcpListener::bind("127.0.0.1:0").await?;
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let address = listener.local_addr()?;
            let upstream = format!("http://{}", origin.local_addr()?).parse()?;
            let client = Forwarder::new(upstream, Duration::from_secs(1))?;
            let (shutdown, stopped) = tokio::sync::oneshot::channel();
            let server = tokio::spawn(serve_connections(
                listener,
                client,
                async {
                    let _ = stopped.await;
                },
                Duration::from_millis(100),
            ));
            let mut downstream = TcpStream::connect(address).await?;
            downstream
                .write_all(b"GET / HTTP/1.1\r\nHost: local\r\n\r\n")
                .await?;
            let (_stalled_response, _) = origin.accept().await?;
            shutdown.send(()).unwrap();
            let error = server.await?.unwrap_err();
            assert!(error.to_string().contains("shutdown deadline expired"));
            assert_eq!(downstream.read(&mut [0; 1]).await?, 0);
            anyhow::Ok(())
        })
        .await?
    }
}
