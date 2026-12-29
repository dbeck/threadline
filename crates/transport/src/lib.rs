pub mod events;
mod exchange;
mod forward;
mod headers;
mod upstream;

pub use upstream::Upstream;

use std::future::Future;
use std::time::Duration;

use anyhow::{Result, bail};
use events::{Failure, TransportEvents};
use exchange::ConnectionEvents;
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
    serve_connections(listener, forwarder, shutdown, Duration::from_secs(30), None).await
}

pub async fn serve_with_events(
    listener: TcpListener,
    upstream: Upstream,
    shutdown: impl Future<Output = ()>,
    transport_events: TransportEvents,
) -> Result<()> {
    prepare_with_events(listener, upstream, shutdown, transport_events)?.await
}

/// Builds the HTTP client now, including TLS setup. The returned future
/// starts accepting connections only when polled.
pub fn prepare_with_events(
    listener: TcpListener,
    upstream: Upstream,
    shutdown: impl Future<Output = ()>,
    transport_events: TransportEvents,
) -> Result<impl Future<Output = Result<()>>> {
    let forwarder = Forwarder::new(upstream, Duration::from_secs(10))?;
    Ok(serve_connections(
        listener,
        forwarder,
        shutdown,
        Duration::from_secs(30),
        Some(transport_events),
    ))
}

async fn serve_connections(
    listener: TcpListener,
    forwarder: Forwarder,
    shutdown: impl Future<Output = ()>,
    grace: Duration,
    transport_events: Option<TransportEvents>,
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
                let events = transport_events.clone().map(ConnectionEvents::new);
                connections.spawn(handle(stream, forwarder.clone(), drain.subscribe(), events));
            }
        }
    }
    drop(listener);
    let _ = drain.send(());
    let drained = tokio::time::timeout(grace, async {
        while let Some(result) = connections.join_next().await {
            result?;
        }
        Ok::<_, tokio::task::JoinError>(())
    })
    .await;
    match drained {
        Ok(result) => result?,
        Err(_) => {
            drop(drain);
            while let Some(result) = connections.join_next().await {
                result?;
            }
            bail!("shutdown deadline expired with active connections");
        }
    }
    Ok(())
}

async fn handle(
    stream: TcpStream,
    forwarder: Forwarder,
    mut drain: watch::Receiver<()>,
    events: Option<ConnectionEvents>,
) {
    let service = service_fn(|request| forwarder.forward(request, events.as_ref()));
    let connection = http1::Builder::new()
        .timer(TokioTimer::new())
        .serve_connection(TokioIo::new(stream), service);
    tokio::pin!(connection);
    loop {
        tokio::select! {
            biased;
            change = drain.changed() => {
                if change.is_err() {
                    if let Some(events) = &events {events.cancel(Failure::ShutdownDeadline);}
                    break;
                }
                connection.as_mut().graceful_shutdown();
            }
            _ = &mut connection => break,
        }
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
            let transport_events = TransportEvents::default();
            let mut events = transport_events.subscribe(1, 1)?;
            let (shutdown, stopped) = tokio::sync::oneshot::channel();
            let server = tokio::spawn(serve_connections(
                listener,
                client,
                async {
                    let _ = stopped.await;
                },
                Duration::from_secs(1),
                Some(transport_events),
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
            assert!(matches!(
                events.recv().await.unwrap().kind,
                events::EventKind::RequestStarted { .. }
            ));
            assert!(matches!(
                events.recv().await.unwrap().kind,
                events::EventKind::RequestComplete { bytes: 0 }
            ));
            let terminal = events.recv().await.unwrap();
            assert_eq!(terminal.sequence, 2);
            assert!(matches!(
                terminal.kind,
                events::EventKind::Failed {
                    cause: events::Failure::ConnectTimeout,
                    ..
                }
            ));
            assert!(events.recv().await.is_none());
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
            let transport_events = TransportEvents::default();
            let mut events = transport_events.subscribe(1, 1)?;
            let (shutdown, stopped) = tokio::sync::oneshot::channel();
            let server = tokio::spawn(serve_connections(
                listener,
                client,
                async {
                    let _ = stopped.await;
                },
                Duration::from_millis(100),
                Some(transport_events),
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
            assert!(matches!(
                events.recv().await.unwrap().kind,
                events::EventKind::RequestStarted { .. }
            ));
            assert!(matches!(
                events.recv().await.unwrap().kind,
                events::EventKind::RequestComplete { bytes: 0 }
            ));
            let terminal = events.recv().await.unwrap();
            assert_eq!(terminal.sequence, 2);
            assert!(matches!(
                terminal.kind,
                events::EventKind::Failed {
                    cause: events::Failure::ShutdownDeadline,
                    ..
                }
            ));
            assert!(events.recv().await.is_none());
            anyhow::Ok(())
        })
        .await?
    }
}
