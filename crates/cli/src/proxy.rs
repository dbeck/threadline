use std::path::PathBuf;

use anyhow::{Context, Result, anyhow, ensure};
use http::uri::Authority;
use threadline_store::{CaptureStore, ConversationStore};
use threadline_transport::events::{EventReceiver, TransportEvents};
use threadline_transport::{Upstream, serve, serve_with_events};
use tokio::net::TcpListener;
use tokio::sync::oneshot;

pub(super) struct Route {
    listen: Authority,
    upstream: Upstream,
}

impl Route {
    pub(super) fn parse(value: &str) -> Result<Self> {
        let (listen, upstream) = value
            .split_once('=')
            .context("expected '=' between the listener address and destination URL")?;
        let listen: Authority = listen
            .parse()
            .map_err(|_| anyhow!("invalid listener address"))?;
        ensure!(
            !listen.as_str().contains('@')
                && !listen.host().is_empty()
                && listen.port_u16().is_some(),
            "listener requires a host and port"
        );
        Ok(Self {
            listen,
            upstream: upstream.parse()?,
        })
    }
}

#[tokio::main(flavor = "current_thread")]
pub(super) async fn run(route: Route, root: Option<PathBuf>) -> Result<()> {
    let Some(root) = root else {
        return forward(route, None).await;
    };
    capture(
        route,
        move || CaptureStore::open(root),
        |receiver, mut store| threadline_capture::record(receiver, &mut store),
    )
    .await
}

#[tokio::main(flavor = "current_thread")]
pub(super) async fn record(route: Route, root: PathBuf, retain_raw: bool) -> Result<()> {
    capture(
        route,
        move || ConversationStore::open(root),
        move |receiver, store| {
            threadline_capture::record_conversations(receiver, store, retain_raw)
        },
    )
    .await
}

async fn capture<S>(
    route: Route,
    open: impl FnOnce() -> Result<S> + Send + 'static,
    record: impl FnOnce(&mut EventReceiver, S) -> Result<()> + Send + 'static,
) -> Result<()> {
    let events = TransportEvents::default();
    let mut receiver = events.subscribe(128, 32)?;
    let (ready, opened) = oneshot::channel();
    let (failure, failed) = oneshot::channel();
    let (stop, stopped) = oneshot::channel::<()>();
    let writer = tokio::task::spawn_blocking(move || {
        let store = open()?;
        if ready.send(()).is_err() {
            return Ok(());
        }
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            record(&mut receiver, store)
        }))
        .unwrap_or_else(|_| Err(anyhow!("capture writer panicked")));
        if result.is_err() {
            let _ = failure.send(());
            // Detaching resumes unobserved forwarding. Keep the reader until the listener stops.
            let _ = stopped.blocking_recv();
        }
        result
    });
    let server_result = if opened.await.is_ok() {
        tokio::select! {
            biased;
            result = forward(route, Some(events)) => result,
            _ = failed => Ok(()),
        }
    } else {
        Ok(())
    };
    drop(stop);
    writer.await.context("join capture writer")??;
    server_result
}

async fn forward(route: Route, events: Option<TransportEvents>) -> Result<()> {
    let listener = TcpListener::bind(route.listen.as_str())
        .await
        .context("bind proxy listener")?;
    let address = listener.local_addr()?;
    let (shutdown, stopped) = tokio::sync::oneshot::channel();
    let shutdown_signal = async {
        let _ = stopped.await;
    };
    let server = async move {
        match events {
            Some(events) => {
                serve_with_events(listener, route.upstream, shutdown_signal, events).await
            }
            None => serve(listener, route.upstream, shutdown_signal).await,
        }
    };
    tokio::pin!(server);
    let interrupt = tokio::signal::ctrl_c();
    tokio::pin!(interrupt);
    // The first poll installs the handler before a client can see the address.
    tokio::select! {
        biased;
        signal = &mut interrupt => return signal.context("listen for Ctrl-C"),
        () = std::future::ready(()) => eprintln!("Listening on {address}"),
    }
    tokio::select! {
        result = &mut server => result,
        signal = &mut interrupt => {
            signal.context("listen for Ctrl-C")?;
            let _ = shutdown.send(());
            server.await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    async fn writer_panic<S>(open: impl FnOnce() -> Result<S> + Send + 'static) -> Result<()> {
        let route = Route::parse("127.0.0.1:0=http://localhost:1")?;
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            capture(route, open, |_, _| panic!("injected panic")),
        )
        .await?;
        let error = result.unwrap_err();
        assert_eq!(error.to_string(), "capture writer panicked");
        Ok(())
    }

    #[tokio::test]
    async fn a_writer_panic_fails_capture_and_releases_the_store() -> Result<()> {
        let root = tempfile::tempdir()?;
        let path = root.path().to_owned();
        writer_panic(move || CaptureStore::open(path)).await?;
        CaptureStore::open(root.path())?;

        let root = tempfile::tempdir()?;
        let path = root.path().to_owned();
        writer_panic(move || ConversationStore::open(path)).await?;
        ConversationStore::open(root.path())?.close()
    }
}
