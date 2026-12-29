use std::collections::HashSet;
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;

use anyhow::{Context, Result, anyhow, ensure};
use http::uri::Authority;
use threadline_store::{CaptureStore, ConversationStore};
use threadline_transport::events::{EventReceiver, TransportEvents};
use threadline_transport::{Upstream, prepare_with_events, serve};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinSet;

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

pub(super) fn recording_routes(specs: &[String]) -> Result<Vec<Route>> {
    let mut routes = Vec::with_capacity(specs.len());
    let mut listeners = HashSet::new();
    for (index, spec) in specs.iter().enumerate() {
        let position = index + 1;
        let Some(("openai", value)) = spec.split_once('=') else {
            anyhow::bail!("route {position}: expected PROTOCOL=LISTEN=URL with protocol openai");
        };
        let route = Route::parse(value).with_context(|| format!("route {position}"))?;
        let listener = &route.listen;
        let port = listener.port_u16().expect("validated listener port");
        ensure!(
            port == 0 || listeners.insert((listener.host().to_ascii_lowercase(), port)),
            "route {position}: duplicate listener {listener}"
        );
        routes.push(route);
    }
    Ok(routes)
}

#[tokio::main(flavor = "current_thread")]
pub(super) async fn run(route: Route, root: Option<PathBuf>) -> Result<()> {
    let Some(root) = root else {
        return forward(route).await;
    };
    capture(
        vec![route],
        tokio::signal::ctrl_c(),
        move || CaptureStore::open(root),
        |receiver, mut store| threadline_capture::record(receiver, &mut store),
    )
    .await
}

#[tokio::main(flavor = "current_thread")]
pub(super) async fn record(routes: Vec<Route>, root: PathBuf, retain_raw: bool) -> Result<()> {
    capture(
        routes,
        tokio::signal::ctrl_c(),
        move || ConversationStore::open(root),
        move |receiver, store| {
            threadline_capture::record_conversations(receiver, store, retain_raw)
        },
    )
    .await
}

async fn capture<S>(
    routes: Vec<Route>,
    interrupt: impl Future<Output = io::Result<()>>,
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
            // Detaching resumes unobserved forwarding. Keep the reader until all listeners stop.
            let _ = stopped.blocking_recv();
        }
        result
    });
    let server_result = if opened.await.is_ok() {
        serve_routes(routes, interrupt, events, failed).await
    } else {
        Ok(())
    };
    // A failed final checkpoint can also leave the writer waiting for us.
    drop(stop);
    writer.await.context("join capture writer")??;
    server_result
}

async fn serve_routes(
    routes: Vec<Route>,
    interrupt: impl Future<Output = io::Result<()>>,
    events: TransportEvents,
    failed: oneshot::Receiver<()>,
) -> Result<()> {
    let mut prepared = Vec::new();
    let mut shutdown = Vec::new();
    for (index, route) in routes.into_iter().enumerate() {
        let position = index + 1;
        let listener = TcpListener::bind(route.listen.as_str())
            .await
            .with_context(|| {
                format!("bind proxy listener {} for route {position}", route.listen)
            })?;
        let address = listener.local_addr()?;
        let (stop, stopped) = oneshot::channel();
        let server = prepare_with_events(
            listener,
            route.upstream,
            async move {
                let _ = stopped.await;
            },
            events.clone(),
        )
        .with_context(|| format!("prepare route {position} on {address}"))?;
        prepared.push((address, server));
        shutdown.push(stop);
    }
    drop(events);

    tokio::pin!(interrupt);
    if !announce(&mut interrupt, prepared.iter().map(|(addr, _)| *addr)).await? {
        return Ok(());
    }
    let mut running = JoinSet::new();
    for (address, server) in prepared {
        running.spawn(async move { server.await.with_context(|| format!("serve on {address}")) });
    }
    supervise(running, shutdown, interrupt, failed).await
}

async fn supervise(
    mut running: JoinSet<Result<()>>,
    shutdown: Vec<oneshot::Sender<()>>,
    interrupt: impl Future<Output = io::Result<()>>,
    failed: oneshot::Receiver<()>,
) -> Result<()> {
    let serve = async {
        let mut result = tokio::select! {
            biased;
            Some(task) = running.join_next() => match task {
                Ok(Ok(())) => Err(anyhow!("proxy listener stopped before shutdown")),
                Ok(Err(error)) => Err(error),
                Err(error) => Err(error.into()),
            },
            signal = interrupt => signal.context("listen for Ctrl-C"),
        };
        for stop in shutdown {
            let _ = stop.send(());
        }
        while let Some(task) = running.join_next().await {
            result = result.and(task.map_err(anyhow::Error::from).flatten());
        }
        result
    };
    tokio::select! {
        biased;
        result = serve => result,
        // Closing the channel on a clean writer exit must not hide a listener error.
        Ok(()) = failed => {
            running.shutdown().await;
            Ok(())
        }
    }
}

async fn announce(
    interrupt: impl Future<Output = io::Result<()>>,
    addresses: impl IntoIterator<Item = SocketAddr>,
) -> Result<bool> {
    // The first poll installs the handler before a client can see an address.
    tokio::select! {
        biased;
        signal = interrupt => {
            signal.context("listen for Ctrl-C")?;
            return Ok(false);
        }
        () = std::future::ready(()) => {}
    }
    for address in addresses {
        eprintln!("Listening on {address}");
    }
    Ok(true)
}

async fn forward(route: Route) -> Result<()> {
    let listener = TcpListener::bind(route.listen.as_str())
        .await
        .context("bind proxy listener")?;
    let address = listener.local_addr()?;
    let (shutdown, stopped) = oneshot::channel();
    let server = serve(listener, route.upstream, async {
        let _ = stopped.await;
    });
    tokio::pin!(server);
    let interrupt = tokio::signal::ctrl_c();
    tokio::pin!(interrupt);
    if !announce(&mut interrupt, [address]).await? {
        return Ok(());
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
mod tests;
