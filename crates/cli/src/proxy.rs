use std::collections::HashSet;
use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;

use anyhow::{Context, Result, anyhow, ensure};
use http::uri::Authority;
use threadline_capture::InlineThinking;
use threadline_store::ConversationStore;
use threadline_transport::events::{EventReceiver, Protocol, TransportEvents};
use threadline_transport::{Upstream, prepare_with_events};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinSet;

use crate::browser;
use crate::script::{self, Script};

pub(super) struct Route {
    listen: Authority,
    upstream: Upstream,
    protocol: Protocol,
}

impl Route {
    pub(super) fn parse(protocol: Protocol, value: &str) -> Result<Self> {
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
            protocol,
        })
    }
}

pub(super) fn routes(specs: &[String]) -> Result<Vec<Route>> {
    let mut routes = Vec::with_capacity(specs.len());
    let mut listeners = HashSet::new();
    for (index, spec) in specs.iter().enumerate() {
        let position = index + 1;
        let (protocol, value) = match spec.split_once('=') {
            Some(("auto", route)) => (Protocol::Auto, route),
            Some(("openai", route)) => (Protocol::OpenAi, route),
            Some(("anthropic", route)) => (Protocol::Anthropic, route),
            Some(("raw", route)) => (Protocol::Raw, route),
            // A listener address contains a colon and a protocol name never does.
            Some((prefix, _)) if !prefix.contains(':') => anyhow::bail!(
                "route {position}: expected [PROTOCOL=]LISTEN=URL with PROTOCOL as auto, openai, \
                 anthropic or raw and LISTEN as HOST:PORT"
            ),
            _ => (Protocol::Auto, spec.as_str()),
        };
        let route = Route::parse(protocol, value).with_context(|| format!("route {position}"))?;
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
pub(super) async fn run(
    routes: Vec<Route>,
    store: Option<PathBuf>,
    retain_raw: bool,
    inline_thinking: InlineThinking,
    ui: Option<SocketAddr>,
    scripts: Vec<Script>,
) -> Result<()> {
    let interrupt = tokio::signal::ctrl_c();
    let Some(root) = store else {
        let (_writer, failed) = oneshot::channel();
        return serve_routes(routes, None, interrupt, TransportEvents::default(), failed).await;
    };
    let pages = ui.map(|address| (address, root.clone()));
    capture(
        routes,
        pages,
        interrupt,
        move || {
            let store = ConversationStore::open(&root)?;
            Ok((store, script::start(scripts, &root)?))
        },
        move |receiver, (store, (events, model_events))| {
            threadline_capture::record(
                receiver,
                store,
                retain_raw,
                inline_thinking,
                events,
                model_events,
            )
        },
    )
    .await
}

async fn capture<S>(
    routes: Vec<Route>,
    pages: Option<(SocketAddr, PathBuf)>,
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
        serve_routes(routes, pages, interrupt, events, failed).await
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
    pages: Option<(SocketAddr, PathBuf)>,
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
            route.protocol,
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
    let pages = match pages {
        Some((address, root)) => Some((browser::bind(address).await?, root)),
        None => None,
    };

    tokio::pin!(interrupt);
    if !announce(&mut interrupt, prepared.iter().map(|(addr, _)| *addr)).await? {
        return Ok(());
    }
    let mut running = JoinSet::new();
    for (address, server) in prepared {
        running.spawn(async move { server.await.with_context(|| format!("serve on {address}")) });
    }
    if let Some((listener, root)) = pages {
        let (stop, stopped) = oneshot::channel();
        // Its connections only read, so nothing waits for them.
        running.spawn(async move {
            tokio::select! {
                _ = stopped => Ok(()),
                result = browser::serve_on(listener, root) => result,
            }
        });
        shutdown.push(stop);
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

#[cfg(test)]
mod tests;
