use anyhow::{Context, Result, anyhow, ensure};
use http::uri::Authority;
use threadline_transport::{Upstream, serve};
use tokio::net::TcpListener;

pub(super) struct Route {
    listen: Authority,
    upstream: Upstream,
}

impl Route {
    pub(super) fn parse(value: &str) -> Result<Self> {
        let (listen, upstream) = value
            .split_once('=')
            .context("expected --route <listen-address>=<upstream-url>")?;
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
pub(super) async fn run(route: Route) -> Result<()> {
    let listener = TcpListener::bind(route.listen.as_str())
        .await
        .context("bind proxy listener")?;
    let address = listener.local_addr()?;
    let (shutdown, stopped) = tokio::sync::oneshot::channel();
    let server = serve(listener, route.upstream, async {
        let _ = stopped.await;
    });
    tokio::pin!(server);
    eprintln!("Listening on {address}");
    tokio::select! {
        result = &mut server => result,
        signal = tokio::signal::ctrl_c() => {
            signal.context("listen for Ctrl-C")?;
            let _ = shutdown.send(());
            server.await
        }
    }
}
