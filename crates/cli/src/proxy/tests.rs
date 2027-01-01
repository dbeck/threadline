use super::*;
use std::future::pending;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio::time::timeout;

/// Held by tests that start a process or bind a port again. A new process has
/// copies of all open listeners until its program starts, so a port that was
/// just closed can still be in use.
static PORTS: Mutex<()> = Mutex::const_new(());

#[tokio::test]
async fn a_writer_panic_fails_capture_and_releases_the_store() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().to_owned();
    let route = Route::parse(Protocol::Raw, "127.0.0.1:0=http://localhost:1")?;
    let result = timeout(
        Duration::from_secs(5),
        capture(
            vec![route],
            None,
            pending(),
            move || ConversationStore::open(path),
            |_, _| panic!("injected panic"),
        ),
    )
    .await?;
    assert_eq!(result.unwrap_err().to_string(), "capture writer panicked");
    ConversationStore::open(root.path())?.close()
}

/// An address that the proxy can bind. While the returned connection is open,
/// the system does not assign its port automatically, but a listener can still
/// bind it by number.
async fn reserve_address() -> Result<(SocketAddr, [TcpStream; 2])> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let client = TcpStream::connect(address).await?;
    let (server, _) = listener.accept().await?;
    Ok((address, [client, server]))
}

#[tokio::test]
async fn a_later_bind_or_tls_error_releases_every_listener_and_the_store() -> Result<()> {
    let _ports = PORTS.lock().await;
    // Only the child should see the missing trust roots.
    if std::env::var_os("THREADLINE_TEST_BAD_ROOTS").is_none() {
        let dir = tempfile::tempdir()?;
        let output = timeout(
            Duration::from_secs(10),
            tokio::process::Command::new(std::env::current_exe()?)
                .args([
                    "--exact",
                    "proxy::tests::a_later_bind_or_tls_error_releases_every_listener_and_the_store",
                    "--nocapture",
                ])
                .env("THREADLINE_TEST_BAD_ROOTS", "1")
                .env("SSL_CERT_FILE", dir.path().join("missing.pem"))
                .env_remove("SSL_CERT_DIR")
                .kill_on_drop(true)
                .output(),
        )
        .await??;
        let stderr = String::from_utf8(output.stderr)?;
        assert!(output.status.success(), "{stderr}");
        assert!(String::from_utf8(output.stdout)?.contains("1 passed"));
        assert!(!stderr.contains("Listening on"), "{stderr}");
        return Ok(());
    }

    let occupied = TcpListener::bind("127.0.0.1:0").await?;
    let origin = TcpListener::bind("127.0.0.1:0").await?;
    for (last, expected) in [
        (
            format!("{}=http://localhost:1", occupied.local_addr()?),
            "bind proxy listener",
        ),
        (
            "127.0.0.1:0=https://localhost:1".to_owned(),
            "prepare route 2",
        ),
    ] {
        let root = tempfile::tempdir()?;
        let path = root.path().to_owned();
        let (first, _reserved) = reserve_address().await?;
        let routes = vec![
            Route::parse(
                Protocol::Raw,
                &format!("{first}=http://{}", origin.local_addr()?),
            )?,
            Route::parse(Protocol::Raw, &last)?,
        ];
        let error = capture(
            routes,
            None,
            pending(),
            move || ConversationStore::open(path),
            |receiver, store| {
                ensure!(receiver.blocking_recv().is_none(), "unexpected capture");
                store.close()
            },
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains(expected), "{error:#}");
        TcpListener::bind(first).await?;
        ConversationStore::open(root.path())?.close()?;
    }
    Ok(())
}

async fn wait_for_close(address: SocketAddr) {
    while TcpStream::connect(address).await.is_ok() {
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn a_listener_failure_drains_its_sibling_and_preserves_the_first_error() -> Result<()> {
    for failure in ["accept failed", "panic", "unexpected return"] {
        timeout(Duration::from_secs(5), fail_listener(failure)).await??;
    }
    Ok(())
}

async fn fail_listener(failure: &'static str) -> Result<()> {
    let origin = TcpListener::bind("127.0.0.1:0").await?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let (stop, stopped) = oneshot::channel();
    let sibling = prepare_with_events(
        listener,
        format!("http://{}", origin.local_addr()?).parse()?,
        Protocol::Raw,
        async { stopped.await.unwrap() },
        TransportEvents::default(),
    )?;
    let mut client = TcpStream::connect(address).await?;
    client
        .write_all(b"GET / HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n")
        .await?;
    assert!(
        timeout(Duration::from_millis(50), origin.accept())
            .await
            .is_err()
    );

    let mut running = JoinSet::new();
    running.spawn(async move {
        sibling.await?;
        anyhow::bail!("later drain error")
    });
    let (mut peer, _) = origin.accept().await?;
    running.spawn(async move {
        match failure {
            "panic" => panic!("injected listener panic"),
            "unexpected return" => Ok(()),
            _ => Err(io::Error::other("accept failed").into()),
        }
    });
    let (_writer, failed) = oneshot::channel();
    let supervisor = tokio::spawn(supervise(running, vec![stop], pending(), failed));
    wait_for_close(address).await;
    assert!(!supervisor.is_finished());
    peer.write_all(b"HTTP/1.1 204 No Content\r\n\r\n").await?;
    let mut response = String::new();
    client.read_to_string(&mut response).await?;
    assert!(response.starts_with("HTTP/1.1 204"));
    let error = supervisor.await?.unwrap_err();
    match failure {
        "panic" => assert!(
            error
                .downcast_ref::<tokio::task::JoinError>()
                .unwrap()
                .is_panic()
        ),
        "unexpected return" => assert!(error.to_string().contains("before shutdown")),
        _ => assert_eq!(error.to_string(), failure),
    }
    Ok(())
}

#[tokio::test]
async fn normal_writer_exit_does_not_mask_a_drain_deadline() -> Result<()> {
    let mut running = JoinSet::new();
    let (stop, stopped) = oneshot::channel();
    let (writer, failed) = oneshot::channel();
    running.spawn(async move {
        stopped.await?;
        drop(writer);
        tokio::task::yield_now().await;
        anyhow::bail!("shutdown deadline expired")
    });
    let result = timeout(
        Duration::from_secs(5),
        supervise(running, vec![stop], async { Ok(()) }, failed),
    )
    .await?;
    assert_eq!(result.unwrap_err().to_string(), "shutdown deadline expired");
    Ok(())
}

#[tokio::test]
async fn a_failed_writer_cancels_both_backpressured_listeners_even_during_drain() -> Result<()> {
    let _ports = PORTS.lock().await;
    for draining in [false, true] {
        for panic in [false, true] {
            timeout(Duration::from_secs(8), fail_writer(draining, panic)).await??;
        }
    }
    Ok(())
}

async fn fail_writer(draining: bool, panic: bool) -> Result<()> {
    let origin = TcpListener::bind("127.0.0.1:0").await?;
    let (first, _first_reserved) = reserve_address().await?;
    let (second, _second_reserved) = reserve_address().await?;
    let addresses = [first, second];
    let mut routes = Vec::new();
    for address in addresses {
        routes.push(Route::parse(
            Protocol::Raw,
            &format!("{address}=http://{}", origin.local_addr()?),
        )?);
    }
    let (ready, listening) = oneshot::channel();
    let (stop, stopped) = oneshot::channel();
    let interrupt = async move {
        ready.send(()).unwrap();
        stopped.await.unwrap();
        Ok(())
    };
    let (fail, trigger) = oneshot::channel();
    let server = tokio::spawn(capture(
        routes,
        None,
        interrupt,
        || Ok(()),
        move |_, ()| {
            trigger.blocking_recv()?;
            assert!(!panic, "injected writer panic");
            anyhow::bail!("injected write failure")
        },
    ));
    listening.await?;
    let mut clients = Vec::new();
    let mut peers = Vec::new();
    // Occupy every terminal credit while the writer is paused.
    let capacity = 32;
    for i in 0..capacity + addresses.len() {
        let mut client = TcpStream::connect(addresses[i % addresses.len()]).await?;
        client
            .write_all(b"GET / HTTP/1.1\r\nHost: local\r\n\r\n")
            .await?;
        clients.push(client);
        if i < capacity {
            peers.push(origin.accept().await?.0);
        }
    }
    assert!(
        timeout(Duration::from_millis(50), origin.accept())
            .await
            .is_err()
    );
    if draining {
        stop.send(()).unwrap();
        for address in addresses {
            wait_for_close(address).await;
        }
    }
    fail.send(()).unwrap();
    let error = server.await?.unwrap_err();
    let expected = if panic {
        "capture writer panicked"
    } else {
        "injected write failure"
    };
    assert_eq!(error.to_string(), expected);
    for mut client in clients {
        assert_eq!(client.read(&mut [0]).await?, 0);
    }
    for address in addresses {
        TcpListener::bind(address).await?;
    }
    assert!(
        timeout(Duration::from_millis(50), origin.accept())
            .await
            .is_err()
    );
    Ok(())
}
