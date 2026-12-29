use std::io::ErrorKind;

use super::*;

#[tokio::test]
async fn usage_errors_leave_the_store_and_listener_untouched() -> Result<()> {
    let dir = tempdir()?;
    let root = dir.path().join("absent");
    let occupied = TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("{}=http://localhost:1", occupied.local_addr()?);
    let route = format!("openai={base}");
    let args = ["record", "--route", &route];
    let missing = Command::new(BIN).args(args).output().await?;
    assert_error(missing, 2, "--store");
    for invalid in [
        &base,
        &format!("={base}"),
        &format!("auto={base}"),
        &format!("raw={base}"),
        &format!("unknown={base}"),
        &format!("{base}:openai"),
    ] {
        assert_error(
            cli(&root, &["record", "--route", invalid]),
            2,
            "PROTOCOL=LISTEN=URL",
        );
        assert!(!root.exists());
    }
    assert_error(
        cli(&root, &["record", "--route", "openai=127.0.0.1:0"]),
        2,
        "expected '=' between the listener address and destination URL",
    );
    assert!(!root.exists());
    for options in [
        vec!["record"],
        vec!["record", "--route", "openai==http://localhost:1"],
        vec!["record", "--route", "openai=127.0.0.1:0="],
        vec![
            "record",
            "--route",
            "openai=127.0.0.1:0=http://localhost:bad",
        ],
        vec!["record", "--route", &route, "--protocol", "openai"],
        vec!["record", "--route", &route, "--route", &route],
    ] {
        assert_error(cli(&root, &options), 2, "error:");
        assert!(!root.exists());
    }
    assert_error(cli(&root, &args), 1, "bind proxy listener");
    threadline_store::ConversationStore::open(&root)?.close()
}

#[tokio::test]
async fn a_ready_listener_accepts_immediate_ctrl_c_in_all_modes() -> Result<()> {
    timeout(Duration::from_secs(10), async {
        let dir = tempdir()?;
        let root = dir.path().join("conversation");
        let origin = TcpListener::bind("127.0.0.1:0").await?;
        record(&root, &origin, false).await?.stop().await?;
        assert!(root.join("store.db").is_file());
        let route = "127.0.0.1:0=http://localhost:1";
        let mut cmd = Command::new(BIN);
        cmd.arg("--store").arg(&root).args([
            "record",
            "--route",
            "openai=127.0.0.1:0=http://[::1]:11434/v1",
        ]);
        Proxy::launch(&mut cmd).await?.stop().await?;
        Proxy::start(&dir.path().join("raw"), "http://localhost:1", true)
            .await?
            .stop()
            .await?;
        Proxy::launch(Command::new(BIN).args(["proxy", "--route", route]))
            .await?
            .stop()
            .await?;
        anyhow::Ok(())
    })
    .await?
}

#[tokio::test]
async fn store_validation_precedes_binding() -> Result<()> {
    let dir = tempdir()?;
    let raw = dir.path().join("raw");
    let root = dir.path().join("conversation");
    drop(threadline_store::CaptureStore::open(&raw)?);
    let writer = threadline_store::ConversationStore::open(&root)?;
    let occupied = TcpListener::bind("127.0.0.1:0").await?;
    let route = format!("{}=http://localhost:1", occupied.local_addr()?);
    let recording_route = format!("openai={route}");
    let record = ["record", "--route", &recording_route];
    let reject = |path: &Path, args: &[&str], diagnostic: &str| {
        let output = cli(path, args);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            !stderr.contains("Listening on") && !stderr.contains("bind proxy listener"),
            "{stderr}"
        );
        assert_error(output, 1, diagnostic);
    };
    reject(&raw, &record, "expected Threadline schema");
    reject(&root, &record, "another writer holds");
    writer.close()?;
    reject(
        &root,
        &["proxy", "--route", &route],
        "expected Threadline schema",
    );
    Connection::open(root.join("store.db"))?.execute("UPDATE checkpoint SET state=x'00'", [])?;
    reject(&root, &record, "invalid checkpoint");
    Ok(())
}

async fn begin_drain(proxy: &Proxy) -> Result<()> {
    proxy.interrupt()?;
    while TcpStream::connect(proxy.addr).await.is_ok() {
        sleep(Duration::from_millis(5)).await;
    }
    Ok(())
}

#[tokio::test]
async fn ctrl_c_waits_for_the_active_response_and_checkpoints_it() -> Result<()> {
    timeout(Duration::from_secs(10), async {
        let dir = tempdir()?;
        let root = dir.path();
        let origin = TcpListener::bind("127.0.0.1:0").await?;
        let proxy = record(root, &origin, false).await?;
        let sockets = request(&proxy, &origin, "POST", CHAT, "application/json", PROMPT).await?;
        begin_drain(&proxy).await?;
        reply(sockets, ANSWER).await?;
        let output = proxy.child.wait_with_output().await?;
        assert!(output.status.success(), "{output:?}");
        let db = db(root)?;
        assert_eq!(count(&db, "turn WHERE status='completed'")?, 1);
        let saved: i64 =
            db.query_row("SELECT last_change_seq FROM checkpoint", [], |r| r.get(0))?;
        assert_eq!(saved, count(&db, "parsed_change")?);
        anyhow::Ok(())
    })
    .await?
}

async fn append_failure(table: &str, draining: bool) -> Result<()> {
    let dir = tempdir()?;
    let root = dir.path();
    let origin = TcpListener::bind("127.0.0.1:0").await?;
    let raw = table == "event";
    let proxy = record(root, &origin, raw).await?;
    let (_client, mut upstream) =
        request(&proxy, &origin, "POST", CHAT, "application/json", PROMPT).await?;
    wait_for(root, "request_complete", 1).await?;
    let db = Connection::open(root.join("store.db"))?;
    db.execute_batch(&format!(
        "CREATE TRIGGER reject_write BEFORE INSERT ON {table}
         BEGIN SELECT RAISE(ABORT, 'rejected {table}'); END;"
    ))?;
    let addr = proxy.addr;
    if draining {
        begin_drain(&proxy).await?;
    }
    upstream
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\na")
        .await?;
    let output = proxy.child.wait_with_output().await?;
    assert_error(output, 1, &format!("rejected {table}"));
    assert_eq!(
        TcpStream::connect(addr).await.unwrap_err().kind(),
        ErrorKind::ConnectionRefused
    );
    assert_eq!(count(&db, "parsed_change")?, 2);
    assert_eq!(count(&db, "event WHERE type='raw_response_started'")?, 0);
    db.execute_batch("DROP TRIGGER reject_write")?;

    let resumed = record(root, &origin, raw).await?;
    chat(&resumed, &origin, PROMPT, ANSWER).await?;
    resumed.stop().await?;
    assert_eq!(count(&db, "capture_issue WHERE kind='interrupted'")?, 1);
    assert_eq!(count(&db, "turn")?, 1);
    assert_eq!(count(&db, "step WHERE kind='UserMessage'")?, 1);
    assert_eq!(count(&db, "step WHERE kind='Prose'")?, 1);
    Ok(())
}

#[tokio::test]
async fn failed_writes_stop_the_listener_while_serving_and_draining() -> Result<()> {
    for table in ["parsed_change", "event"] {
        for draining in [false, true] {
            timeout(Duration::from_secs(8), append_failure(table, draining)).await??;
        }
    }
    Ok(())
}

#[tokio::test]
async fn failed_final_checkpoint_leaves_committed_changes_for_replay() -> Result<()> {
    timeout(Duration::from_secs(10), async {
        let dir = tempdir()?;
        let root = dir.path();
        let origin = TcpListener::bind("127.0.0.1:0").await?;
        let proxy = record(root, &origin, false).await?;
        chat(&proxy, &origin, PROMPT, ANSWER).await?;
        wait_for(root, "exchange_finished", 1).await?;
        let db = Connection::open(root.join("store.db"))?;
        let head = count(&db, "parsed_change")?;
        db.execute_batch(
            "CREATE TRIGGER reject_checkpoint BEFORE UPDATE ON checkpoint
             BEGIN SELECT RAISE(ABORT, 'rejected checkpoint'); END;",
        )?;
        proxy.interrupt()?;
        assert_error(
            proxy.child.wait_with_output().await?,
            1,
            "rejected checkpoint",
        );
        let position = || {
            db.query_row("SELECT last_change_seq FROM checkpoint", [], |r| {
                r.get::<_, i64>(0)
            })
        };
        assert_eq!(position()?, 0);
        db.execute_batch("DROP TRIGGER reject_checkpoint")?;
        let resumed = record(root, &origin, false).await?;
        assert_eq!(count(&db, "parsed_change")?, head);
        assert_eq!(count(&db, "capture_issue")?, 0);
        assert_eq!(count(&db, "turn WHERE status='completed'")?, 1);
        resumed.stop().await?;
        assert_eq!(position()?, head);
        anyhow::Ok(())
    })
    .await?
}
