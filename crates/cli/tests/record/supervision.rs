use std::io::ErrorKind;

use threadline_store::ConversationStore;

use super::*;

#[tokio::test]
async fn usage_errors_leave_the_store_and_listener_untouched() -> Result<()> {
    let dir = tempdir()?;
    let root = dir.path().join("absent");
    let occupied = TcpListener::bind("127.0.0.1:0").await?;
    let base = format!("{}=http://localhost:1", occupied.local_addr()?);
    let route = format!("openai={base}");
    let args = ["proxy", "--route", &route];
    let missing = Command::new(BIN).args(args).arg("--raw").output().await?;
    assert_error(missing, 2, "--raw requires --store");
    let with_mode = [&args[..], &["--inline-thinking"]].concat();
    for mode in ["auto", "always", "never"] {
        let missing = Command::new(BIN)
            .args(&with_mode)
            .arg(mode)
            .output()
            .await?;
        assert_error(missing, 2, "--inline-thinking requires --store");
    }
    let missing = Command::new(BIN)
        .args(args)
        .args(["--script", "absent.rhai"])
        .output()
        .await?;
    assert_error(missing, 2, "--script requires --store");
    let unreadable = [&args[..], &["--script", "absent.rhai"]].concat();
    assert_error(cli(&root, &unreadable), 1, "read script absent.rhai");
    let unknown = [&with_mode[..], &["sometimes"]].concat();
    assert_error(cli(&root, &unknown), 2, "expected auto, always or never");
    assert!(!root.exists());
    for prefix in ["=", "unknown=", "Anthropic="] {
        let route = format!("{prefix}{base}");
        let forward = Command::new(BIN)
            .args(["proxy", "--route", &route])
            .output()
            .await?;
        assert_error(forward, 2, "expected [PROTOCOL=]LISTEN=URL");
        assert_error(
            cli(&root, &["proxy", "--route", &route]),
            2,
            "expected [PROTOCOL=]LISTEN=URL",
        );
        assert!(!root.exists());
    }
    assert_error(
        cli(&root, &["proxy", "--route", "openai=127.0.0.1:0"]),
        2,
        "expected '=' between the listener address and destination URL",
    );
    assert!(!root.exists());
    for options in [
        vec!["proxy"],
        vec!["proxy", "--route", "openai==http://localhost:1"],
        vec!["proxy", "--route", "openai=127.0.0.1:0="],
        vec![
            "proxy",
            "--route",
            "openai=127.0.0.1:0=http://localhost:bad",
        ],
        vec!["proxy", "--route", &route, "--protocol", "openai"],
    ] {
        assert_error(cli(&root, &options), 2, "error:");
        assert!(!root.exists());
    }
    assert_error(cli(&root, &args), 1, "bind proxy listener");
    ConversationStore::open(&root)?.close()
}

#[tokio::test]
async fn a_ready_listener_accepts_immediate_ctrl_c_in_all_modes() -> Result<()> {
    timeout(Duration::from_secs(10), async {
        let dir = tempdir()?;
        let root = dir.path().join("conversation");
        let origin = TcpListener::bind("127.0.0.1:0").await?;
        record(&root, &origin, false).await?.stop().await?;
        assert!(root.join("store.db").is_file());
        let proxy = record_routes(&root, &[&origin, &origin], false).await?;
        assert_ne!(proxy.addresses[0], proxy.addresses[1]);
        proxy.stop().await?;
        let route = "127.0.0.1:0=http://localhost:1";
        let mut cmd = Command::new(BIN);
        cmd.arg("--store").arg(&root).args([
            "proxy",
            "--route",
            "openai=127.0.0.1:0=http://[::1]:11434/v1",
        ]);
        Proxy::launch_routes(&mut cmd, 1).await?.stop().await?;
        record(&root, &origin, true).await?.stop().await?;
        Proxy::launch_routes(Command::new(BIN).args(["proxy", "--route", route]), 1)
            .await?
            .stop()
            .await?;
        anyhow::Ok(())
    })
    .await?
}

#[tokio::test]
async fn store_validation_precedes_binding() -> Result<()> {
    timeout(Duration::from_secs(10), async {
        let dir = tempdir()?;
        let occupied = TcpListener::bind("127.0.0.1:0").await?;
        let route = format!("openai={}=http://localhost:1", occupied.local_addr()?);
        let reject = |root: &Path, diagnostic: &str| {
            let output = cli(root, &["proxy", "--route", &route]);
            let stderr = String::from_utf8_lossy(&output.stderr);
            assert!(
                !stderr.contains("Listening on") && !stderr.contains("bind proxy listener"),
                "{stderr}"
            );
            assert_error(output, 1, diagnostic);
        };
        let damage = |root: &Path, sql| {
            Connection::open(root.join("store.db"))?.execute(sql, [])?;
            anyhow::Ok(())
        };

        let empty = dir.path().join("empty");
        let writer = ConversationStore::open(&empty)?;
        reject(&empty, "another writer holds");
        writer.close()?;
        damage(&empty, "UPDATE checkpoint SET state=x'00'")?;
        reject(&empty, "invalid checkpoint");

        let version = dir.path().join("version");
        ConversationStore::open(&version)?.close()?;
        damage(
            &version,
            "UPDATE meta SET value='10' WHERE key='schema_version'",
        )?;
        reject(&version, "unsupported Threadline schema 10");

        let recorded = dir.path().join("recorded");
        let origin = TcpListener::bind("127.0.0.1:0").await?;
        let proxy = record(&recorded, &origin, false).await?;
        chat(&proxy, &origin, PROMPT, ANSWER).await?;
        proxy.stop().await?;
        damage(&recorded, "UPDATE checkpoint SET state=x'00'")?;
        reject(&recorded, "invalid conversation checkpoint");
        anyhow::Ok(())
    })
    .await?
}

async fn begin_drain(proxy: &Proxy) -> Result<()> {
    proxy.interrupt()?;
    for &address in &proxy.addresses {
        while TcpStream::connect(address).await.is_ok() {
            sleep(Duration::from_millis(5)).await;
        }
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
        let sockets = chat_request(proxy.addresses[0], &origin, CHAT, PROMPT).await?;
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

async fn assert_closed(addresses: &[SocketAddr]) {
    for &address in addresses {
        assert_eq!(
            TcpStream::connect(address).await.unwrap_err().kind(),
            ErrorKind::ConnectionRefused
        );
    }
}

async fn append_failure(table: &str, draining: bool, listeners: usize) -> Result<()> {
    let dir = tempdir()?;
    let root = dir.path();
    let origin = TcpListener::bind("127.0.0.1:0").await?;
    let raw = table == "event";
    let proxy = record_routes(root, &vec![&origin; listeners], raw).await?;
    let (_client, mut upstream) =
        chat_request(proxy.addresses[listeners - 1], &origin, CHAT, PROMPT).await?;
    wait_for(root, "request_complete", 1).await?;
    let db = Connection::open(root.join("store.db"))?;
    db.execute_batch(&format!(
        "CREATE TRIGGER reject_write BEFORE INSERT ON {table}
         BEGIN SELECT RAISE(ABORT, 'rejected {table}'); END;"
    ))?;
    if draining {
        begin_drain(&proxy).await?;
    }
    upstream
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\na")
        .await?;
    let output = proxy.child.wait_with_output().await?;
    assert_error(output, 1, &format!("rejected {table}"));
    assert_closed(&proxy.addresses).await;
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
async fn failed_writes_stop_all_listeners_while_serving_and_draining() -> Result<()> {
    for table in ["parsed_change", "event"] {
        for draining in [false, true] {
            for listeners in [1, 2] {
                timeout(
                    Duration::from_secs(8),
                    append_failure(table, draining, listeners),
                )
                .await??;
            }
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
        let proxy = record_routes(root, &[&origin, &origin], false).await?;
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
        assert_closed(&proxy.addresses).await;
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

#[tokio::test]
async fn ctrl_c_closes_both_listeners_before_either_response_finishes() -> Result<()> {
    timeout(Duration::from_secs(10), async {
        let dir = tempdir()?;
        let root = dir.path();
        let first = TcpListener::bind("127.0.0.1:0").await?;
        let second = TcpListener::bind("127.0.0.1:0").await?;
        let proxy = record_routes(root, &[&first, &second], false).await?;
        let mut responses = Vec::new();
        for (address, origin) in proxy.addresses.iter().zip([&first, &second]) {
            let (mut client, mut upstream) = chat_request(*address, origin, CHAT, PROMPT).await?;
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
                ANSWER.len()
            );
            upstream.write_all(head.as_bytes()).await?;
            upstream.write_all(&ANSWER[..1]).await?;
            assert!(headers(&mut client).await?.starts_with("HTTP/1.1 200"));
            assert_eq!(client.read_u8().await?, ANSWER[0]);
            responses.push((client, upstream));
        }
        begin_drain(&proxy).await?;
        for (mut client, mut upstream) in responses {
            upstream.write_all(&ANSWER[1..]).await?;
            let mut tail = Vec::new();
            client.read_to_end(&mut tail).await?;
            assert_eq!(tail, ANSWER[1..]);
        }
        let output = proxy.child.wait_with_output().await?;
        assert!(output.status.success(), "{output:?}");
        let db = db(root)?;
        let finished: i64 = db.query_row(
            "SELECT count(DISTINCT exchange_id) FROM parsed_change, json_each(inputs_json) input
             WHERE input.value ->> 'kind'='exchange_finished'",
            [],
            |row| row.get(0),
        )?;
        assert_eq!(finished, 2);
        ConversationStore::open(root)?.close()
    })
    .await?
}
