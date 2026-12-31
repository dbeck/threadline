use super::*;

#[test]
fn help_shows_how_to_record_both_protocols() -> Result<()> {
    let output = std::process::Command::new(BIN)
        .args(["proxy", "--help"])
        .output()?;
    let help = String::from_utf8(stdout(output))?;
    assert!(help.contains("Repeat --route"));
    assert!(help.contains("PROTOCOL is auto, openai, anthropic or raw"));
    assert!(help.contains("--route 127.0.0.1:8790=https://api.anthropic.com"));
    assert!(help.contains("every route"));
    assert!(help.contains("without --raw"));
    assert!(help.contains("--inline-thinking <MODE>"));
    Ok(())
}

#[tokio::test]
async fn rejects_invalid_routes_before_preparing_the_first_listener() -> Result<()> {
    let dir = tempdir()?;
    let root = dir.path().join("absent");
    let occupied = TcpListener::bind("127.0.0.1:0").await?;
    let first = format!("openai={}=http://localhost:1", occupied.local_addr()?);
    for (a, b, reason) in [
        (
            "openai=LOCALHOST:08000=http://localhost:1",
            "openai=localhost:8000=http://localhost:2",
            "duplicate listener",
        ),
        (&first, &first, "duplicate listener"),
        (
            &first,
            "127.0.0.1:0=http://localhost:2:openai",
            "invalid upstream",
        ),
        (
            &first,
            "other=127.0.0.1:0=http://localhost:2",
            "[PROTOCOL=]LISTEN=URL",
        ),
        (
            &first,
            "openai=127.0.0.1:0=http://secret@localhost",
            "credentials",
        ),
        (
            &first,
            "openai=127.0.0.1:0=http://localhost/?secret",
            "query",
        ),
        (
            &first,
            "openai=127.0.0.1:0=http://localhost/#secret",
            "fragment",
        ),
        (&first, "openai=localhost:bad=http://localhost", "listener"),
    ] {
        let output = timeout(
            Duration::from_secs(5),
            Command::new(BIN)
                .arg("--store")
                .arg(&root)
                .args(["proxy", "--route", a, "--route", b])
                .kill_on_drop(true)
                .output(),
        )
        .await??;
        let diagnostic = String::from_utf8_lossy(&output.stderr);
        assert!(diagnostic.contains("route 2"), "{diagnostic}");
        assert!(!diagnostic.contains("secret") && !diagnostic.contains("Listening on"));
        assert_error(output, 2, reason);
        assert!(!root.exists());
    }
    Ok(())
}

#[tokio::test]
async fn forwards_every_route_without_creating_files() -> Result<()> {
    timeout(Duration::from_secs(8), async {
        let dir = tempdir()?;
        let origins = [
            TcpListener::bind("127.0.0.1:0").await?,
            TcpListener::bind("127.0.0.1:0").await?,
            TcpListener::bind("127.0.0.1:0").await?,
            TcpListener::bind("127.0.0.1:0").await?,
            TcpListener::bind("127.0.0.1:0").await?,
        ];
        let mut cmd = Command::new(BIN);
        cmd.current_dir(dir.path()).arg("proxy");
        for (protocol, origin) in ["", "auto=", "openai=", "anthropic=", "raw="]
            .iter()
            .zip(&origins)
        {
            let url = format!("http://{}", origin.local_addr()?);
            cmd.arg("--route")
                .arg(format!("{protocol}127.0.0.1:0={url}"));
        }
        let proxy = Proxy::launch_routes(&mut cmd, origins.len()).await?;
        let mut sockets = Vec::new();
        for (address, origin) in proxy.addresses.iter().zip(&origins) {
            sockets.push(chat_request(*address, origin, CHAT, PROMPT).await?);
        }
        for socket in sockets.into_iter().rev() {
            reply(socket, ANSWER).await?;
        }
        proxy.stop().await?;
        assert!(std::fs::read_dir(dir.path())?.next().is_none());
        anyhow::Ok(())
    })
    .await?
}

#[tokio::test]
async fn later_tls_failure_announces_no_listener_and_releases_the_store() -> Result<()> {
    timeout(Duration::from_secs(8), async {
        let dir = tempdir()?;
        let root = dir.path().join("conversation");
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        // The system does not assign the port to others while this connection is open.
        let _client = TcpStream::connect(address).await?;
        let _server = listener.accept().await?;
        drop(listener);
        let output = Command::new(BIN)
            .arg("proxy")
            .arg("--store")
            .arg(&root)
            .args([
                "--route",
                &format!("openai={address}=http://localhost:1"),
                "--route",
                "openai=127.0.0.1:0=https://localhost:2",
            ])
            .env("SSL_CERT_FILE", dir.path().join("missing.pem"))
            .env_remove("SSL_CERT_DIR")
            .kill_on_drop(true)
            .output()
            .await?;
        assert!(!String::from_utf8_lossy(&output.stderr).contains("Listening on"));
        assert_error(output, 1, "prepare route 2");
        TcpListener::bind(address).await?;
        threadline_store::ConversationStore::open(&root)?.close()
    })
    .await?
}

fn exchange_id(db: &Connection, path: &str) -> Result<String> {
    Ok(db.query_row(
        "SELECT exchange_id FROM parsed_change, json_each(inputs_json) input
         WHERE input.value ->> 'kind'='exchange_started' AND input.value ->> 'path'=?1",
        [path],
        |row| row.get(0),
    )?)
}

#[tokio::test]
async fn overlapping_requests_reach_their_own_servers_and_share_one_store() -> Result<()> {
    const OTHER: &[u8] = br#"{"messages":[{"role":"user","content":"second"}]}"#;
    const REPLY: &[u8] =
        br#"{"choices":[{"message":{"content":"second reply"},"finish_reason":"stop"}]}"#;
    for raw in [false, true] {
        timeout(Duration::from_secs(10), async {
            let dir = tempdir()?;
            let root = dir.path();
            let first = TcpListener::bind("127.0.0.1:0").await?;
            let second = TcpListener::bind("127.0.0.1:0").await?;
            let proxy = record_routes(root, &[&first, &second], raw).await?;
            let [a, b] = proxy.addresses[..] else {
                anyhow::bail!("expected two addresses")
            };
            assert_ne!(a, b);
            let (slow, fast) = tokio::try_join!(
                chat_request(a, &first, "/a/chat/completions?k=1&k=2", PROMPT),
                chat_request(b, &second, "/b/chat/completions?x=a%2Fb", OTHER)
            )?;
            reply(fast, REPLY).await?;
            wait_for(root, "exchange_finished", 1).await?;
            reply(slow, ANSWER).await?;
            proxy.stop().await?;

            let db = db(root)?;
            let a = exchange_id(&db, "/a/chat/completions")?;
            let b = exchange_id(&db, "/b/chat/completions")?;
            assert_ne!(a, b);
            assert_eq!(count(&db, "step WHERE kind='Prose'")?, 2);
            assert_eq!(count(&db, "capture_issue")?, 0);
            if raw {
                for (id, upload, response) in [(&a, PROMPT, ANSWER), (&b, OTHER, REPLY)] {
                    check_content(root, id, "request", upload, true, &[])?;
                    check_content(root, id, "response", response, true, &[])?;
                }
            } else {
                assert_eq!(count(&db, "event")?, 0);
                assert_eq!(count(&db, "blob WHERE kind='chunk'")?, 0);
            }
            anyhow::Ok(())
        })
        .await??;
    }
    Ok(())
}

#[tokio::test]
async fn a_base_path_in_the_destination_does_not_select_the_protocol() -> Result<()> {
    const REPLY: &[u8] = br#"{"id":"msg_1","type":"message","role":"assistant",
        "content":[{"type":"text","text":"hi"}],"stop_reason":"end_turn"}"#;
    timeout(Duration::from_secs(8), async {
        for (route, selected, turns) in [("", "raw", 0), ("anthropic", "anthropic", 1)] {
            let dir = tempdir()?;
            let root = dir.path();
            let origin = TcpListener::bind("127.0.0.1:0").await?;
            let url = format!("http://{}/v1", origin.local_addr()?);
            let proxy = Proxy::record_protocols(root, &[(route, url)], false, None).await?;
            let client = send_request(
                proxy.addresses[0],
                "POST",
                "/messages",
                "application/json",
                PROMPT,
            )
            .await?;
            let mut upstream = BufReader::new(origin.accept().await?.0);
            let head = headers(&mut upstream).await?;
            assert!(head.starts_with("POST /v1/messages HTTP/1.1\r\n"), "{head}");
            let mut forwarded = vec![0; PROMPT.len()];
            upstream.read_exact(&mut forwarded).await?;
            reply((client, upstream.into_inner()), REPLY).await?;
            proxy.stop().await?;

            let db = db(root)?;
            let started: (String, String) = db.query_row(
                "SELECT input.value ->> 'path', input.value ->> 'protocol'
                 FROM parsed_change, json_each(inputs_json) input
                 WHERE input.value ->> 'kind'='exchange_started'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            assert_eq!(started, ("/messages".into(), selected.into()));
            assert_eq!(count(&db, "turn WHERE status='completed'")?, turns);
            assert_eq!(count(&db, "capture_issue")?, 0);
        }
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn a_dead_provider_does_not_block_capture_on_the_other_route() -> Result<()> {
    timeout(Duration::from_secs(8), async {
        let dir = tempdir()?;
        let root = dir.path();
        let dead = TcpListener::bind("127.0.0.1:0").await?;
        let live = TcpListener::bind("127.0.0.1:0").await?;
        let proxy = record_routes(root, &[&dead, &live], false).await?;
        drop(dead);
        let mut client = send_request(
            proxy.addresses[0],
            "POST",
            "/dead/chat/completions",
            "application/json",
            PROMPT,
        )
        .await?;
        assert!(headers(&mut client).await?.starts_with("HTTP/1.1 502"));
        let sockets = chat_request(proxy.addresses[1], &live, CHAT, PROMPT).await?;
        reply(sockets, ANSWER).await?;
        proxy.stop().await?;

        let db = db(root)?;
        let failed = exchange_id(&db, "/dead/chat/completions")?;
        let completed = exchange_id(&db, CHAT)?;
        assert_ne!(failed, completed);
        let mut query = db.prepare(
            "SELECT input.value FROM parsed_change, json_each(inputs_json) input
             WHERE exchange_id=?1 AND input.value ->> 'kind' IN ('exchange_finished', 'upstream_failed')",
        )?;
        let mut outcome = |id: &str| -> Result<serde_json::Value> {
            let json: String = query.query_row([id], |row| row.get(0))?;
            Ok(serde_json::from_str(&json)?)
        };
        let failure = outcome(&failed)?;
        assert_eq!(failure["kind"], "upstream_failed");
        assert_eq!(failure["proxy_status"], 502);
        assert_eq!(failure["cause"], "upstream_connect");
        assert_eq!(outcome(&completed)?["kind"], "exchange_finished");
        assert_eq!(count(&db, "event")?, 0);
        anyhow::Ok(())
    })
    .await?
}
