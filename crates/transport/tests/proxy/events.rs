use super::common::{Proxy, bounded, headers, listener, request};
use anyhow::{Context, Result};
use hyper::StatusCode;
use std::net::SocketAddr;
use threadline_transport::events::{
    BodySummary, EventKind, EventReceiver, Failure, Protocol, TransportEvent, TransportEvents,
};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::sync::oneshot;

async fn start_with_events(origin: SocketAddr, transport_events: TransportEvents) -> Result<Proxy> {
    start_with_protocol(origin, Protocol::OpenAi, transport_events).await
}

async fn start_with_protocol(
    origin: SocketAddr,
    protocol: Protocol,
    transport_events: TransportEvents,
) -> Result<Proxy> {
    let socket = listener().await?;
    let addr = socket.local_addr()?;
    let (shutdown, stopped) = oneshot::channel();
    let upstream = format!("http://{origin}").parse()?;
    let task = tokio::spawn(threadline_transport::serve_with_events(
        socket,
        upstream,
        protocol,
        async {
            let _ = stopped.await;
        },
        transport_events,
    ));
    Ok(Proxy {
        addr,
        shutdown,
        task,
    })
}

async fn next(reader: &mut EventReceiver) -> Result<TransportEvent> {
    reader.recv().await.context("event stream closed")
}

async fn chunks(
    reader: &mut EventReceiver,
    expected: &[u8],
    start: usize,
    request: bool,
    sequence: &mut u64,
    id: uuid::Uuid,
) -> Result<()> {
    let mut offset = start;
    while offset < start + expected.len() {
        let event = next(reader).await?;
        assert_eq!(event.exchange_id, id);
        assert_eq!(event.sequence, *sequence);
        *sequence += 1;
        let (at, bytes) = match event.kind {
            EventKind::RequestChunk { offset, bytes } if request => (offset, bytes),
            EventKind::ResponseChunk { offset, bytes } if !request => (offset, bytes),
            _ => anyhow::bail!("expected body data at {offset}"),
        };
        assert_eq!(at, offset as u64);
        assert!(!bytes.is_empty());
        let index = offset - start;
        assert_eq!(&bytes[..], &expected[index..index + bytes.len()]);
        offset += bytes.len();
    }
    Ok(())
}

#[tokio::test]
async fn connection_id_follows_the_client_socket_across_exchanges() -> Result<()> {
    bounded(async {
        let origin = listener().await?;
        let events = TransportEvents::default();
        let mut reader = events.subscribe(8, 3)?;
        let proxy = start_with_events(origin.local_addr()?, events).await?;
        let mut connections = Vec::new();
        let mut exchanges = std::collections::HashSet::new();
        for requests in [2, 1] {
            let mut client = BufReader::new(tokio::net::TcpStream::connect(proxy.addr).await?);
            for _ in 0..requests {
                client
                    .get_mut()
                    .write_all(b"GET / HTTP/1.1\r\nHost: local\r\n\r\n")
                    .await?;
                let mut peer = BufReader::new(origin.accept().await?.0);
                headers(&mut peer).await?;
                // Close each upstream socket independently of the client connection.
                peer.get_mut()
                    .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
                    .await?;
                assert!(headers(&mut client).await?.starts_with("HTTP/1.1 204"));
                let start = next(&mut reader).await?;
                let EventKind::RequestStarted {
                    connection_id,
                    headers,
                    ..
                } = start.kind
                else {
                    anyhow::bail!("missing request start")
                };
                assert_eq!(connection_id.get_version_num(), 7);
                assert_ne!(connection_id, start.exchange_id);
                assert!(headers.session_headers.is_empty());
                assert!(exchanges.insert(start.exchange_id));
                connections.push(connection_id);
                assert!(matches!(
                    next(&mut reader).await?.kind,
                    EventKind::RequestComplete { bytes: 0 }
                ));
                assert!(matches!(
                    next(&mut reader).await?.kind,
                    EventKind::ResponseStarted { .. }
                ));
                assert!(matches!(
                    next(&mut reader).await?.kind,
                    EventKind::Completed { .. }
                ));
            }
        }
        assert_eq!(connections[0], connections[1]);
        assert_ne!(connections[1], connections[2]);
        proxy.shutdown.send(()).unwrap();
        proxy.task.await??;
        Ok(())
    })
    .await
}

#[tokio::test]
async fn observes_both_prefixes_before_the_suffix_and_preserves_encoded_bytes() -> Result<()> {
    bounded(async {
        let origin = listener().await?;
        let transport_events = TransportEvents::default();
        let mut reader = transport_events.subscribe(1, 1)?;
        let proxy = start_with_events(origin.local_addr()?, transport_events).await?;
        let mut client = request(proxy.addr, b"POST /v1/raw?secret=query HTTP/1.1\r\nHost: local\r\nContent-Length: 4\r\nAuthorization: secret\r\nConnection: Content-Type\r\nContent-Type: private\r\n\r\n\x00\xff").await?;
        let mut peer = BufReader::new(origin.accept().await?.0);
        headers(&mut peer).await?;
        let first = next(&mut reader).await?;
        let id = first.exchange_id;
        assert_eq!(id.get_version_num(), 7);
        assert_eq!(first.sequence, 0);
        let EventKind::RequestStarted {
            path,
            content_headers,
            ..
        } = first.kind
        else {
            anyhow::bail!("missing request headers")
        };
        assert_eq!(path.as_deref(), Some("/v1/raw"));
        assert!(content_headers.content_type.is_none());
        assert_eq!(content_headers.content_length, Some(4));
        let mut seq = 1;
        chunks(&mut reader, b"\0\xff", 0, true, &mut seq, id).await?;
        assert_eq!(peer.read_u16().await?, 255);
        client.get_mut().write_all(b"\x80a").await?;
        chunks(&mut reader, b"\x80a", 2, true, &mut seq, id).await?;
        assert_eq!(peer.read_u16().await?, 0x8061);
        assert!(matches!(
            next(&mut reader).await?.kind,
            EventKind::RequestComplete { bytes: 4 }
        ));
        seq += 1;
        // A gzip member containing an empty payload.
        let gzip = [
            31, 139, 8, 0, 0, 0, 0, 0, 2, 3, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        ];
        peer.get_mut().write_all(b"HTTP/1.1 429 Too Many Requests\r\nTransfer-Encoding: chunked\r\nContent-Encoding: gzip\r\nTrailer: X-End\r\n\r\n3\r\n").await?;
        peer.get_mut().write_all(&gzip[..3]).await?;
        peer.get_mut().write_all(b"\r\n").await?;
        let response = next(&mut reader).await?;
        assert_eq!(response.sequence, seq);
        seq += 1;
        let EventKind::ResponseStarted {
            status,
            content_headers,
            ..
        } = response.kind
        else {
            anyhow::bail!("missing response headers")
        };
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(content_headers.content_encoding, ["gzip"]);
        assert!(headers(&mut client).await?.starts_with("HTTP/1.1 429"));
        chunks(&mut reader, &gzip[..3], 0, false, &mut seq, id).await?;
        let mut prefix = Vec::new();
        while prefix.len() < 3 {
            let mut line = String::new();
            client.read_line(&mut line).await?;
            let count = usize::from_str_radix(line.trim(), 16)?;
            assert!((1..=3 - prefix.len()).contains(&count));
            let offset = prefix.len();
            prefix.resize(offset + count, 0);
            client.read_exact(&mut prefix[offset..]).await?;
            assert_eq!(client.read_u16().await?, u16::from_be_bytes(*b"\r\n"));
        }
        assert_eq!(prefix, gzip[..3]);
        peer.get_mut().write_all(b"11\r\n").await?;
        peer.get_mut().write_all(&gzip[3..]).await?;
        peer.get_mut()
            .write_all(b"\r\n0\r\nX-End: omitted\r\n\r\n")
            .await?;
        chunks(&mut reader, &gzip[3..], 3, false, &mut seq, id).await?;
        let terminal = next(&mut reader).await?;
        assert_eq!(terminal.sequence, seq);
        assert!(matches!(
            terminal.kind,
            EventKind::Completed {
                status: StatusCode::TOO_MANY_REQUESTS,
                body: BodySummary {
                    request_complete: true,
                    request_bytes: 4,
                    response_bytes: 20
                }
            }
        ));
        proxy.shutdown.send(()).unwrap();
        proxy.task.await??;
        assert!(reader.recv().await.is_none());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn disconnect_with_a_full_queue_leaves_one_terminal_for_the_reader() -> Result<()> {
    bounded(async {
        let origin = listener().await?;
        let transport_events = TransportEvents::default();
        let mut reader = transport_events.subscribe(1, 1)?;
        let proxy = start_with_events(origin.local_addr()?, transport_events).await?;
        let client = request(proxy.addr, b"GET / HTTP/1.1\r\nHost: local\r\n\r\n").await?;
        let mut peer = BufReader::new(origin.accept().await?.0);
        headers(&mut peer).await?;
        drop(client);
        assert_eq!(peer.read(&mut [0]).await?, 0);
        proxy.shutdown.send(()).unwrap();
        proxy.task.await??;
        assert!(matches!(
            next(&mut reader).await?.kind,
            EventKind::RequestStarted { .. }
        ));
        assert!(matches!(
            next(&mut reader).await?.kind,
            EventKind::RequestComplete { bytes: 0 }
        ));
        assert!(matches!(
            next(&mut reader).await?.kind,
            EventKind::Failed {
                cause: Failure::DownstreamCancelled,
                proxy_status: None,
                ..
            }
        ));
        assert!(reader.recv().await.is_none());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn listeners_share_admission_and_keep_terminals_when_the_reader_stalls() -> Result<()> {
    use tokio::time::{Duration, timeout};

    bounded(async {
        let origin = listener().await?;
        let events = TransportEvents::default();
        let mut reader = events.subscribe(1, 1)?;
        let first = start_with_events(origin.local_addr()?, events.clone()).await?;
        let second = start_with_events(origin.local_addr()?, events).await?;
        let first_client =
            request(first.addr, b"GET /first HTTP/1.1\r\nHost: local\r\n\r\n").await?;
        let mut peer = BufReader::new(origin.accept().await?.0);
        assert!(headers(&mut peer).await?.contains("/first"));
        let mut client =
            request(second.addr, b"GET /second HTTP/1.1\r\nHost: local\r\n\r\n").await?;
        drop(first_client);
        assert_eq!(peer.read(&mut [0]).await?, 0);
        first.shutdown.send(()).unwrap();
        first.task.await??;

        // Reading the start releases the ordinary credit. The unread failure
        // still owns the only terminal credit across both listeners.
        let start = next(&mut reader).await?;
        assert!(
            matches!(start.kind, EventKind::RequestStarted { path: Some(p), .. } if p == "/first")
        );
        let complete = next(&mut reader).await?;
        assert_eq!(complete.exchange_id, start.exchange_id);
        assert!(matches!(
            complete.kind,
            EventKind::RequestComplete { bytes: 0 }
        ));
        assert!(
            timeout(Duration::from_millis(50), origin.accept())
                .await
                .is_err()
        );
        let terminal = next(&mut reader).await?;
        assert_eq!(
            (terminal.exchange_id, terminal.sequence),
            (start.exchange_id, 2)
        );
        assert!(matches!(
            terminal.kind,
            EventKind::Failed {
                cause: Failure::DownstreamCancelled,
                ..
            }
        ));

        let mut peer = BufReader::new(origin.accept().await?.0);
        assert!(headers(&mut peer).await?.contains("/second"));
        peer.get_mut()
            .write_all(b"HTTP/1.1 204 No Content\r\n\r\n")
            .await?;
        let events = exchange_events(&mut reader).await?;
        assert!(matches!(&events[..], [
            EventKind::RequestStarted { path: Some(p), .. },
            EventKind::RequestComplete { .. },
            EventKind::ResponseStarted { .. },
            EventKind::Completed { .. },
        ] if p == "/second"));
        assert!(headers(&mut client).await?.starts_with("HTTP/1.1 204"));
        second.shutdown.send(()).unwrap();
        second.task.await??;
        assert!(reader.recv().await.is_none());
        Ok(())
    })
    .await
}

async fn exchange_events(reader: &mut EventReceiver) -> Result<Vec<EventKind>> {
    let first = next(reader).await?;
    assert_eq!(first.sequence, 0);
    assert!(matches!(first.kind, EventKind::RequestStarted { .. }));
    let mut events = vec![first.kind];
    loop {
        let event = next(reader).await?;
        assert_eq!(event.sequence, events.len() as u64);
        assert_eq!(event.exchange_id, first.exchange_id);
        let terminal = matches!(
            event.kind,
            EventKind::Failed { .. } | EventKind::Completed { .. }
        );
        events.push(event.kind);
        if terminal {
            return Ok(events);
        }
    }
}

#[tokio::test]
async fn provider_errors_local_errors_and_partial_responses_have_distinct_evidence() -> Result<()> {
    bounded(async {
        let origin = listener().await?;
        let transport_events = TransportEvents::default();
        let mut reader = transport_events.subscribe(12, 2)?;
        let proxy = start_with_events(origin.local_addr()?, transport_events).await?;
        let get = b"GET / HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n";
        for truncate in [false, true] {
            let mut client = request(proxy.addr, get).await?;
            let mut peer = BufReader::new(origin.accept().await?.0);
            headers(&mut peer).await?;
            let status = if truncate {
                StatusCode::OK
            } else {
                StatusCode::BAD_GATEWAY
            };
            let length = if truncate { 10 } else { 3 };
            let wire = format!(
                "HTTP/1.1 {status}\r\nContent-Length: {length}\r\nConnection: close\r\n\r\nabc"
            );
            peer.get_mut().write_all(wire.as_bytes()).await?;
            headers(&mut client).await?;
            let mut prefix = [0; 3];
            client.read_exact(&mut prefix).await?;
            drop(peer);
            let events = exchange_events(&mut reader).await?;
            assert!(matches!(events[2], EventKind::ResponseStarted {status: s,..} if s == status));
            let bytes: Vec<u8> = events
                .iter()
                .filter_map(|e| match e {
                    EventKind::ResponseChunk { bytes, .. } => Some(bytes.iter().copied()),
                    _ => None,
                })
                .flatten()
                .collect();
            assert_eq!(bytes, prefix);
            match events.last().unwrap() {
                EventKind::Failed {
                    cause: Failure::UpstreamBody,
                    provider_status: Some(StatusCode::OK),
                    proxy_status: None,
                    body,
                } if truncate => assert_eq!(body.response_bytes, 3),
                EventKind::Completed {
                    status: StatusCode::BAD_GATEWAY,
                    body,
                } if !truncate => assert_eq!(body.response_bytes, 3),
                _ => anyhow::bail!("unexpected provider outcome"),
            }
        }
        drop(origin);
        for (wire, status, cause) in [
            (&get[..], StatusCode::BAD_GATEWAY, Failure::UpstreamConnect),
            (
                &b"CONNECT x:80 HTTP/1.1\r\nHost: x\r\n\r\n"[..],
                StatusCode::NOT_IMPLEMENTED,
                Failure::UnsupportedRequest,
            ),
        ] {
            let mut client = request(proxy.addr, wire).await?;
            assert!(headers(&mut client).await?.contains(status.as_str()));
            let events = exchange_events(&mut reader).await?;
            assert!(
                matches!(events.as_slice(), [EventKind::RequestStarted{..}, EventKind::RequestComplete{bytes:0},
            EventKind::Failed {cause:c,provider_status:None,proxy_status:Some(s),body}] if *c==cause && *s==status && body.response_bytes==0)
            );
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn an_early_response_preserves_the_observed_upload_disposition() -> Result<()> {
    bounded(async {
        for abandon in [true, false] {
            let origin = listener().await?;
            let transport_events = TransportEvents::default();
            let mut reader = transport_events.subscribe(2, 1)?;
            let proxy = start_with_events(origin.local_addr()?, transport_events).await?;
            let mut client = request(
                proxy.addr,
                b"POST / HTTP/1.1\r\nHost: local\r\nContent-Length: 6\r\n\r\nabc",
            )
            .await?;
            let mut peer = BufReader::new(origin.accept().await?.0);
            headers(&mut peer).await?;
            let first = next(&mut reader).await?;
            let mut seq = 1;
            chunks(&mut reader, b"abc", 0, true, &mut seq, first.exchange_id).await?;
            let mut buf = [0; 3];
            peer.read_exact(&mut buf).await?;
            peer.get_mut()
                .write_all(b"HTTP/1.1 413 Too Large\r\nContent-Length: 1\r\n\r\n")
                .await?;
            assert!(matches!(
                next(&mut reader).await?.kind,
                EventKind::ResponseStarted {
                    status: StatusCode::PAYLOAD_TOO_LARGE,
                    ..
                }
            ));
            assert!(headers(&mut client).await?.starts_with("HTTP/1.1 413"));
            if !abandon {
                client.get_mut().write_all(b"def").await?;
                seq += 1;
                chunks(&mut reader, b"def", 3, true, &mut seq, first.exchange_id).await?;
                assert!(matches!(
                    next(&mut reader).await?.kind,
                    EventKind::RequestComplete { bytes: 6 }
                ));
                peer.read_exact(&mut buf).await?;
            }
            peer.get_mut().write_all(b"x").await?;
            drop(peer);
            assert_eq!(client.read_u8().await?, b'x');
            assert!(matches!(
                next(&mut reader).await?.kind,
                EventKind::ResponseChunk { .. }
            ));
            let terminal = next(&mut reader).await?;
            let EventKind::Completed { status, body } = terminal.kind else {
                anyhow::bail!("expected complete provider response")
            };
            assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
            assert_eq!(body.request_complete, !abandon);
            assert_eq!(body.request_bytes, if abandon { 3 } else { 6 });
        }
        Ok(())
    })
    .await
}

#[tokio::test]
async fn late_attachment_and_reader_replacement_begin_at_request_boundaries() -> Result<()> {
    bounded(async {
        let origin = listener().await?;
        let transport_events = TransportEvents::default();
        let proxy = start_with_events(origin.local_addr()?, transport_events.clone()).await?;
        let mut client = request(proxy.addr, b"GET /before HTTP/1.1\r\nHost: local\r\n\r\n").await?;
        let mut peer = BufReader::new(origin.accept().await?.0);
        headers(&mut peer).await?;
        let first = transport_events.subscribe(1, 1)?;
        assert!(transport_events.subscribe(1, 1).is_err());
        peer.get_mut()
            .write_all(b"HTTP/1.1 204 No Content\r\n\r\n")
            .await?;
        headers(&mut client).await?;
        client
            .get_mut()
            .write_all(b"HEAD /during HTTP/1.1\r\nHost: local\r\n\r\n")
            .await?;
        assert!(headers(&mut peer).await?.contains("/during"));
        peer.get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 42\r\n\r\n")
            .await?;
        // The start entry owns the sole ordinary credit. Detaching allows the response through.
        drop(first);
        let mut replacement = transport_events.subscribe(1, 1)?;
        assert!(headers(&mut client).await?.contains("42"));
        let mut ids = Vec::new();
        for _ in 0..2 {
            client
                .get_mut()
                .write_all(b"HEAD /after HTTP/1.1\r\nHost: local\r\n\r\n")
                .await?;
            headers(&mut peer).await?;
            peer.get_mut()
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 42\r\n\r\n")
                .await?;
            let event = next(&mut replacement).await?;
            ids.push(event.exchange_id);
            assert!(matches!(event.kind,EventKind::RequestStarted {path:Some(p), ..} if p=="/after"));
            assert!(matches!(
                next(&mut replacement).await?.kind,
                EventKind::RequestComplete { bytes: 0 }
            ));
            assert!(
                matches!(next(&mut replacement).await?.kind,EventKind::ResponseStarted{content_headers,..} if content_headers.content_length==Some(42))
            );
            assert!(matches!(
                next(&mut replacement).await?.kind,
                EventKind::Completed {
                    body: BodySummary {
                        response_bytes: 0,
                        ..
                    },
                    ..
                }
            ));
            headers(&mut client).await?;
        }
        assert_ne!(ids[0], ids[1]);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_stalled_upload_shares_capacity_with_an_independent_exchange() -> Result<()> {
    bounded(async {
        let origin = listener().await?;
        let transport_events = TransportEvents::default();
        let mut reader = transport_events.subscribe(1, 2)?;
        let proxy = start_with_events(origin.local_addr()?, transport_events).await?;
        let mut slow = request(
            proxy.addr,
            b"POST /slow HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na\r\n",
        )
        .await?;
        let mut peer = BufReader::new(origin.accept().await?.0);
        headers(&mut peer).await?;
        let first = next(&mut reader).await?;
        let mut sequence = 1;
        chunks(&mut reader, b"a", 0, true, &mut sequence, first.exchange_id).await?;
        let mut fast = request(proxy.addr, b"GET /fast HTTP/1.1\r\nHost: x\r\n\r\n").await?;
        let mut other = BufReader::new(origin.accept().await?.0);
        headers(&mut other).await?;
        other
            .get_mut()
            .write_all(b"HTTP/1.1 204 No Content\r\n\r\n")
            .await?;
        let fast_start = next(&mut reader).await?;
        assert_ne!(first.exchange_id, fast_start.exchange_id);
        for sequence in 1..=3 {
            let e = next(&mut reader).await?;
            assert_eq!(
                (e.exchange_id, e.sequence),
                (fast_start.exchange_id, sequence)
            );
            if sequence == 3 {
                assert!(matches!(
                    e.kind,
                    EventKind::Completed {
                        status: StatusCode::NO_CONTENT,
                        ..
                    }
                ));
            }
        }
        headers(&mut fast).await?;
        slow.get_mut()
            .write_all(b"1\r\nb\r\n0\r\nX-End: hidden\r\n\r\n")
            .await?;
        chunks(&mut reader, b"b", 1, true, &mut sequence, first.exchange_id).await?;
        let (bytes, trailers) = super::common::chunked(&mut peer).await?;
        assert_eq!(bytes, b"ab");
        assert!(trailers.is_empty());
        assert!(matches!(
            next(&mut reader).await?.kind,
            EventKind::RequestComplete { bytes: 2 }
        ));
        peer.get_mut()
            .write_all(b"HTTP/1.1 204 No Content\r\n\r\n")
            .await?;
        assert!(matches!(
            next(&mut reader).await?.kind,
            EventKind::ResponseStarted { .. }
        ));
        assert!(matches!(
            next(&mut reader).await?.kind,
            EventKind::Completed { .. }
        ));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn disconnect_cancels_a_backpressured_response_body() -> Result<()> {
    bounded(async {
        let origin = listener().await?;
        let transport_events = TransportEvents::default();
        let mut reader = transport_events.subscribe(1, 1)?;
        let proxy = start_with_events(origin.local_addr()?, transport_events).await?;
        let mut client = request(proxy.addr, b"GET / HTTP/1.1\r\nHost: local\r\n\r\n").await?;
        let mut peer = BufReader::new(origin.accept().await?.0);
        headers(&mut peer).await?;
        next(&mut reader).await?;
        next(&mut reader).await?;
        peer.get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\n\r\na")
            .await?;
        assert!(matches!(
            next(&mut reader).await?.kind,
            EventKind::ResponseStarted { .. }
        ));
        headers(&mut client).await?;
        assert_eq!(client.read_u8().await?, b'a');
        peer.get_mut().write_all(b"b").await?;
        drop(client);
        assert_eq!(peer.read(&mut [0]).await?, 0);
        proxy.shutdown.send(()).unwrap();
        proxy.task.await??;
        let prefix = next(&mut reader).await?;
        assert!(
            matches!(prefix.kind, EventKind::ResponseChunk { bytes, .. } if bytes.as_ref() == b"a")
        );
        assert!(matches!(next(&mut reader).await?.kind, EventKind::Failed {
            cause: Failure::DownstreamCancelled, provider_status: Some(StatusCode::OK), body, ..
        } if body.response_bytes == 1));
        assert!(reader.recv().await.is_none());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn concurrent_listeners_report_their_own_protocol() -> Result<()> {
    bounded(async {
        let origin = listener().await?;
        let events = TransportEvents::default();
        let mut reader = events.subscribe(16, 4)?;
        let address = origin.local_addr()?;
        let openai = start_with_protocol(address, Protocol::OpenAi, events.clone()).await?;
        let anthropic = start_with_protocol(address, Protocol::Anthropic, events).await?;
        let mut clients = Vec::new();
        for (proxy, path) in [
            (&openai, "/openai/1"),
            (&anthropic, "/anthropic/1"),
            (&openai, "/openai/2"),
            (&anthropic, "/anthropic/2"),
        ] {
            let wire = format!("GET {path} HTTP/1.1\r\nHost: local\r\n\r\n");
            clients.push(request(proxy.addr, wire.as_bytes()).await?);
        }
        let mut seen = Vec::new();
        while seen.len() < 4 {
            if let EventKind::RequestStarted {
                protocol,
                path: Some(path),
                ..
            } = next(&mut reader).await?.kind
            {
                assert!(path.starts_with(&format!("/{}/", protocol.name())));
                seen.push(path);
            }
        }
        seen.sort();
        assert_eq!(
            seen,
            ["/anthropic/1", "/anthropic/2", "/openai/1", "/openai/2"]
        );
        drop(clients);
        for proxy in [openai, anthropic] {
            proxy.shutdown.send(()).unwrap();
            proxy.task.await??;
        }
        Ok(())
    })
    .await
}
