mod common;

use anyhow::Result;
use common::{bounded, chunked, headers, listener, request, start};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

#[tokio::test]
async fn forwards_each_prefix_before_the_sender_finishes() -> Result<()> {
    bounded(async {
        let origin = listener().await?;
        let proxy = start(origin.local_addr()?).await?;
        let mut client = request(proxy.addr,
            b"POST /v1/a%2Fb?k=1&k=2 HTTP/1.1\r\nHost: other.invalid\r\nContent-Length: 6\r\nConnection: X-First\r\nConnection: X-Second\r\nX-First: one\r\nX-Second: two\r\nAuthorization: example\r\n\r\nabc").await?;
        let mut upstream = BufReader::new(origin.accept().await?.0);
        let received = headers(&mut upstream).await?.to_ascii_lowercase();
        assert!(received.starts_with("post /base/v1/a%2fb?k=1&k=2 http/1.1\r\n"));
        assert!(received.contains(&format!("host: {}\r\n", origin.local_addr()?)));
        assert!(received.contains("authorization: example\r\n"));
        assert!(received.contains("content-length: 6\r\n"));
        assert!(!received.contains("x-first") && !received.contains("x-second"));
        let mut bytes = [0; 3];
        upstream.read_exact(&mut bytes).await?;
        assert_eq!(&bytes, b"abc");
        client.get_mut().write_all(b"def").await?;
        upstream.read_exact(&mut bytes).await?;
        assert_eq!(&bytes, b"def");
        upstream.get_mut().write_all(
            b"HTTP/1.1 429 Too Many Requests\r\nContent-Length: 6\r\nContent-Encoding: gzip\r\nContent-Type: application/octet-stream\r\nConnection: x-drop\r\nx-drop: drop\r\nSet-Cookie: a=1\r\nSet-Cookie: b=2\r\n\r\n\x1f\x8b\x08"
        ).await?;
        let response = headers(&mut client).await?.to_ascii_lowercase();
        assert!(response.starts_with("http/1.1 429"));
        for header in ["content-length: 6", "content-encoding: gzip", "content-type: application/octet-stream", "set-cookie: a=1", "set-cookie: b=2"] {
            assert!(response.contains(header), "{response}");
        }
        assert!(!response.contains("x-drop"));
        client.read_exact(&mut bytes).await?;
        assert_eq!(bytes, [0x1f,0x8b,0x08]);
        upstream.get_mut().write_all(&[0xff,0,0x80]).await?;
        client.read_exact(&mut bytes).await?;
        assert_eq!(bytes, [0xff,0,0x80]);
        proxy.shutdown.send(()).unwrap();
        proxy.task.await??;
        Ok(())
    }).await
}

#[tokio::test]
async fn streams_unknown_lengths_and_omits_trailers_on_both_hops() -> Result<()> {
    bounded(async {
        let origin = listener().await?;
        let proxy = start(origin.local_addr()?).await?;
        let mut client = request(proxy.addr, b"POST / HTTP/1.1\r\nHost: local\r\nTransfer-Encoding: chunked\r\nTrailer: X-End\r\nTE: trailers\r\n\r\n2\r\nab\r\n2\r\ncd\r\n0\r\nX-End: end\r\n\r\n").await?;
        let mut upstream = BufReader::new(origin.accept().await?.0);
        let received = headers(&mut upstream).await?.to_ascii_lowercase();
        assert!(received.contains("transfer-encoding: chunked"));
        assert!(!received.contains("trailer:") && !received.contains("content-length:"));
        assert_eq!(chunked(&mut upstream).await?, (b"abcd".to_vec(), String::new()));
        upstream.get_mut().write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nTrailer: X-End\r\n\r\n2\r\nef\r\n0\r\nX-End: end\r\n\r\n").await?;
        let response = headers(&mut client).await?.to_ascii_lowercase();
        assert!(response.contains("transfer-encoding: chunked"));
        assert!(!response.contains("trailer:") && !response.contains("content-length:"));
        assert_eq!(chunked(&mut client).await?, (b"ef".to_vec(), String::new()));
        Ok(())
    }).await
}

#[tokio::test]
async fn distinguishes_failures_before_and_after_headers() -> Result<()> {
    bounded(async {
        let origin = listener().await?;
        let proxy = start(origin.local_addr()?).await?;
        let get = b"GET / HTTP/1.1\r\nHost: local\r\n\r\n";
        let mut client = request(proxy.addr, get).await?;
        let mut upstream = BufReader::new(origin.accept().await?.0);
        headers(&mut upstream).await?;
        upstream
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\none")
            .await?;
        assert!(headers(&mut client).await?.starts_with("HTTP/1.1 200"));
        let mut bytes = [0; 3];
        client.read_exact(&mut bytes).await?;
        assert_eq!(&bytes, b"one");
        drop(upstream);
        assert_eq!(
            client.read_exact(&mut bytes).await.unwrap_err().kind(),
            std::io::ErrorKind::UnexpectedEof
        );
        let mut client = request(proxy.addr, get).await?;
        let mut upstream = BufReader::new(origin.accept().await?.0);
        headers(&mut upstream).await?;
        drop(upstream);
        assert!(headers(&mut client).await?.starts_with("HTTP/1.1 502"));
        drop(origin);
        let mut client = request(proxy.addr, get).await?;
        assert!(headers(&mut client).await?.starts_with("HTTP/1.1 502"));
        Ok(())
    })
    .await
}

#[tokio::test]
async fn rejects_tunnels_and_upgrades_and_preserves_head_metadata() -> Result<()> {
    bounded(async {
        let origin = listener().await?;
        let proxy = start(origin.local_addr()?).await?;
        for wire in [
            b"CONNECT other:443 HTTP/1.1\r\nHost: other\r\n\r\n".as_slice(),
            b"GET / HTTP/1.1\r\nHost: local\r\nConnection: upgrade\r\nUpgrade: websocket\r\n\r\n",
        ] {
            assert!(
                headers(&mut request(proxy.addr, wire).await?)
                    .await?
                    .starts_with("HTTP/1.1 501")
            );
        }
        let mut client = request(
            proxy.addr,
            b"HEAD / HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n",
        )
        .await?;
        let mut upstream = BufReader::new(origin.accept().await?.0);
        assert!(headers(&mut upstream).await?.starts_with("HEAD /base/ "));
        upstream
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 42\r\n\r\n")
            .await?;
        assert!(
            headers(&mut client)
                .await?
                .to_ascii_lowercase()
                .contains("content-length: 42")
        );
        let mut body = Vec::new();
        client.read_to_end(&mut body).await?;
        assert!(body.is_empty());
        Ok(())
    })
    .await
}

#[tokio::test]
async fn a_stalled_exchange_does_not_block_others_and_drains_at_shutdown() -> Result<()> {
    bounded(async {
        let origin = listener().await?;
        let proxy = start(origin.local_addr()?).await?;
        let get = b"GET / HTTP/1.1\r\nHost: local\r\n\r\n";
        let mut slow = request(proxy.addr, get).await?;
        let mut first = BufReader::new(origin.accept().await?.0);
        headers(&mut first).await?;
        first
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\ns")
            .await?;
        headers(&mut slow).await?;
        assert_eq!(slow.read_u8().await?, b's');
        let mut fast = request(proxy.addr, get).await?;
        let mut other = BufReader::new(origin.accept().await?.0);
        headers(&mut other).await?;
        other
            .get_mut()
            .write_all(b"HTTP/1.1 204 No Content\r\n\r\n")
            .await?;
        assert!(headers(&mut fast).await?.starts_with("HTTP/1.1 204"));
        proxy.shutdown.send(()).unwrap();
        assert_eq!(fast.read(&mut [0; 1]).await?, 0);
        assert!(TcpStream::connect(proxy.addr).await.is_err());
        first.get_mut().write_all(b"t").await?;
        assert_eq!(slow.read_u8().await?, b't');
        proxy.task.await??;
        assert_eq!(slow.read(&mut [0; 1]).await?, 0);
        Ok(())
    })
    .await
}

#[tokio::test]
async fn disconnect_releases_the_upstream_exchange() -> Result<()> {
    bounded(async {
        let origin = listener().await?;
        let proxy = start(origin.local_addr()?).await?;
        let mut client = request(proxy.addr, b"GET / HTTP/1.1\r\nHost: local\r\n\r\n").await?;
        let mut upstream = BufReader::new(origin.accept().await?.0);
        headers(&mut upstream).await?;
        upstream
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1000000\r\n\r\na")
            .await?;
        headers(&mut client).await?;
        assert_eq!(client.read_u8().await?, b'a');
        drop(client);
        assert_eq!(upstream.read(&mut [0; 1]).await?, 0);
        Ok(())
    })
    .await
}

#[path = "proxy/events.rs"]
mod events;
