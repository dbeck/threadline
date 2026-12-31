use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;

pub const CLIENT: &str = "X-Session-Id: client";
pub const CHAT: &str = "/v1/chat/completions";
pub const PROSE: &str = r#"{"choices":[{"delta":{"content":"checking"}}]}"#;
pub const FINISH: &str = r#"{"choices":[{"delta":{},"finish_reason":"tool_calls"}]}"#;
pub const DONE: &str = "[DONE]";

pub fn call(path: &str) -> Value {
    json!({"id":"call_1","type":"function",
           "function":{"name":"read","arguments":format!(r#"{{"path":"{path}"}}"#)}})
}

pub fn arguments(path: &str) -> String {
    let mut tool = call(path);
    tool["index"] = json!(0);
    json!({"choices":[{"delta":{"tool_calls":[tool]}}]}).to_string()
}

fn answer(text: &str) -> String {
    format!(
        "data: {}\n\ndata: [DONE]\n\n",
        json!({
            "id":"response-1","created":1234,"model":"test",
            "choices":[{"delta":{"content":text},"finish_reason":"stop"}],
            "usage":{"prompt_tokens":6,"completion_tokens":3,"total_tokens":9}
        })
    )
}

pub struct Stream {
    pub id: String,
    pub client: BufReader<TcpStream>,
    upstream: TcpStream,
}

impl Stream {
    pub async fn open(
        run: &Run,
        proxy: &Proxy,
        path: &str,
        body: &str,
        header: bool,
    ) -> Result<Self> {
        let header = header.then_some(CLIENT);
        Self::open_at(run, proxy, 0, path, body, header).await
    }

    pub async fn open_at(
        run: &Run,
        proxy: &Proxy,
        route: usize,
        path: &str,
        body: &str,
        header: Option<&str>,
    ) -> Result<Self> {
        let previous = run.head()?;
        let identity = header.map_or(String::new(), |line| format!("{line}\r\n"));
        let request = format!(
            "POST {path} HTTP/1.1\r\nHost: local\r\n{identity}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let client = request_at(proxy.addresses[route], request.as_bytes()).await?;
        let (socket, _) = timeout(Duration::from_secs(4), run.origins[route].listener.accept())
            .await
            .with_context(|| format!("origin {route} received no request for {path}"))??;
        let mut upstream = BufReader::new(socket);
        assert!(
            headers(&mut upstream)
                .await?
                .starts_with(&format!("POST {path} HTTP/1.1"))
        );
        let mut forwarded = vec![0; body.len()];
        upstream.read_exact(&mut forwarded).await?;
        assert_eq!(forwarded, body.as_bytes());
        let id = timeout(Duration::from_secs(5), async {
            loop {
                let id = run
                    .db
                    .query_row(
                        "SELECT exchange_id FROM parsed_change, json_each(inputs_json) input
                         WHERE change_seq>?1 AND input.value ->> 'kind'='exchange_started'",
                        [previous],
                        |r| r.get(0),
                    )
                    .optional()?;
                if let Some(id) = id {
                    return anyhow::Ok(id);
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .with_context(|| format!("no exchange started for {path}"))??;
        Ok(Self {
            id,
            client,
            upstream: upstream.into_inner(),
        })
    }

    pub async fn begin(&mut self, coding: &str) -> Result<()> {
        // Each scripted response owns one origin connection. Prevent reuse
        // while the test waits for the terminal input to commit.
        let headers_wire = format!(
            "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: text/event-stream\r\nContent-Encoding: {coding}\r\nTransfer-Encoding: chunked\r\n\r\n"
        );
        self.upstream.write_all(headers_wire.as_bytes()).await?;
        assert!(headers(&mut self.client).await?.starts_with("HTTP/1.1 200"));
        Ok(())
    }

    // Wait for the client to see each fragment before releasing the next one.
    async fn chunk(&mut self, bytes: &[u8]) -> Result<()> {
        self.upstream
            .write_all(format!("{:x}\r\n", bytes.len()).as_bytes())
            .await?;
        self.upstream.write_all(bytes).await?;
        self.upstream.write_all(b"\r\n").await?;
        let mut received = Vec::new();
        while received.len() < bytes.len() {
            let chunk = read_chunk(&mut self.client).await?;
            ensure!(!chunk.is_empty(), "premature HTTP EOF");
            received.extend(chunk);
        }
        assert_eq!(received, bytes);
        Ok(())
    }

    pub async fn frame(&mut self, data: &str) -> Result<()> {
        self.chunk(format!("data: {data}\n\n").as_bytes()).await
    }

    pub async fn event(&mut self, event: &Value) -> Result<()> {
        let kind = event["type"].as_str().unwrap();
        self.chunk(format!("event: {kind}\ndata: {event}\n\n").as_bytes())
            .await
    }

    pub async fn finish(self, run: &Run) -> Result<String> {
        let id = self.end(run).await?;
        run.check_outcome(&id)?;
        Ok(id)
    }

    /// End the HTTP body whether or not the response in it is complete.
    pub async fn end(mut self, run: &Run) -> Result<String> {
        self.upstream.write_all(b"0\r\n\r\n").await?;
        assert!(read_chunk(&mut self.client).await?.is_empty());
        run.wait(&self.id, "exchange_finished").await?;
        Ok(self.id)
    }

    pub async fn tool(mut self, run: &Run, path: &str) -> Result<String> {
        self.begin("identity").await?;
        for frame in [PROSE, &arguments(path), FINISH, DONE] {
            self.frame(frame).await?;
        }
        self.finish(run).await
    }

    pub async fn reply(mut self, run: &Run, text: &str, coding: &str) -> Result<String> {
        self.begin(coding).await?;
        let body = answer(text);
        if coding == "identity" && text == "done" {
            // One raw chunk and the parsed prose must share a blob.
            let start = body.find(text).unwrap();
            for part in [&body[..start], text, &body[start + text.len()..]] {
                self.chunk(part.as_bytes()).await?;
            }
        } else {
            self.chunk(&encoding::encode(coding, body.as_bytes()))
                .await?;
        }
        self.finish(run).await
    }
}
