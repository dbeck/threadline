use std::convert::Infallible;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use anyhow::Result;
use http_body_util::{Either, Full};
use hyper::body::{Body, Bytes, Frame, Incoming, SizeHint};
use hyper::header::{self, HeaderMap, HeaderName};
use hyper::{Method, Request, Response, StatusCode, Version};
use hyper_rustls::{HttpsConnectorBuilder, MaybeHttpsStream};
use hyper_util::client::legacy::{Client, connect::HttpConnector};
use hyper_util::rt::{TokioExecutor, TokioIo};
use tokio::net::TcpStream;
use tower::timeout::Timeout;
use tower::{ServiceExt, util::BoxCloneSyncService};

use crate::Upstream;

type Connector =
    BoxCloneSyncService<hyper::Uri, MaybeHttpsStream<TokioIo<TcpStream>>, tower::BoxError>;
type ProxyClient = Client<Connector, DataBody>;
type ProxyResponse = Response<Either<DataBody, Full<Bytes>>>;

#[derive(Clone)]
pub(super) struct Forwarder {
    upstream: Upstream,
    client: ProxyClient,
}

impl Forwarder {
    pub(super) fn new(upstream: Upstream, connect_timeout: Duration) -> Result<Self> {
        let connector = if upstream.uses_tls() {
            let https = HttpsConnectorBuilder::new()
                .with_native_roots()?
                .https_only()
                .enable_http1()
                .build();
            BoxCloneSyncService::new(Timeout::new(https, connect_timeout))
        } else {
            let http = HttpConnector::new().map_response(MaybeHttpsStream::Http);
            BoxCloneSyncService::new(Timeout::new(http, connect_timeout))
        };
        let client = Client::builder(TokioExecutor::new()).build(connector);
        Ok(Self { upstream, client })
    }

    pub(super) async fn forward(
        &self,
        request: Request<Incoming>,
    ) -> Result<ProxyResponse, Infallible> {
        if request.method() == Method::CONNECT
            || request.headers().contains_key(header::UPGRADE)
            || connection_tokens(request.headers()).any(|name| name == header::UPGRADE)
        {
            return Ok(error_response(StatusCode::NOT_IMPLEMENTED));
        }
        if !supported_transfer_encoding(request.headers()) {
            return Ok(error_response(StatusCode::NOT_IMPLEMENTED));
        }
        let Ok(destination) = self.upstream.destination(request.uri()) else {
            return Ok(error_response(StatusCode::BAD_REQUEST));
        };
        let (mut parts, body) = request.into_parts();
        strip_hop_headers(&mut parts.headers);
        parts.headers.remove(header::HOST);
        parts.uri = destination;
        parts.version = Version::HTTP_11;
        parts.extensions.clear();
        let request = Request::from_parts(parts, DataBody(body));
        match self.client.request(request).await {
            Ok(response)
                if response.status() == StatusCode::SWITCHING_PROTOCOLS
                    || !supported_transfer_encoding(response.headers()) =>
            {
                Ok(error_response(StatusCode::BAD_GATEWAY))
            }
            Ok(response) => {
                let (mut parts, body) = response.into_parts();
                strip_hop_headers(&mut parts.headers);
                parts.extensions.clear();
                Ok(Response::from_parts(parts, Either::Left(DataBody(body))))
            }
            Err(error) => {
                let timed_out = anyhow::Error::new(error)
                    .chain()
                    .any(|cause| cause.is::<tower::timeout::error::Elapsed>());
                Ok(error_response(if timed_out {
                    StatusCode::GATEWAY_TIMEOUT
                } else {
                    StatusCode::BAD_GATEWAY
                }))
            }
        }
    }
}

fn error_response(status: StatusCode) -> ProxyResponse {
    let message = status.canonical_reason().unwrap_or("Proxy error");
    let mut response = Response::new(Either::Right(Full::new(Bytes::from_static(
        message.as_bytes(),
    ))));
    *response.status_mut() = status;
    response
}

fn connection_tokens(headers: &HeaderMap) -> impl Iterator<Item = HeaderName> + '_ {
    headers
        .get_all(header::CONNECTION)
        .iter()
        .flat_map(|value| value.as_bytes().split(|&byte| byte == b','))
        .filter_map(|token| HeaderName::from_bytes(token.trim_ascii()).ok())
}

fn supported_transfer_encoding(headers: &HeaderMap) -> bool {
    let mut values = headers.get_all(header::TRANSFER_ENCODING).iter();
    match values.next() {
        None => true,
        Some(value) => {
            value
                .as_bytes()
                .trim_ascii()
                .eq_ignore_ascii_case(b"chunked")
                && values.next().is_none()
        }
    }
}

fn strip_hop_headers(headers: &mut HeaderMap) {
    if headers.contains_key(header::TRANSFER_ENCODING) {
        headers.remove(header::CONTENT_LENGTH);
    }
    let nominated: Vec<_> = connection_tokens(headers).collect();
    for name in nominated {
        headers.remove(name);
    }
    for name in [
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "proxy-connection",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    ] {
        headers.remove(name);
    }
}

// Forward only data frames. Keeping the incoming size hint lets Hyper frame
// empty and known-length bodies without polling them first.
pub(super) struct DataBody(Incoming);

impl Body for DataBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, hyper::Error>>> {
        loop {
            match Pin::new(&mut self.0).poll_frame(cx) {
                Poll::Ready(Some(Ok(frame))) if frame.is_trailers() => continue,
                other => return other,
            }
        }
    }
    fn is_end_stream(&self) -> bool {
        self.0.is_end_stream()
    }
    fn size_hint(&self) -> SizeHint {
        self.0.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_chunk_framing_and_rejects_additional_transfer_codings() {
        let mut headers = HeaderMap::new();
        assert!(supported_transfer_encoding(&headers));
        headers.insert(header::TRANSFER_ENCODING, "Chunked".parse().unwrap());
        assert!(supported_transfer_encoding(&headers));
        headers.insert(header::TRANSFER_ENCODING, "gzip, chunked".parse().unwrap());
        assert!(!supported_transfer_encoding(&headers));
    }

    #[test]
    fn removes_all_connection_options_and_preserves_repeated_end_to_end_headers() {
        let mut headers = HeaderMap::new();
        for (name, value) in [
            ("connection", "Keep-Alive, X-first"),
            ("connection", "x-SECOND"),
            ("x-first", "a"),
            ("x-second", "b"),
            ("keep-alive", "timeout=5"),
            ("te", "trailers"),
            ("set-cookie", "a=1"),
            ("set-cookie", "b=2"),
        ] {
            headers.append(name, value.parse().unwrap());
        }
        strip_hop_headers(&mut headers);
        assert_eq!(headers.len(), 2);
        assert_eq!(
            headers.get_all("set-cookie").iter().collect::<Vec<_>>(),
            ["a=1", "b=2"]
        );
    }
}
