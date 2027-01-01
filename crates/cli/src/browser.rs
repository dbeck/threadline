//! Local, read-only web pages for a capture store.

mod content;
mod view;

use std::fs::File;
use std::net::{SocketAddr, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use axum::Router;
use axum::body::Body;
use axum::extract::{Path as UrlPath, Query, Request, State};
use axum::http::header::{
    CACHE_CONTROL, CONTENT_DISPOSITION, CONTENT_SECURITY_POLICY, CONTENT_TYPE, HOST,
    REFERRER_POLICY, X_CONTENT_TYPE_OPTIONS,
};
use axum::http::uri::Authority;
use axum::http::{HeaderName, HeaderValue, Method, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::get;
use maud::Markup;
use serde::Deserialize;
use threadline_store::browser::{BrowserStore, read_page};
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio_util::io::ReaderStream;

const CSS: &str = include_str!("browser/assets/browser.css");
const JS: &str = include_str!("browser/assets/browser.js");
const CSP: &str = "default-src 'self'; script-src 'self'; style-src 'self'; \
    img-src 'self' data:; object-src 'none'; base-uri 'none'; frame-ancestors 'none'; \
    form-action 'self'";

#[derive(Clone)]
struct AppState {
    root: PathBuf,
    address: SocketAddr,
    work: Arc<Semaphore>,
}

/// The pages have no login, so other machines must not reach them.
pub fn ui_addr(value: &str) -> Result<SocketAddr> {
    let address = value
        .to_socket_addrs()
        .context("expected HOST:PORT")?
        .next()
        .context("the host has no address")?;
    ensure!(
        address.ip().is_loopback(),
        "the captured-data browser only listens on loopback addresses"
    );
    Ok(address)
}

/// Serve the pages until Ctrl-C.
#[tokio::main(flavor = "current_thread")]
pub async fn serve(root: &Path, address: SocketAddr) -> Result<()> {
    // Report a store that cannot be read before the first page is requested.
    read_page(root, |_| Ok(()))?;
    let listener = bind(address).await?;
    let interrupt = pin!(tokio::signal::ctrl_c());
    // The first poll installs the handler before a client can see the address.
    tokio::select! {
        biased;
        signal = interrupt => signal.context("listen for Ctrl-C"),
        result = serve_on(listener, root.to_owned()) => result,
    }
}

pub async fn bind(address: SocketAddr) -> Result<TcpListener> {
    TcpListener::bind(address)
        .await
        .with_context(|| format!("bind browser listener {address}"))
}

pub async fn serve_on(listener: TcpListener, root: PathBuf) -> Result<()> {
    let address = listener.local_addr()?;
    eprintln!("captured-data browser: http://{address}");
    axum::serve(listener, router(root, address))
        .await
        .context("serve the captured-data browser")
}

fn router(root: PathBuf, address: SocketAddr) -> Router {
    let state = AppState {
        root,
        address,
        work: Arc::new(Semaphore::new(4)),
    };
    Router::new()
        .route("/", get(overview))
        .route("/sessions", get(sessions))
        .route("/sessions/{id}", get(session))
        .route("/turns/{id}", get(turn))
        .route("/steps/{id}", get(step))
        .route("/steps/{id}/content", get(step_content))
        .route("/steps/{id}/images/{index}", get(image))
        .route("/sections/{id}", get(section))
        .route("/blobs/{hash}", get(blob))
        .route("/blobs/{hash}/download", get(download))
        .route("/search", get(search))
        .route("/assets/browser.css", get(css))
        .route("/assets/browser.js", get(js))
        .fallback(not_found)
        .with_state(state.clone())
        .layer(middleware::from_fn_with_state(state, security))
}

async fn overview(State(state): State<AppState>) -> Response {
    run(state, view::overview).await
}

#[derive(Deserialize)]
struct SessionsQuery {
    after: Option<String>,
}

async fn sessions(State(state): State<AppState>, Query(query): Query<SessionsQuery>) -> Response {
    run(state, move |store| {
        view::sessions(store, query.after.as_deref())
    })
    .await
}

#[derive(Deserialize)]
struct SessionQuery {
    after: Option<String>,
    #[serde(default)]
    kind: String,
    #[serde(default)]
    status: String,
}

async fn session(
    State(state): State<AppState>,
    UrlPath(id): UrlPath<String>,
    Query(query): Query<SessionQuery>,
) -> Response {
    run(state, move |store| {
        let session = store.session(&id)?;
        view::session(
            store,
            &session,
            query.after.as_deref(),
            &query.kind,
            &query.status,
        )
    })
    .await
}

#[derive(Deserialize)]
struct TurnQuery {
    after: Option<i64>,
    #[serde(default)]
    kind: String,
    #[serde(default)]
    direction: String,
    #[serde(default = "default_page_size")]
    size: usize,
}

fn default_page_size() -> usize {
    50
}

async fn turn(
    State(state): State<AppState>,
    UrlPath(id): UrlPath<String>,
    Query(query): Query<TurnQuery>,
) -> Response {
    let size = query.size.clamp(25, 100);
    run(state, move |store| {
        view::turn(store, &id, query.after, &query.kind, &query.direction, size)
    })
    .await
}

async fn step_content(State(state): State<AppState>, UrlPath(id): UrlPath<String>) -> Response {
    run(state, move |store| view::full_step_content(store, &id)).await
}

async fn image(
    State(state): State<AppState>,
    UrlPath((id, index)): UrlPath<(String, usize)>,
) -> Response {
    let image = read_file(state, move |store| {
        let step = store.step(&id)?;
        let text = match &step.content_hash {
            Some(hash) if content::can_hold_images(&step.kind) => {
                store.text_content(hash, view::MAX_DISPLAYED)?
            }
            _ => None,
        };
        content::image(&text.context("image not found")?, index).context("image not found")
    });
    match image.await {
        Ok((mime, bytes)) => ([(CONTENT_TYPE, mime)], bytes).into_response(),
        Err(response) => response,
    }
}

#[derive(Deserialize)]
struct ContentQuery {
    #[serde(default)]
    offset: usize,
    after: Option<i64>,
}

async fn step(
    State(state): State<AppState>,
    UrlPath(id): UrlPath<String>,
    Query(query): Query<ContentQuery>,
) -> Response {
    run(state, move |store| {
        view::step(store, &id, query.offset, query.after)
    })
    .await
}

async fn section(
    State(state): State<AppState>,
    UrlPath(id): UrlPath<String>,
    Query(query): Query<ContentQuery>,
) -> Response {
    run(state, move |store| view::section(store, &id, query.offset)).await
}

async fn blob(
    State(state): State<AppState>,
    UrlPath(hash): UrlPath<String>,
    Query(query): Query<ContentQuery>,
) -> Response {
    run(state, move |store| view::blob(store, &hash, query.offset)).await
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct SearchQuery {
    q: String,
    session: String,
    kind: String,
    direction: String,
    after: Option<String>,
}

async fn search(State(state): State<AppState>, Query(query): Query<SearchQuery>) -> Response {
    run(state, move |store| {
        view::search(
            store,
            &query.q,
            &query.session,
            &query.kind,
            &query.direction,
            query.after.as_deref(),
        )
    })
    .await
}

async fn download(State(state): State<AppState>, UrlPath(hash): UrlPath<String>) -> Response {
    let name = format!("attachment; filename=\"{hash}.bin\"");
    let file = read_file(state, move |store| Ok(File::open(store.blob_path(&hash)?)?));
    match file.await {
        Ok(file) => {
            let bytes = ReaderStream::new(tokio::fs::File::from_std(file));
            let headers = [
                (CONTENT_TYPE, "application/octet-stream".to_owned()),
                (CONTENT_DISPOSITION, name),
            ];
            (headers, Body::from_stream(bytes)).into_response()
        }
        Err(response) => response,
    }
}

/// Read something other than a page on a blocking thread.
async fn read_file<T, F>(state: AppState, read: F) -> Result<T, Response>
where
    T: Send + 'static,
    F: FnOnce(&BrowserStore<'_>) -> Result<T> + Send + 'static,
{
    let root = state.root.clone();
    let result = tokio::task::spawn_blocking(move || read_page(&root, read)).await;
    let message = match result {
        Ok(Ok(value)) => return Ok(value),
        Ok(Err(error)) => format!("{error:#}"),
        Err(error) => error.to_string(),
    };
    Err(read_error(&state.root, &message))
}

fn read_error(root: &Path, message: &str) -> Response {
    let status = if message.contains("not found") {
        StatusCode::NOT_FOUND
    } else {
        StatusCode::INTERNAL_SERVER_ERROR
    };
    error_page(status, root, "Browser error", message)
}

async fn css() -> Response {
    ([(CONTENT_TYPE, "text/css; charset=utf-8")], CSS).into_response()
}

async fn js() -> Response {
    ([(CONTENT_TYPE, "text/javascript; charset=utf-8")], JS).into_response()
}

async fn not_found(State(state): State<AppState>) -> Response {
    error_page(
        StatusCode::NOT_FOUND,
        &state.root,
        "Not found",
        "No browser route or captured object matches this address.",
    )
}

/// Read and render a page on a blocking thread, at most four at a time.
async fn run<F>(state: AppState, page: F) -> Response
where
    F: FnOnce(&BrowserStore<'_>) -> Result<Markup> + Send + 'static,
{
    let root = state.root.clone();
    let permit = state.work.acquire_owned().await;
    let result = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        read_page(&root, page)
    })
    .await;
    let message = match result {
        Ok(Ok(markup)) => return Html(markup.into_string()).into_response(),
        Ok(Err(error)) => format!("{error:#}"),
        Err(error) => error.to_string(),
    };
    read_error(&state.root, &message)
}

fn error_page(status: StatusCode, root: &Path, title: &str, message: &str) -> Response {
    let page = view::error(root, title, message);
    (status, Html(page.into_string())).into_response()
}

async fn security(State(state): State<AppState>, request: Request, next: Next) -> Response {
    let mut response = if !matches!(*request.method(), Method::GET | Method::HEAD) {
        let message = "The read-only browser accepts only GET and HEAD.";
        (StatusCode::METHOD_NOT_ALLOWED, message).into_response()
    } else if !names_this_browser(&request, state.address) {
        let message = "Host must name the loopback browser address.";
        (StatusCode::BAD_REQUEST, message).into_response()
    } else {
        let asset = request.uri().path().starts_with("/assets/");
        let mut response = next.run(request).await;
        let caching = if asset { "no-cache" } else { "no-store" };
        response
            .headers_mut()
            .insert(CACHE_CONTROL, HeaderValue::from_static(caching));
        response
    };
    for (name, value) in [
        (CONTENT_SECURITY_POLICY, CSP),
        (X_CONTENT_TYPE_OPTIONS, "nosniff"),
        (REFERRER_POLICY, "no-referrer"),
        (
            HeaderName::from_static("cross-origin-resource-policy"),
            "same-origin",
        ),
    ] {
        response
            .headers_mut()
            .insert(name, HeaderValue::from_static(value));
    }
    response
}

/// A foreign website can point its own host name at this address, so the
/// name in the request must be a local one.
fn names_this_browser(request: &Request, address: SocketAddr) -> bool {
    let authority: Option<Authority> = request
        .headers()
        .get(HOST)
        .and_then(|host| host.to_str().ok()?.parse().ok());
    authority.is_some_and(|authority| {
        let host = authority.host();
        let bound = host.trim_matches(['[', ']']).parse() == Ok(address.ip());
        (bound || matches!(host, "127.0.0.1" | "localhost" | "[::1]"))
            && authority.port_u16().unwrap_or(address.port()) == address.port()
    })
}
