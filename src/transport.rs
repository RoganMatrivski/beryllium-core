use std::fmt::{Debug, Formatter};
use std::future::Future;
use std::mem;
use std::pin::Pin;
use std::sync::OnceLock;
use std::task::{Context, Poll};

use futures_util::StreamExt;
use http::{Request, Response};
use opendal::raw::{parse_content_encoding, parse_content_length};
use opendal::{Buffer, Error, ErrorKind, HttpBody, HttpTransport, HttpTransporter, Result};
use reqwest::Client;
use tokio::runtime::Runtime;

/// Returns a reference to a process-wide lazy Tokio runtime.
pub fn get_tokio_runtime() -> &'static Runtime {
    static RUNTIME: OnceLock<Runtime> = OnceLock::new();
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("failed to build tokio runtime")
    })
}

/// A wrapper future that enters the global Tokio runtime context on every `poll` invocation.
/// This guarantees that reqwest, hyper, and tokio timers/I/O drivers work seamlessly
/// even when driven by an external non-Tokio executor (e.g. BoltFFI thread).
pub struct RuntimeFuture<F> {
    inner: F,
}

impl<F> RuntimeFuture<F> {
    pub fn new(inner: F) -> Self {
        Self { inner }
    }
}

impl<F: Future> Future for RuntimeFuture<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let _guard = get_tokio_runtime().enter();
        // Safety: `inner` is pinned because `self` is pinned and `RuntimeFuture` does not move `inner`
        let inner = unsafe { self.map_unchecked_mut(|s| &mut s.inner) };
        inner.poll(cx)
    }
}

/// An asynchronous HTTP transport for OpenDAL using `reqwest::Client`.
#[derive(Clone)]
pub struct ReqwestTransport {
    client: Client,
}

impl Debug for ReqwestTransport {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReqwestTransport").finish()
    }
}

impl Default for ReqwestTransport {
    fn default() -> Self {
        Self::new()
    }
}

impl ReqwestTransport {
    /// Create a new `ReqwestTransport` with a default `reqwest::Client`.
    pub fn new() -> Self {
        let _guard = get_tokio_runtime().enter();
        let client = Client::builder().build().expect("build reqwest client");
        Self { client }
    }

    /// Create a `ReqwestTransport` from an existing `reqwest::Client`.
    pub fn from_client(client: Client) -> Self {
        Self { client }
    }

    /// Install this transport as the process-wide default HTTP transport for OpenDAL.
    pub fn install_default() {
        HttpTransporter::install_default(Self::new());
    }
}

impl HttpTransport for ReqwestTransport {
    fn fetch(
        &self,
        req: Request<Buffer>,
    ) -> impl Future<Output = Result<Response<HttpBody>>> + Send {
        let client = self.client.clone();
        RuntimeFuture::new(async move {
            let uri = req.uri().clone();
            let is_head = req.method() == http::Method::HEAD;
            let (parts, body) = req.into_parts();

            let mut reqwest_builder = client
                .request(parts.method, parts.uri.to_string())
                .version(parts.version)
                .headers(parts.headers);

            if !body.is_empty() {
                reqwest_builder = reqwest_builder.body(body.to_vec());
            }

            let reqwest_req = reqwest_builder.build().map_err(|err| {
                Error::new(ErrorKind::Unexpected, "build reqwest request")
                    .with_operation("reqwest::fetch")
                    .with_context("url", uri.to_string())
                    .set_source(err)
            })?;

            let resp = client.execute(reqwest_req).await.map_err(|err| {
                Error::new(ErrorKind::Unexpected, "send http request via reqwest")
                    .with_operation("reqwest::send")
                    .with_context("url", uri.to_string())
                    .set_source(err)
            })?;

            let status = resp.status();
            let version = resp.version();
            let mut headers = resp.headers().clone();

            let content_length = if is_head || parse_content_encoding(&headers)?.is_some() {
                None
            } else {
                parse_content_length(&headers)?
            };

            let stream = resp.bytes_stream().map(|res| {
                res.map(Buffer::from).map_err(|err| {
                    Error::new(ErrorKind::Unexpected, "read response body from reqwest")
                        .with_operation("reqwest::read")
                        .set_source(err)
                })
            });

            let bs = HttpBody::new(stream, content_length);

            let mut hr = Response::builder()
                .status(status)
                .version(version)
                .extension(uri);

            mem::swap(hr.headers_mut().unwrap(), &mut headers);

            let resp = hr.body(bs).expect("response must build succeed");
            Ok(resp)
        })
    }
}
