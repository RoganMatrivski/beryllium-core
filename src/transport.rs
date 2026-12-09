use std::collections::HashMap;
use std::fmt::{Debug, Formatter};
use std::future::Future;
#[cfg(feature = "reqwest")]
use std::mem;
use std::pin::Pin;
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};

use async_trait::async_trait;
#[cfg(feature = "reqwest")]
use futures_util::StreamExt;
use http::{Request, Response};
#[cfg(feature = "reqwest")]
use opendal::raw::{parse_content_encoding, parse_content_length};
use opendal::{Buffer, Error, ErrorKind, HttpBody, HttpTransport, HttpTransporter};
#[cfg(feature = "reqwest")]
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

#[cfg(feature = "reqwest")]
mod reqwest_transport {
    use super::*;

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
        ) -> impl Future<Output = opendal::Result<Response<HttpBody>>> + Send {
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
}
#[cfg(feature = "reqwest")]
pub use reqwest_transport::ReqwestTransport;

/// An HTTP request representation passed across the FFI boundary to a platform-provided HTTP transport.
#[boltffi::data]
#[derive(Debug, Clone)]
pub struct FfiHttpRequest {
    pub method: String,
    pub url: String,
    pub headers: HashMap<String, String>,
    pub body: Option<Vec<u8>>,
}

/// An HTTP response representation received across the FFI boundary from a platform-provided HTTP transport.
#[boltffi::data]
#[derive(Debug, Clone)]
pub struct FfiHttpResponse {
    pub status_code: u16,
    pub headers: HashMap<String, String>,
    pub body: Vec<u8>,
}

/// An error that occurred while executing an HTTP request via the platform-provided transport.
#[boltffi::error]
#[derive(thiserror::Error, Debug, Clone)]
pub enum FfiHttpError {
    #[error("Network error: {error_message}")]
    Network { error_message: String },
    #[error("Timeout error: {error_message}")]
    Timeout { error_message: String },
    #[error("Transport error: {error_message}")]
    Other { error_message: String },
}

impl From<boltffi::UnexpectedFfiCallbackError> for FfiHttpError {
    fn from(err: boltffi::UnexpectedFfiCallbackError) -> Self {
        Self::Other {
            error_message: err.to_string(),
        }
    }
}

/// A callback trait that allows target platforms (e.g. Swift URLSession, Kotlin OkHttp)
/// to provide their own HTTP transport implementation across the FFI boundary.
#[boltffi::export]
#[async_trait]
pub trait PlatformHttpTransport: Send + Sync {
    async fn fetch(&self, req: FfiHttpRequest) -> Result<FfiHttpResponse, FfiHttpError>;
}

/// An OpenDAL `HttpTransport` adapter that forwards requests to a platform-provided `PlatformHttpTransport`.
#[derive(Clone)]
pub struct FfiTransportAdapter {
    inner: Arc<dyn PlatformHttpTransport>,
}

impl Debug for FfiTransportAdapter {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FfiTransportAdapter").finish()
    }
}

impl FfiTransportAdapter {
    /// Create a new `FfiTransportAdapter` wrapping an FFI-provided platform transport.
    pub fn new(inner: Arc<dyn PlatformHttpTransport>) -> Self {
        Self { inner }
    }

    /// Install this platform transport as the process-wide default HTTP transport for OpenDAL.
    pub fn install_default(inner: Arc<dyn PlatformHttpTransport>) {
        HttpTransporter::install_default(Self::new(inner));
    }
}

impl HttpTransport for FfiTransportAdapter {
    fn fetch(
        &self,
        req: Request<Buffer>,
    ) -> impl Future<Output = opendal::Result<Response<HttpBody>>> + Send {
        let inner = self.inner.clone();
        RuntimeFuture::new(async move {
            let uri = req.uri().clone();
            let is_head = req.method() == http::Method::HEAD;
            let (parts, body) = req.into_parts();

            let mut headers = HashMap::new();
            for (k, v) in parts.headers.iter() {
                if let Ok(val) = v.to_str() {
                    headers.insert(k.as_str().to_string(), val.to_string());
                }
            }

            let ffi_req = FfiHttpRequest {
                method: parts.method.to_string(),
                url: parts.uri.to_string(),
                headers,
                body: if body.is_empty() {
                    None
                } else {
                    Some(body.to_vec())
                },
            };

            let ffi_resp = inner.fetch(ffi_req).await.map_err(|err| {
                Error::new(ErrorKind::Unexpected, "platform http transport error")
                    .with_operation("ffi_transport::fetch")
                    .with_context("url", uri.to_string())
                    .set_source(err)
            })?;

            let status = http::StatusCode::from_u16(ffi_resp.status_code).map_err(|err| {
                Error::new(
                    ErrorKind::Unexpected,
                    "invalid http status code from platform",
                )
                .with_operation("ffi_transport::fetch")
                .with_context("status", ffi_resp.status_code.to_string())
                .set_source(err)
            })?;

            let mut hr = Response::builder().status(status).extension(uri);

            for (k, v) in ffi_resp.headers {
                if let (Ok(name), Ok(val)) = (
                    http::header::HeaderName::try_from(k.as_str()),
                    http::HeaderValue::try_from(v.as_str()),
                ) {
                    hr = hr.header(name, val);
                }
            }

            let body_len = ffi_resp.body.len() as u64;
            let content_length = if is_head { None } else { Some(body_len) };

            let stream = futures_util::stream::iter([Ok(Buffer::from(ffi_resp.body))]);

            let bs = HttpBody::new(stream, content_length);

            let resp = hr.body(bs).map_err(|err| {
                Error::new(
                    ErrorKind::Unexpected,
                    "build response from platform transport",
                )
                .with_operation("ffi_transport::fetch")
                .set_source(err)
            })?;

            Ok(resp)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct MockTransport;

    #[async_trait]
    impl PlatformHttpTransport for MockTransport {
        async fn fetch(&self, req: FfiHttpRequest) -> Result<FfiHttpResponse, FfiHttpError> {
            assert_eq!(req.method, "GET");
            assert_eq!(req.url, "https://example.com/test");

            let mut headers = HashMap::new();
            headers.insert("content-type".into(), "text/plain".into());

            Ok(FfiHttpResponse {
                status_code: 200,
                headers,
                body: b"hello from platform transport".to_vec(),
            })
        }
    }

    #[tokio::test]
    async fn test_ffi_transport_adapter_fetch() {
        let mock = Arc::new(MockTransport);
        let adapter = FfiTransportAdapter::new(mock);

        let req = http::Request::builder()
            .method("GET")
            .uri("https://example.com/test")
            .body(Buffer::new())
            .unwrap();

        let resp = adapter.fetch(req).await.unwrap();
        assert_eq!(resp.status(), 200);
        assert_eq!(resp.headers().get("content-type").unwrap(), "text/plain");

        let (_, mut body) = resp.into_parts();
        let buf = body.to_buffer().await.unwrap();
        assert_eq!(buf.to_vec(), b"hello from platform transport");
    }
}
