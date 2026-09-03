use std::fmt::{Debug, Formatter};
use std::future::{self, Future};
use std::io::Read;
use std::mem;
use std::sync::Arc;

use futures_util::future as futures_future;
use opendal::raw::{parse_content_encoding, parse_content_length};
use opendal::{Buffer, Error, ErrorKind, HttpBody, HttpTransport, HttpTransporter, Result};
use ureq::http::{self, Request, Response};

/// A synchronous HTTP transport for OpenDAL using `ureq::Agent`.
#[derive(Clone)]
pub struct UreqTransport {
    agent: Arc<ureq::Agent>,
}

impl Debug for UreqTransport {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UreqTransport").finish()
    }
}

impl Default for UreqTransport {
    fn default() -> Self {
        Self::new()
    }
}

impl UreqTransport {
    /// Create a new `UreqTransport` with a default `ureq::Agent` configured to not treat HTTP status codes as errors.
    pub fn new() -> Self {
        let agent = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .build()
            .into();
        Self {
            agent: Arc::new(agent),
        }
    }

    /// Create a `UreqTransport` from an existing `ureq::Agent`.
    pub fn from_agent(agent: ureq::Agent) -> Self {
        Self {
            agent: Arc::new(agent),
        }
    }

    /// Install this transport as the process-wide default HTTP transport for OpenDAL.
    pub fn install_default() {
        HttpTransporter::install_default(Self::new());
    }
}

impl HttpTransport for UreqTransport {
    fn fetch(
        &self,
        req: Request<Buffer>,
    ) -> impl Future<Output = Result<Response<HttpBody>>> + Send {
        let res = self.fetch_sync(req);
        future::ready(res)
    }
}

impl UreqTransport {
    fn fetch_sync(&self, req: Request<Buffer>) -> Result<Response<HttpBody>> {
        let uri = req.uri().clone();
        let is_head = req.method() == http::Method::HEAD;
        let (parts, body) = req.into_parts();

        let mut ureq_req = http::Request::builder()
            .method(parts.method)
            .uri(uri.clone())
            .version(parts.version);

        if let Some(range) = parts.headers.get("range") {
            eprintln!(
                "READ: {:?}",
                range
                    .to_str()
                    .map(|x| {
                        let split = x[6..].split("-").collect::<Vec<_>>();
                        let start = split[0].parse::<u64>().unwrap_or(0);
                        let end = split[1].parse::<u64>().unwrap_or(0);
                        end - start
                    })
                    .unwrap_or(0)
            );
        }

        for (k, v) in parts.headers.iter() {
            ureq_req = ureq_req.header(k, v);
        }

        let body_bytes: Vec<u8> = if body.is_empty() {
            Vec::new()
        } else {
            body.to_vec()
        };

        let final_req = ureq_req.body(body_bytes).map_err(|err| {
            Error::new(ErrorKind::Unexpected, "build ureq request")
                .with_operation("ureq::fetch")
                .with_context("url", uri.to_string())
                .set_source(err)
        })?;

        let mut resp = self.agent.run(final_req).map_err(|err| {
            Error::new(ErrorKind::Unexpected, "send http request via ureq")
                .with_operation("ureq::send")
                .with_context("url", uri.to_string())
                .set_source(err)
        })?;

        let content_length = if is_head || parse_content_encoding(resp.headers())?.is_some() {
            None
        } else {
            parse_content_length(resp.headers())?
        };

        let mut hr = Response::builder()
            .status(resp.status())
            .version(resp.version())
            .extension(uri.clone());

        mem::swap(hr.headers_mut().unwrap(), resp.headers_mut());

        // Read response body synchronously
        let mut reader = resp.into_body().into_reader();
        let mut response_bytes = Vec::new();
        reader.read_to_end(&mut response_bytes).map_err(|err| {
            Error::new(ErrorKind::Unexpected, "read response body from ureq")
                .with_operation("ureq::read")
                .with_context("url", uri.to_string())
                .set_source(err)
        })?;

        let buffer = Buffer::from(response_bytes);
        let stream = futures_util::stream::once(futures_future::ok(buffer));
        let bs = HttpBody::new(stream, content_length);

        let resp = hr.body(bs).expect("response must build succeed");
        Ok(resp)
    }
}
