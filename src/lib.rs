use boltffi::*;
use opendal::{OperationContext, Operator};
use std::collections::HashMap;

use crate::error::Error;

use crate::{
    debug_err::DebugAppError,
    streams::{ObjectMeta, ObjectStreamer, epub_streamer::EpubScanStreamer},
    transport::{FfiTransportAdapter, PlatformHttpTransport, ReqwestTransport},
};

pub mod debug_err;
pub mod epub;
pub mod error;
pub mod streams;
pub mod transport;

pub struct BerylliumCore {
    op: opendal::Operator,
}

impl BerylliumCore {
    pub fn from_op(op: opendal::Operator) -> Self {
        Self { op }
    }
}

#[export]
impl BerylliumCore {
    pub fn new_test() -> Self {
        Self::new(
            "b2".into(),
            HashMap::from([
                (
                    "application_key_id".to_string(),
                    "XXXXXXXXXXXXXXXXXXXXXXXXX".into(),
                ),
                (
                    "application_key".to_string(),
                    "XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX".into(),
                ),
                ("bucket".to_string(), "RGMT-Books".into()),
                ("bucket_id".to_string(), "XXXXXXXXXXXXXXXXXXXXXXXX".into()),
                ("root".to_string(), "lightnovels/".into()), // testbooks/
            ]),
        )
    }

    pub fn new(scheme: String, cfg: HashMap<String, String>) -> Self {
        ReqwestTransport::install_default();

        use opendal::HttpTransporter;

        let transport = ReqwestTransport::new();
        let op = Operator::via_iter(&scheme, cfg).unwrap().with_context(
            OperationContext::new().with_http_transport(HttpTransporter::new(transport)),
        );

        Self { op }
    }

    pub fn new_with_transport(
        scheme: String,
        cfg: HashMap<String, String>,
        transport: std::sync::Arc<dyn PlatformHttpTransport>,
    ) -> Self {
        use opendal::HttpTransporter;

        let adapter = FfiTransportAdapter::new(transport);
        let op = Operator::via_iter(&scheme, cfg).unwrap().with_context(
            OperationContext::new().with_http_transport(HttpTransporter::new(adapter)),
        );

        Self { op }
    }

    pub async fn check(&self) -> Result<(), Error> {
        self.op
            .check()
            .await
            .map_err(|e| Error::Check(e.to_string()))
    }

    pub async fn get_books(&self, path: String, recursive: bool) -> Result<Vec<ObjectMeta>, Error> {
        let res = self.op.list_with(&path).recursive(recursive).await?;
        Ok(res
            .into_iter()
            .filter(|e| e.metadata().is_file() && e.name().ends_with("epub"))
            .map(|x| ObjectMeta::from(x.metadata()).with_path(x.path().to_string()))
            .collect::<Vec<_>>())
    }

    pub async fn get_book_metadata(
        &self,
        path: String,
        include_cover: bool,
        include_toc: bool,
    ) -> Result<epub::EpubMeta, Error> {
        Ok(epub::EpubReader::new(self.op.clone())
            .read_epub_metadata_with_options(&path, include_cover, include_toc)
            .await?)
    }

    pub async fn get_book(&self, path: String) -> Result<Vec<u8>, Error> {
        Ok(self.op.read(&path).await?.to_vec())
    }

    pub async fn get_presigned_read(&self, path: String, ttl_secs: u64) -> Result<String, Error> {
        Ok(self
            .op
            .presign_read(&path, std::time::Duration::from_secs(ttl_secs))
            .await?
            .uri()
            .to_string())
    }

    pub async fn stat(&self, path: String) -> Result<ObjectMeta, Error> {
        Ok(ObjectMeta::from(&self.op.stat(&path).await?).with_path(path))
    }

    pub fn get_supported_storage_backends(&self) -> Vec<String> {
        opendal::OperatorRegistry::get()
            .schemes()
            .into_iter()
            .collect()
    }

    pub async fn delete(&self, path: String) -> Result<(), Error> {
        Ok(self.op.delete(&path).await?)
    }

    pub async fn rename(&self, from: String, to: String) -> Result<(), Error> {
        Ok(self.op.rename(&from, &to).await?)
    }

    pub fn get_books_streamer(&self, path: String, recursive: bool) -> ObjectStreamer {
        ObjectStreamer::new(self.op.clone(), path, recursive)
    }

    pub fn get_books_meta_streamer(
        &self,
        path: String,
        recursive: bool,
        include_cover: bool,
        include_toc: bool,
    ) -> EpubScanStreamer {
        EpubScanStreamer::new(self.op.clone(), path, recursive, include_cover, include_toc)
    }
}

#[data]
#[derive(Debug, Clone)]
pub struct ElapsedResult {
    pub path: String,
    pub start: u64,
    pub end: u64,
    pub thread_id: String,
}

#[export]
#[beryllium_core_derive::wrap_err_impl]
impl BerylliumCore {
    pub async fn test(&self) -> Vec<String> {
        match self.op.list("").await {
            Ok(entries) => {
                let names: Vec<String> =
                    entries.into_iter().map(|x| x.name().to_string()).collect();
                if names.is_empty() {
                    vec!["<empty list, no error>".to_string()]
                } else {
                    names
                }
            }
            Err(e) => vec![format!("ERROR: {e}")],
        }
    }

    pub fn test_asdfa(&self) -> Result<Vec<ElapsedResult>, DebugAppError> {
        let base = std::time::Instant::now();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;
        rt.block_on(async {
            let books = self.op.list("").await?;
            let mut joinset = tokio::task::JoinSet::new();
            for job in books {
                let newself = Self::from_op(self.op.clone());
                let path = job.path().to_string();
                joinset.spawn(async move {
                    let start = base.elapsed().as_millis() as u64;
                    let thread_id = format!("{:?}", std::thread::current().id());
                    let result = newself.get_book_metadata(path.clone(), false, false).await;
                    let end = base.elapsed().as_millis() as u64;
                    (path, start, end, thread_id, result)
                });
            }
            let mut results = vec![];
            while let Some(res) = joinset.join_next().await {
                let (path, start, end, thread_id, res) = res?;
                if res.is_ok() {
                    results.push(ElapsedResult {
                        path,
                        start,
                        end,
                        thread_id,
                    });
                }
            }
            Ok(results)
        })
    }

    pub async fn test_reqwest(&self) -> Result<String, DebugAppError> {
        let fut = async {
            let client = reqwest::Client::new();
            let res = client
                .get("https://httpbin.org/get")
                .send()
                .await?
                .text()
                .await?;
            Ok(res)
        };
        crate::transport::RuntimeFuture::new(fut).await
    }

    pub async fn test_etag(&self) -> Result<u64, DebugAppError> {
        Ok(streams::object_meta::fingerprint(self.stat(
            "Reborn as a Space Mercenary_ I Woke Up Piloting the Strongest Starship! Vol. 12.epub"
                .into(),
        )
        .await.unwrap()))
    }
}
