use boltffi::*;
use opendal::{OperationContext, Operator};
use std::collections::HashMap;

use crate::{
    streams::{ObjectMeta, ObjectStreamer, epub_streamer::EpubScanStreamer},
    transport::ReqwestTransport,
};

pub mod epub;
pub mod streams;
pub mod transport;

#[error]
#[derive(Debug)]
pub struct AppError {
    pub message: String,
}

impl std::fmt::Display for AppError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl From<eyre::Report> for AppError {
    fn from(e: eyre::Report) -> Self {
        AppError {
            message: e.to_string(),
        }
    }
}

pub type AppResult<T> = Result<T, AppError>;

pub struct BerylliumCore {
    op: opendal::Operator,
}

fn register_schema() {
    use opendal::services::*;

    let registry = opendal::OperatorRegistry::get();

    register_b2_service(&registry);
    register_memory_service(&registry);
}

impl BerylliumCore {
    pub fn from_op(op: opendal::Operator) -> Self {
        Self { op }
    }
}

#[export]
#[beryllium_core_derive::wrap_err_impl]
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
                ("root".to_string(), "lightnovels/".into()),
            ]),
        )
    }

    pub fn new(scheme: String, cfg: HashMap<String, String>) -> Self {
        ReqwestTransport::install_default();

        use opendal::HttpTransporter;

        register_schema();

        let transport = ReqwestTransport::new();
        let op = Operator::via_iter(&scheme, cfg).unwrap().with_context(
            OperationContext::new().with_http_transport(HttpTransporter::new(transport)),
        );

        Self { op }
    }

    pub async fn get_books(&self) -> Result<Vec<ObjectMeta>, AppError> {
        let res = self.op.list_with("").recursive(true).await?;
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
    ) -> Result<epub::EpubMeta, AppError> {
        Ok(epub::EpubReader::new(self.op.clone())
            .read_epub_metadata_with_options(&path, include_cover, include_toc)
            .await?)
    }

    pub async fn get_book(&self, path: String) -> Result<Vec<u8>, AppError> {
        Ok(self.op.read(&path).await?.to_vec())
    }

    pub async fn get_presigned_read(
        &self,
        path: String,
        ttl_secs: u64,
    ) -> Result<String, AppError> {
        Ok(self
            .op
            .presign_read(&path, std::time::Duration::from_secs(ttl_secs))
            .await?
            .uri()
            .to_string())
    }

    pub async fn stat(&self, path: String) -> Result<ObjectMeta, AppError> {
        Ok(ObjectMeta::from(&self.op.stat(&path).await?).with_path(path))
    }

    pub fn get_supported_storage_backends() -> Vec<String> {
        opendal::OperatorRegistry::get()
            .schemes()
            .into_iter()
            .collect()
    }

    pub async fn delete(&self, path: String) -> Result<(), AppError> {
        Ok(self.op.delete(&path).await?)
    }

    pub async fn rename(&self, from: String, to: String) -> Result<(), AppError> {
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

    pub fn test_asdf(&self) -> Result<Vec<(u64, u64)>, AppError> {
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

                    let result = newself.get_book_metadata(path, false, false).await;

                    let end = base.elapsed().as_millis() as u64;

                    (start, end, result)
                });
            }

            let mut results = vec![];

            while let Some(res) = joinset.join_next().await {
                let (start, end, res) = res?;

                if res.is_ok() {
                    results.push((start, end));
                }
            }

            Ok(results)
        })
    }

    pub async fn test_reqwest(&self) -> Result<String, AppError> {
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
}
