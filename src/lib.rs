use std::collections::HashMap;
use std::sync::Arc;

use boltffi::*;
use opendal::{OperationContext, Operator};

use crate::transport::ReqwestTransport;

pub mod epub;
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
    ) -> Result<epub::EpubMeta, AppError> {
        Ok(epub::read_epub_metadata_with_options(self.op.clone(), &path, include_cover).await?)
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

                    let result = newself.get_book_metadata(path, false).await;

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

    pub fn get_books_streamer(&self) -> BookStreamer {
        BookStreamer::new(self.op.clone())
    }

    pub fn get_books_meta_streamer(&self) -> BookMetaStreamer {
        BookMetaStreamer::new(self.op.clone())
    }
}

pub struct BookStreamer {
    books_producer: Arc<StreamProducer<ObjectMeta>>,
}

impl BookStreamer {
    pub fn new(op: opendal::Operator) -> Self {
        let books_producer = Arc::new(StreamProducer::new(4096));
        let producer_clone = Arc::clone(&books_producer);

        std::thread::spawn(move || {
            let rt = crate::transport::get_tokio_runtime();
            rt.block_on(async {
                use futures_util::TryStreamExt;
                let mut lister = match op.lister_with("").recursive(true).await {
                    Ok(l) => l,
                    Err(_) => return,
                };
                while let Ok(Some(entry)) = lister.try_next().await {
                    if entry.metadata().is_file() && entry.name().ends_with("epub") {
                        let meta =
                            ObjectMeta::from(entry.metadata()).with_path(entry.path().to_string());
                        producer_clone.push(meta);
                    }
                }
            });
        });

        Self { books_producer }
    }
}

#[export]
impl BookStreamer {
    #[ffi_stream(item = ObjectMeta)]
    pub fn get_books_streaming(&self) -> Arc<EventSubscription<ObjectMeta>> {
        self.books_producer.subscribe()
    }
}

pub struct BookMetaStreamer {
    books_producer: Arc<StreamProducer<(ObjectMeta, epub::EpubMeta)>>,
}

impl BookMetaStreamer {
    pub fn new(op: opendal::Operator) -> Self {
        let books_producer = Arc::new(StreamProducer::new(4096));
        let producer_clone = Arc::clone(&books_producer);

        std::thread::spawn(move || {
            let rt = crate::transport::get_tokio_runtime();
            rt.block_on(async {
                use futures_util::TryStreamExt;
                let mut lister = match op.clone().lister_with("").recursive(true).await {
                    Ok(l) => l,
                    Err(_) => return,
                };
                let mut join_set = tokio::task::JoinSet::new();
                let semaphore = std::sync::Arc::new(tokio::sync::Semaphore::new(4));

                while let Ok(Some(entry)) = lister.try_next().await {
                    if entry.metadata().is_file() && entry.name().ends_with("epub") {
                        let meta =
                            ObjectMeta::from(entry.metadata()).with_path(entry.path().to_string());
                        let op_clone = op.clone();
                        let path = entry.path().to_string();
                        let sem_clone = Arc::clone(&semaphore);

                        join_set.spawn(async move {
                            let _permit = sem_clone.acquire().await.expect("semaphore acquire");
                            let bookmeta = epub::read_epub_metadata(op_clone, &path)
                                .await
                                .expect("Failed to get meta");
                            (meta, bookmeta)
                        });
                    }
                }

                while let Some(res) = join_set.join_next().await {
                    if let Ok(item) = res {
                        producer_clone.push(item);
                    }
                }
            });
        });

        Self { books_producer }
    }
}

#[export]
impl BookMetaStreamer {
    #[ffi_stream(item = (ObjectMeta, epub::EpubMeta))]
    pub fn get_books_streaming(&self) -> Arc<EventSubscription<(ObjectMeta, epub::EpubMeta)>> {
        self.books_producer.subscribe()
    }
}

#[data]
#[derive(Clone)]
pub struct ObjectMeta {
    pub path: String,
    pub size: u64,
    pub last_modified: u64,
    pub etag: String,
    pub is_file: bool,
}

impl From<&opendal::Metadata> for ObjectMeta {
    fn from(value: &opendal::Metadata) -> Self {
        Self {
            path: "".into(),
            size: value.content_length(),
            last_modified: value
                .last_modified()
                .map(|x| x.into_inner().as_millisecond() as u64)
                .unwrap_or_default(),
            etag: value.etag().unwrap_or_default().to_string(),
            is_file: value.is_file(),
        }
    }
}

impl ObjectMeta {
    pub fn with_path(self, path: String) -> Self {
        Self { path, ..self }
    }
}
