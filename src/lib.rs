use boltffi::*;
use opendal::{OperationContext, Operator};
use std::collections::HashMap;

use crate::error::Error;

boltffi::scaffolding!();

use crate::{
    streams::{ObjectMeta, ObjectStreamer, epub_streamer::EpubScanStreamer},
    transport::{FfiTransportAdapter, PlatformHttpTransport},
};
#[cfg(feature = "reqwest")]
use crate::transport::ReqwestTransport;

pub mod debug_err;
pub mod epub;
pub mod error;
pub mod streams;
pub mod transport;

#[export]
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
    pub fn new(scheme: String, cfg: HashMap<String, String>) -> Result<Self, Error> {
        let op = Operator::via_iter(&scheme, cfg).map_err(|e| Error::Config(e.to_string()))?;

        // Without reqwest (Android packs) there's no built-in HTTP client: HTTP-backed
        // operations fail with OpenDAL's own error, so platforms use `new_with_transport`.
        #[cfg(feature = "reqwest")]
        let op = {
            use opendal::HttpTransporter;
            ReqwestTransport::install_default();
            op.with_context(
                OperationContext::new()
                    .with_http_transport(HttpTransporter::new(ReqwestTransport::new())),
            )
        };

        Ok(Self { op })
    }

    pub fn new_with_transport(
        scheme: String,
        cfg: HashMap<String, String>,
        transport: std::sync::Arc<dyn PlatformHttpTransport>,
    ) -> Result<Self, Error> {
        use opendal::HttpTransporter;

        let adapter = FfiTransportAdapter::new(transport);
        let op = Operator::via_iter(&scheme, cfg)
            .map_err(|e| Error::Config(e.to_string()))?.with_context(
            OperationContext::new().with_http_transport(HttpTransporter::new(adapter)),
        );

        Ok(Self { op })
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
        size: Option<u64>,
    ) -> Result<epub::EpubMeta, Error> {
        Ok(epub::EpubReader::new(self.op.clone())
            .read_epub_metadata_with_options(&path, include_cover, include_toc, size)
            .await?)
    }

    /** Every file under [path], not only EPUBs. */
    pub async fn list(&self, path: String, recursive: bool) -> Result<Vec<ObjectMeta>, Error> {
        let res = self.op.list_with(&path).recursive(recursive).await?;
        Ok(res
            .into_iter()
            .filter(|e| e.metadata().is_file())
            .map(|x| ObjectMeta::from(x.metadata()).with_path(x.path().to_string()))
            .collect::<Vec<_>>())
    }

    pub async fn write(&self, path: String, data: Vec<u8>) -> Result<(), Error> {
        self.op.write(&path, data).await?;
        Ok(())
    }

    pub async fn get_book(&self, path: String) -> Result<Vec<u8>, Error> {
        Ok(self.op.read(&path).await?.to_vec())
    }

    /// Up to `len` bytes from `offset`, so callers can download a large file in bounded pieces.
    pub async fn read_range(&self, path: String, offset: u64, len: u64) -> Result<Vec<u8>, Error> {
        Ok(self.op.read_with(&path).range(offset..offset + len).await?.to_vec())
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
