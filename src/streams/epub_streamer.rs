use boltffi::*;
use tokio::sync::Mutex;

use std::sync::Arc;

use crate::epub;
use crate::error::EpubStreamError;

use crate::streams::ObjectMeta;

#[export]
pub struct EpubScanStreamer {
    scan_count_subscription: Arc<EventSubscription<usize>>,
    objects: Arc<Mutex<Vec<ObjectMeta>>>,
    op: opendal::Operator,
    include_cover: bool,
    include_toc: bool,
}

impl EpubScanStreamer {
    pub fn new(
        op: opendal::Operator,
        path: impl ToString,
        recursive: bool,
        include_cover: bool,
        include_toc: bool,
    ) -> Self {
        let scan_count_subscription = Arc::new(EventSubscription::new(4096));
        let subscription_clone = scan_count_subscription.clone();
        let path = path.to_string();
        let objects: Arc<Mutex<Vec<ObjectMeta>>> = Arc::new(Mutex::new(vec![]));
        let objects_clone = objects.clone();
        let op_clone = op.clone();

        std::thread::spawn(move || {
            let rt = crate::transport::get_tokio_runtime();
            rt.block_on(async {
                use futures_util::TryStreamExt;
                let mut lister = match op.clone().lister_with(&path).recursive(recursive).await {
                    Ok(l) => l,
                    Err(_) => {
                        subscription_clone.unsubscribe();
                        return;
                    }
                };

                let mut count = 0;
                let mut objvec = vec![];

                while let Ok(Some(entry)) = lister.try_next().await {
                    if entry.metadata().is_file() && entry.name().ends_with("epub") {
                        let meta =
                            ObjectMeta::from(entry.metadata()).with_path(entry.path().to_string());

                        objvec.push(meta);
                        count += 1;
                        subscription_clone.push_event(count);
                    }
                }

                objects_clone.lock().await.extend(objvec);
                subscription_clone.unsubscribe();
            });
        });

        Self {
            scan_count_subscription,
            op: op_clone,
            objects,
            include_cover,
            include_toc,
        }
    }
}

#[export]
impl EpubScanStreamer {
    #[ffi_stream(item = usize)]
    pub fn get_count_streaming(&self) -> Arc<EventSubscription<usize>> {
        Arc::clone(&self.scan_count_subscription)
    }

    pub fn get_epub_streamer(&self, max_concurrency: Option<usize>) -> EpubStreamer {
        EpubStreamer::new(
            self.op.clone(),
            self.objects.blocking_lock().clone(),
            max_concurrency.unwrap_or(16),
            self.include_cover,
            self.include_toc,
        )
    }
}

#[export]
pub struct EpubStreamer {
    books_subscription:
        Arc<EventSubscription<Result<(ObjectMeta, epub::EpubMeta), EpubStreamError>>>,
}

impl EpubStreamer {
    pub fn new(
        op: opendal::Operator,
        object_list: Vec<ObjectMeta>,
        semaphore_count: usize,
        include_cover: bool,
        include_toc: bool,
    ) -> Self {
        let books_subscription = Arc::new(EventSubscription::new(4096));
        let subscription_clone = Arc::clone(&books_subscription);

        std::thread::spawn(move || {
            let rt = crate::transport::get_tokio_runtime();
            rt.block_on(async {
                let op = op.clone();
                let mut join_set = tokio::task::JoinSet::new();
                let semaphore = std::sync::Arc::new(tokio::sync::Semaphore::new(semaphore_count));

                for obj in object_list {
                    let meta = obj;
                    let op_clone = op.clone();
                    let sem_clone = Arc::clone(&semaphore);

                    join_set.spawn(async move {
                        let _permit = sem_clone.acquire().await?;

                        let bookmeta = epub::EpubReader::new(op_clone)
                            .read_epub_metadata_with_options(&meta.path, include_cover, include_toc, Some(meta.size))
                            .await;

                        eyre::Ok((meta, bookmeta))
                    });
                }

                while let Some(res) = join_set.join_next().await {
                    let Ok(res) = res else {
                        subscription_clone.push_event(Err(EpubStreamError::TaskJoin(
                            "join error or task panicked".to_string(),
                        )));
                        continue;
                    };

                    match res {
                        Ok((meta, Ok(val))) => {
                            subscription_clone.push_event(Ok((meta, val)));
                        }
                        Ok((meta, Err(e))) => {
                            subscription_clone.push_event(Err(EpubStreamError::Process {
                                path: meta.path,
                                error_message: e.to_string(),
                            }));
                        }
                        Err(_) => {
                            subscription_clone.push_event(Err(EpubStreamError::SemaphoreAcquire));
                        }
                    }
                }
                subscription_clone.unsubscribe();
            });
        });

        Self { books_subscription }
    }
}

#[export]
impl EpubStreamer {
    #[ffi_stream(item = Result<(ObjectMeta, epub::EpubMeta), EpubStreamError>)]
    pub fn get_streaming(
        &self,
    ) -> Arc<EventSubscription<Result<(ObjectMeta, epub::EpubMeta), EpubStreamError>>> {
        Arc::clone(&self.books_subscription)
    }
}
