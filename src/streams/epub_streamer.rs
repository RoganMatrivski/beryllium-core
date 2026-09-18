use boltffi::*;
use tokio::sync::Mutex;

use std::sync::Arc;

use crate::epub;

use crate::streams::ObjectMeta;

pub struct EpubScanStreamer {
    scan_count_producer: Arc<StreamProducer<usize>>,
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
        let scan_count_producer = Arc::new(StreamProducer::new(4096));
        let producer_clone = scan_count_producer.clone();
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
                    Err(_) => return,
                };

                let mut count = 0;
                let mut objvec = vec![];

                while let Ok(Some(entry)) = lister.try_next().await {
                    if entry.metadata().is_file() && entry.name().ends_with("epub") {
                        let meta =
                            ObjectMeta::from(entry.metadata()).with_path(entry.path().to_string());

                        objvec.push(meta);
                        count += 1;
                        producer_clone.push(count);
                    }
                }

                objects_clone.lock().await.extend(objvec);
            });
        });

        Self {
            scan_count_producer,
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
        self.scan_count_producer.subscribe()
    }

    pub fn get_epub_streamer(&self) -> EpubStreamer {
        EpubStreamer::new(
            self.op.clone(),
            self.objects.blocking_lock().clone(),
            self.include_cover,
            self.include_toc,
        )
    }
}

pub struct EpubStreamer {
    books_producer: Arc<StreamProducer<(ObjectMeta, epub::EpubMeta)>>,
}

impl EpubStreamer {
    pub fn new(
        op: opendal::Operator,
        object_list: Vec<ObjectMeta>,
        include_cover: bool,
        include_toc: bool,
    ) -> Self {
        let books_producer = Arc::new(StreamProducer::new(4096));
        let producer_clone = Arc::clone(&books_producer);

        std::thread::spawn(move || {
            let rt = crate::transport::get_tokio_runtime();
            rt.block_on(async {
                let op = op.clone();
                let mut join_set = tokio::task::JoinSet::new();
                let semaphore = std::sync::Arc::new(tokio::sync::Semaphore::new(4));

                for obj in object_list {
                    let meta = obj;
                    let op_clone = op.clone();
                    let sem_clone = Arc::clone(&semaphore);

                    join_set.spawn(async move {
                        let _permit = sem_clone.acquire().await.expect("semaphore acquire");
                        let bookmeta = epub::EpubReader::new(op_clone)
                            .read_epub_metadata_with_options(&meta.path, include_cover, include_toc)
                            .await
                            .expect("Failed to get meta");
                        (meta, bookmeta)
                    });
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
impl EpubStreamer {
    #[ffi_stream(item = (ObjectMeta, epub::EpubMeta))]
    pub fn get_streaming(&self) -> Arc<EventSubscription<(ObjectMeta, epub::EpubMeta)>> {
        self.books_producer.subscribe()
    }
}
