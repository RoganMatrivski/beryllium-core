use boltffi::*;

use std::sync::Arc;

use crate::streams::ObjectMeta;

pub struct ObjectStreamer {
    books_producer: Arc<StreamProducer<ObjectMeta>>,
}

impl ObjectStreamer {
    pub fn new(op: opendal::Operator, path: impl ToString, recursive: bool) -> Self {
        let books_producer = Arc::new(StreamProducer::new(4096));
        let producer_clone = Arc::clone(&books_producer);
        let path = path.to_string();

        std::thread::spawn(move || {
            let rt = crate::transport::get_tokio_runtime();
            rt.block_on(async {
                use futures_util::TryStreamExt;
                let mut lister = match op.lister_with(&path).recursive(recursive).await {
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
impl ObjectStreamer {
    #[ffi_stream(item = ObjectMeta)]
    pub fn get_streaming(&self) -> Arc<EventSubscription<ObjectMeta>> {
        self.books_producer.subscribe()
    }
}
