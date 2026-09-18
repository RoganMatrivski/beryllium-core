use boltffi::*;

use std::sync::Arc;

use crate::streams::ObjectMeta;

pub struct ObjectStreamer {
    books_subscription: Arc<EventSubscription<ObjectMeta>>,
}

impl ObjectStreamer {
    pub fn new(op: opendal::Operator, path: impl ToString, recursive: bool) -> Self {
        let books_subscription = Arc::new(EventSubscription::new(4096));
        let subscription_clone = Arc::clone(&books_subscription);
        let path = path.to_string();

        std::thread::spawn(move || {
            let rt = crate::transport::get_tokio_runtime();
            rt.block_on(async {
                use futures_util::TryStreamExt;
                let mut lister = match op.lister_with(&path).recursive(recursive).await {
                    Ok(l) => l,
                    Err(_) => {
                        subscription_clone.unsubscribe();
                        return;
                    }
                };
                while let Ok(Some(entry)) = lister.try_next().await {
                    if entry.metadata().is_file() && entry.name().ends_with("epub") {
                        let meta =
                            ObjectMeta::from(entry.metadata()).with_path(entry.path().to_string());
                        subscription_clone.push_event(meta);
                    }
                }
                subscription_clone.unsubscribe();
            });
        });

        Self { books_subscription }
    }
}

#[export]
impl ObjectStreamer {
    #[ffi_stream(item = ObjectMeta)]
    pub fn get_streaming(&self) -> Arc<EventSubscription<ObjectMeta>> {
        Arc::clone(&self.books_subscription)
    }
}
