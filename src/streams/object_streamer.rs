use boltffi::*;

use std::sync::Arc;

use crate::error::ObjectStreamError;
use crate::streams::ObjectMeta;

#[export]
pub struct ObjectStreamer {
    books_subscription: Arc<EventSubscription<Result<ObjectMeta, ObjectStreamError>>>,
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
                    Err(e) => {
                        subscription_clone.push_event(Err(ObjectStreamError::ListFailed {
                            path: path.clone(),
                            error_message: e.to_string(),
                        }));
                        subscription_clone.unsubscribe();
                        return;
                    }
                };
                loop {
                    match lister.try_next().await {
                        Ok(Some(entry)) => {
                            if entry.metadata().is_file() && entry.name().ends_with("epub") {
                                let meta = ObjectMeta::from(entry.metadata())
                                    .with_path(entry.path().to_string());
                                subscription_clone.push_event(Ok(meta));
                            }
                        }
                        Ok(None) => break,
                        Err(e) => {
                            subscription_clone.push_event(Err(
                                ObjectStreamError::EntryReadFailed {
                                    path: path.clone(),
                                    error_message: e.to_string(),
                                },
                            ));
                            break;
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
impl ObjectStreamer {
    #[ffi_stream(item = Result<ObjectMeta, ObjectStreamError>)]
    pub fn get_streaming(&self) -> Arc<EventSubscription<Result<ObjectMeta, ObjectStreamError>>> {
        Arc::clone(&self.books_subscription)
    }
}
