#[boltffi::error]
#[derive(thiserror::Error, Debug)]
pub enum Error {
    #[error("resource not found")]
    NotFound,
    #[error("OpenDAL error: {0}")]
    Opendal(String),
    #[error("Failed to acquire semaphore")]
    SemaphoreAcquire,
    #[error("Failed to get EPUB metadata for [{path}]: {message}")]
    Epub { path: String, message: String },
    #[error("{0}")]
    Other(String),
}

impl From<opendal::Error> for Error {
    fn from(e: opendal::Error) -> Self {
        Error::Opendal(e.to_string())
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Other(e.to_string())
    }
}

impl From<tokio::task::JoinError> for Error {
    fn from(e: tokio::task::JoinError) -> Self {
        Error::Other(e.to_string())
    }
}

impl From<eyre::Report> for Error {
    fn from(e: eyre::Report) -> Self {
        Error::Other(e.to_string())
    }
}
