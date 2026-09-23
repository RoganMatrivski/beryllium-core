#[boltffi::error]
#[derive(thiserror::Error, Debug)]
pub enum Error {
    #[error("Resource not found: {path}")]
    NotFound { path: String },

    #[error("OpenDAL storage error: {0}")]
    Opendal(String),

    #[error("I/O error: {0}")]
    Io(String),

    #[error("Failed to acquire semaphore permit")]
    SemaphoreAcquire,

    #[error("Task execution failed (join error): {0}")]
    TaskJoin(String),

    #[error("Failed to process EPUB at [{path}]: {error_message}")]
    Epub { path: String, error_message: String },

    #[error("Configuration or initialization error: {0}")]
    Config(String),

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
        Error::Io(e.to_string())
    }
}

impl From<tokio::task::JoinError> for Error {
    fn from(e: tokio::task::JoinError) -> Self {
        Error::TaskJoin(e.to_string())
    }
}

impl From<eyre::Report> for Error {
    fn from(e: eyre::Report) -> Self {
        Error::Other(e.to_string())
    }
}
