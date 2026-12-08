#[boltffi::error]
#[derive(thiserror::Error, Debug)]
pub enum Error {
    #[error("Resource not found: {path}")]
    NotFound { path: String },

    #[error("OpenDAL storage error: {0}")]
    Opendal(String),

    #[error("I/O error: {0}")]
    Io(String),

    #[error("Task execution failed (join error): {0}")]
    TaskJoin(String),

    #[error("Configuration or initialization error: {0}")]
    Config(String),

    #[error("Check error: {0}")]
    Check(String),

    #[error("{0}")]
    Other(String),
}

#[boltffi::error]
#[derive(thiserror::Error, Debug)]
pub enum EpubStreamError {
    #[error("Failed to acquire semaphore permit")]
    SemaphoreAcquire,

    #[error("Failed to process EPUB at [{path}]: {error_message}")]
    Process { path: String, error_message: String },

    #[error("Task execution failed (join error): {0}")]
    TaskJoin(String),

    #[error("Storage error: {0}")]
    Storage(String),
}

#[boltffi::error]
#[derive(thiserror::Error, Debug)]
pub enum ObjectStreamError {
    #[error("Failed to list path [{path}]: {error_message}")]
    ListFailed { path: String, error_message: String },

    #[error("Failed to read next entry while listing [{path}]: {error_message}")]
    EntryReadFailed { path: String, error_message: String },
}

impl From<opendal::Error> for Error {
    fn from(e: opendal::Error) -> Self {
        // Callers need "missing" apart from real failures (e.g. no sync file yet).
        if e.kind() == opendal::ErrorKind::NotFound {
            Error::NotFound { path: e.to_string() }
        } else {
            Error::Opendal(e.to_string())
        }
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
