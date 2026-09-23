use boltffi::*;

#[error]
#[derive(Debug)]
pub struct DebugAppError {
    pub message: String,
}

impl std::fmt::Display for DebugAppError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.message)
    }
}

impl From<eyre::Report> for DebugAppError {
    fn from(e: eyre::Report) -> Self {
        DebugAppError {
            message: e.to_string(),
        }
    }
}

pub type DebugAppResult<T> = Result<T, DebugAppError>;
