use scylla::errors::NextRowError;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum StreamError {
    #[error("NextRowError: {0}")]
    Row(#[from] NextRowError),
    #[error("Json error: {0}")]
    Json(#[from] serde_json::Error),
}