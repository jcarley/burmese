//! Worker-level errors.
use crate::pool::PoolError;

#[derive(Debug, thiserror::Error)]
pub enum WorkerError {
    #[error(transparent)]
    Pool(#[from] PoolError),
    #[error("{0}")]
    Other(String),
}
