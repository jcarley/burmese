//! Worker-level errors.
use crate::pool::PoolError;

#[derive(Debug, thiserror::Error)]
pub enum WorkerError {
    #[error(transparent)]
    Pool(#[from] PoolError),
    /// A second SIGINT/SIGTERM killed the pool before running tasks finished.
    #[error("cold shutdown: running tasks were killed")]
    ColdShutdown,
    #[error("{0}")]
    Other(String),
}
