//! Worker supervisor and process pool.
pub mod config;
pub mod consumer;
pub mod error;
pub mod ipc;
pub mod options;
pub mod pool;
pub mod rate;
pub mod run;
pub mod sizing;

pub use config::{StartMethod, WorkerConfig, default_hostname};
pub use consumer::{Consumer, build_job};
pub use error::WorkerError;
pub use options::TaskOptions;
pub use pool::{
    Executor, ExitStatus, Job, Outcome, OutcomeState, PoolError, ProcessPool, Slot, WorkerInfo,
};
pub use run::run;
pub use sizing::{
    Sizing, cgroup_cpu_limit, cgroup_memory_max, memory_limit_kib, resolve_cpu_limit,
    resolve_memory_max, resolve_sizing,
};
