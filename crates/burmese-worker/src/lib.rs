//! Worker supervisor and process pool.
pub mod sizing;

pub use sizing::{Sizing, cgroup_cpu_limit, cgroup_memory_max, memory_limit_kib, resolve_sizing};
