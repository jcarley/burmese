//! Process/thread sizing and the per-process memory limit.
//!
//! `-c` keeps Celery's meaning (total concurrent tasks). Processes default to
//! the cgroup v2 CPU limit, threads to `ceil(c / processes)` (8 without `-c`).
use std::path::Path;

/// Production cgroup v2 mount point.
pub const CGROUP_ROOT: &str = "/sys/fs/cgroup";

/// Default threads per process when `-c` isn't given.
pub const DEFAULT_THREADS: usize = 8;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Sizing {
    pub processes: usize,
    pub threads: usize,
    /// Total in-flight jobs across all processes; never more than `processes * threads`.
    pub concurrency: usize,
}

pub fn resolve_sizing(
    c: Option<usize>,
    processes: Option<usize>,
    threads: Option<usize>,
    cpu_limit: Option<f64>,
    cpus: usize,
) -> Sizing {
    let c = c.map(|c| c.max(1));
    let from_cpu = cpu_limit
        .filter(|l| l.is_finite() && *l > 0.0)
        .map(|l| l.ceil() as usize);
    let mut processes = processes.or(from_cpu).unwrap_or(cpus).max(1);
    if let Some(c) = c {
        processes = processes.min(c);
    }
    let threads = threads
        .or(c.map(|c| c.div_ceil(processes)))
        .unwrap_or(DEFAULT_THREADS)
        .max(1);
    let capacity = processes * threads;
    let concurrency = c.unwrap_or(capacity).min(capacity);
    Sizing {
        processes,
        threads,
        concurrency,
    }
}

fn read_trimmed(path: &Path) -> Option<String> {
    std::fs::read_to_string(path)
        .ok()
        .map(|s| s.trim().to_owned())
}

/// CPU limit from `<root>/cpu.max` (`"quota period"`); `"max period"` means none.
pub fn cgroup_cpu_limit(root: &Path) -> Option<f64> {
    let body = read_trimmed(&root.join("cpu.max"))?;
    let mut parts = body.split_whitespace();
    let quota: f64 = parts.next()?.parse().ok()?; // "max" doesn't parse: no limit
    let period: f64 = parts.next()?.parse().ok()?;
    (quota > 0.0 && period > 0.0).then(|| quota / period)
}

/// `<root>/memory.max` in bytes; `"max"` means none.
pub fn cgroup_memory_max(root: &Path) -> Option<u64> {
    read_trimmed(&root.join("memory.max"))?.parse().ok() // "max" doesn't parse: no limit
}

/// Peak-RSS limit per worker process, in KiB.
pub fn memory_limit_kib(
    max_memory_per_child: Option<u64>,
    memory_max: Option<u64>,
    supervisor_rss_kib: u64,
    processes: usize,
) -> Option<u64> {
    if max_memory_per_child.is_some() {
        return max_memory_per_child;
    }
    let budget_kib = (memory_max? as f64 * 0.8 / 1024.0) as u64;
    Some(budget_kib.saturating_sub(supervisor_rss_kib) / processes.max(1) as u64)
}

/// The container's CPU limit from the production cgroup root (Linux only).
pub fn system_cpu_limit() -> Option<f64> {
    if cfg!(target_os = "linux") {
        cgroup_cpu_limit(Path::new(CGROUP_ROOT))
    } else {
        None
    }
}

/// The container's memory limit in bytes (Linux only).
pub fn system_memory_max() -> Option<u64> {
    if cfg!(target_os = "linux") {
        cgroup_memory_max(Path::new(CGROUP_ROOT))
    } else {
        None
    }
}

/// Number of CPUs visible to this process.
pub fn cpu_count() -> usize {
    std::thread::available_parallelism().map_or(1, |n| n.get())
}

/// Peak RSS of this (supervisor) process in KiB. `ru_maxrss` is KiB on Linux
/// and bytes on macOS.
pub fn self_peak_rss_kib() -> u64 {
    // SAFETY: getrusage only writes into the zeroed struct we pass.
    let maxrss = unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        if libc::getrusage(libc::RUSAGE_SELF, &mut usage) != 0 {
            return 0;
        }
        usage.ru_maxrss.max(0) as u64
    };
    if cfg!(target_os = "macos") {
        maxrss / 1024
    } else {
        maxrss
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn defaults_from_cpu_limit() {
        let s = resolve_sizing(None, None, None, Some(2.0), 8);
        assert_eq!(
            s,
            Sizing {
                processes: 2,
                threads: 8,
                concurrency: 16
            }
        );
    }

    #[test]
    fn defaults_from_cpu_count() {
        let s = resolve_sizing(None, None, None, None, 4);
        assert_eq!((s.processes, s.threads, s.concurrency), (4, 8, 32));
    }

    #[test]
    fn fractional_cpu_limit_rounds_up() {
        let s = resolve_sizing(None, None, None, Some(0.5), 8);
        assert_eq!(s.processes, 1);
        let s = resolve_sizing(None, None, None, Some(1.2), 8);
        assert_eq!(s.processes, 2);
    }

    #[test]
    fn c_splits_across_processes() {
        let s = resolve_sizing(Some(16), None, None, None, 4);
        assert_eq!(
            s,
            Sizing {
                processes: 4,
                threads: 4,
                concurrency: 16
            }
        );
    }

    #[test]
    fn c_not_divisible() {
        let s = resolve_sizing(Some(5), None, None, Some(2.0), 8);
        assert_eq!(
            s,
            Sizing {
                processes: 2,
                threads: 3,
                concurrency: 5
            }
        );
    }

    #[test]
    fn processes_capped_by_c() {
        let s = resolve_sizing(Some(2), Some(4), None, None, 8);
        assert_eq!(s.processes, 2);
        assert_eq!(s.threads, 1);
        assert_eq!(s.concurrency, 2);
    }

    #[test]
    fn concurrency_capped_by_capacity() {
        let s = resolve_sizing(Some(10), Some(2), Some(3), None, 8);
        assert_eq!((s.processes, s.threads, s.concurrency), (2, 3, 6));
    }

    #[test]
    fn explicit_processes_and_threads() {
        let s = resolve_sizing(None, Some(2), Some(3), Some(8.0), 16);
        assert_eq!((s.processes, s.threads, s.concurrency), (2, 3, 6));
    }

    #[test]
    fn zero_values_clamp_to_one() {
        let s = resolve_sizing(Some(0), Some(0), Some(0), Some(0.0), 0);
        assert_eq!((s.processes, s.threads, s.concurrency), (1, 1, 1));
    }

    struct TmpDir(PathBuf);
    impl TmpDir {
        fn new(name: &str) -> Self {
            let p =
                std::env::temp_dir().join(format!("burmese-sizing-{name}-{}", std::process::id()));
            std::fs::create_dir_all(&p).unwrap();
            Self(p)
        }
        fn write(&self, file: &str, body: &str) {
            std::fs::write(self.0.join(file), body).unwrap();
        }
    }
    impl Drop for TmpDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn cgroup_parsing() {
        let d = TmpDir::new("parse");
        d.write("cpu.max", "200000 100000\n");
        assert_eq!(cgroup_cpu_limit(&d.0), Some(2.0));
        d.write("cpu.max", "max 100000\n");
        assert_eq!(cgroup_cpu_limit(&d.0), None);
        d.write("memory.max", "536870912\n");
        assert_eq!(cgroup_memory_max(&d.0), Some(512 * 1024 * 1024));
        d.write("memory.max", "max\n");
        assert_eq!(cgroup_memory_max(&d.0), None);
    }

    #[test]
    fn cgroup_missing_or_garbage_is_none() {
        let d = TmpDir::new("missing");
        assert_eq!(cgroup_cpu_limit(&d.0), None);
        assert_eq!(cgroup_memory_max(&d.0), None);
        d.write("cpu.max", "garbage");
        d.write("memory.max", "lots");
        assert_eq!(cgroup_cpu_limit(&d.0), None);
        assert_eq!(cgroup_memory_max(&d.0), None);
        d.write("cpu.max", "100000 0");
        assert_eq!(cgroup_cpu_limit(&d.0), None);
    }

    #[test]
    fn memory_limit_formula() {
        assert_eq!(
            memory_limit_kib(Some(123), Some(1 << 30), 50_000, 2),
            Some(123)
        );
        assert_eq!(
            memory_limit_kib(None, Some(1 << 30), 50_000, 2),
            Some((838_860 - 50_000) / 2)
        );
        assert_eq!(memory_limit_kib(None, None, 50_000, 2), None);
    }

    #[test]
    fn memory_limit_saturates() {
        // A supervisor bigger than the budget leaves nothing (every job drains).
        assert_eq!(memory_limit_kib(None, Some(1 << 20), 50_000, 2), Some(0));
        assert_eq!(memory_limit_kib(None, Some(1 << 30), 0, 0), Some(838_860));
    }
}
