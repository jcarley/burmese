//! Process/thread sizing and the per-process memory limit.
//!
//! `-c` keeps Celery's meaning (total concurrent tasks). Processes default to
//! the cgroup v2 CPU limit, threads to `ceil(c / processes)` (8 without `-c`).
use std::path::{Path, PathBuf};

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

/// This process's cgroup v2 path, relative to the cgroup2 mount, from the
/// contents of `/proc/self/cgroup` (its `0::/path` line; v1 lines are ignored).
pub fn own_cgroup(proc_self_cgroup: &str) -> Option<PathBuf> {
    proc_self_cgroup
        .lines()
        .find_map(|l| l.strip_prefix("0::"))
        .map(|p| PathBuf::from(p.trim().trim_start_matches('/')))
}

/// The tightest limit `read` finds in our own cgroup or any ancestor up to the
/// mount `root`. Outside a cgroup namespace (`--cgroupns=host`, systemd
/// services, some ECS/k8s runtimes) the limit sits in our own cgroup, not at
/// the root; a limit on any ancestor applies too.
fn nearest_limit<T: PartialOrd>(
    root: &Path,
    proc_self_cgroup: &str,
    read: impl Fn(&Path) -> Option<T>,
) -> Option<T> {
    let own = root.join(own_cgroup(proc_self_cgroup).unwrap_or_default());
    let mut best: Option<T> = None;
    for dir in own.ancestors() {
        if let Some(v) = read(dir)
            && best.as_ref().is_none_or(|b| v < *b)
        {
            best = Some(v);
        }
        if dir == root {
            break;
        }
    }
    best
}

/// The CPU limit of our cgroup (see [`nearest_limit`]).
pub fn resolve_cpu_limit(root: &Path, proc_self_cgroup: &str) -> Option<f64> {
    nearest_limit(root, proc_self_cgroup, cgroup_cpu_limit)
}

/// The memory limit of our cgroup in bytes (see [`nearest_limit`]).
pub fn resolve_memory_max(root: &Path, proc_self_cgroup: &str) -> Option<u64> {
    nearest_limit(root, proc_self_cgroup, cgroup_memory_max)
}

fn proc_self_cgroup() -> String {
    std::fs::read_to_string("/proc/self/cgroup").unwrap_or_default()
}

/// The per-process peak-RSS limit in effect.
///
/// A worker's `ru_maxrss` includes the app it was forked with (the zygote's
/// heap, shared copy-on-write) from its first moment. A limit derived from
/// `memory.max` that isn't above that baseline would drain and re-fork every
/// worker after every job, so it is turned off (with a warning) instead:
/// [`MemoryLimit::against_baseline`]. An explicit `worker_max_memory_per_child`
/// is always used as given.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MemoryLimit {
    /// No `worker_max_memory_per_child` and no cgroup memory limit.
    #[default]
    None,
    /// `worker_max_memory_per_child` (KiB).
    Explicit(u64),
    /// `(0.8 × memory.max − supervisor RSS) / processes` (KiB).
    Derived(u64),
    /// Derived, but not above a worker's baseline RSS (KiB): off.
    Disabled { derived: u64, baseline: u64 },
}

impl MemoryLimit {
    /// The limit before any worker's baseline is known ([`memory_limit_kib`]).
    pub fn new(
        max_memory_per_child: Option<u64>,
        memory_max: Option<u64>,
        supervisor_rss_kib: u64,
        processes: usize,
    ) -> Self {
        match (
            max_memory_per_child,
            memory_limit_kib(None, memory_max, supervisor_rss_kib, processes),
        ) {
            (Some(kib), _) => Self::Explicit(kib),
            (None, None) => Self::None,
            (None, Some(0)) => Self::Disabled {
                derived: 0,
                baseline: supervisor_rss_kib,
            },
            (None, Some(kib)) => Self::Derived(kib),
        }
    }

    /// Checks a derived limit against a worker's (or the zygote's) RSS once
    /// the app is loaded: not above it, the limit is turned off.
    #[must_use]
    pub fn against_baseline(self, baseline_kib: u64) -> Self {
        match self {
            Self::Derived(derived) if derived <= baseline_kib => Self::Disabled {
                derived,
                baseline: baseline_kib,
            },
            other => other,
        }
    }

    /// The limit workers are drained at, if any.
    pub fn kib(self) -> Option<u64> {
        match self {
            Self::Explicit(kib) | Self::Derived(kib) => Some(kib),
            Self::None | Self::Disabled { .. } => None,
        }
    }

    /// For the banner and logs.
    pub fn describe(self) -> String {
        match self {
            Self::None => "none".into(),
            Self::Explicit(kib) => format!("{kib} KiB per process (worker_max_memory_per_child)"),
            Self::Derived(kib) => format!("{kib} KiB per process (from the cgroup memory.max)"),
            Self::Disabled { derived, baseline } => format!(
                "off: the {derived} KiB per process derived from the cgroup memory.max is not \
                 above a worker's {baseline} KiB baseline, so every task would re-fork its \
                 worker; give the container more memory, run fewer --processes, or set \
                 worker_max_memory_per_child"
            ),
        }
    }
}

/// Where the cgroup v2 hierarchy is mounted: `BURMESE_CGROUP_ROOT`, else
/// [`CGROUP_ROOT`] (hybrid hosts mount it at `/sys/fs/cgroup/unified`).
fn cgroup_root() -> PathBuf {
    std::env::var_os("BURMESE_CGROUP_ROOT")
        .map_or_else(|| PathBuf::from(CGROUP_ROOT), PathBuf::from)
}

/// The container's CPU limit (Linux only).
pub fn system_cpu_limit() -> Option<f64> {
    if cfg!(target_os = "linux") {
        resolve_cpu_limit(&cgroup_root(), &proc_self_cgroup())
    } else {
        None
    }
}

/// The container's memory limit in bytes (Linux only).
pub fn system_memory_max() -> Option<u64> {
    if cfg!(target_os = "linux") {
        resolve_memory_max(&cgroup_root(), &proc_self_cgroup())
    } else {
        None
    }
}

/// Number of CPUs visible to this process.
pub fn cpu_count() -> usize {
    std::thread::available_parallelism().map_or(1, |n| n.get())
}

/// Current RSS of this (supervisor) process in KiB, from `/proc/self/statm`;
/// the peak where that isn't available.
///
/// Not the peak on Linux: `ru_maxrss` survives `exec`, so it would count the
/// launcher's app, which `burmese worker` loaded before re-exec'ing into the
/// supervisor.
pub fn self_rss_kib() -> u64 {
    statm_rss_kib(&std::fs::read_to_string("/proc/self/statm").unwrap_or_default())
        .unwrap_or_else(self_peak_rss_kib)
}

/// The resident size from `/proc/<pid>/statm` contents (pages) in KiB.
fn statm_rss_kib(statm: &str) -> Option<u64> {
    let pages: u64 = statm.split_whitespace().nth(1)?.parse().ok()?;
    // SAFETY: sysconf has no preconditions.
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    u64::try_from(page)
        .ok()
        .filter(|&p| p > 0)
        .map(|p| pages * p / 1024)
}

/// Peak RSS of this process in KiB. `ru_maxrss` is KiB on Linux and bytes on
/// macOS.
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
    fn own_cgroup_from_proc_self_cgroup() {
        assert_eq!(
            own_cgroup("0::/system.slice/docker-abc.scope\n"),
            Some(PathBuf::from("system.slice/docker-abc.scope"))
        );
        assert_eq!(own_cgroup("0::/\n"), Some(PathBuf::new()));
        // cgroup v1 lines (and hybrid hierarchies' v1 lines) are ignored.
        let hybrid = "12:memory:/docker/abc\n11:cpu,cpuacct:/docker/abc\n0::/user.slice\n";
        assert_eq!(own_cgroup(hybrid), Some(PathBuf::from("user.slice")));
        assert_eq!(own_cgroup("12:memory:/docker/abc\n"), None);
        assert_eq!(own_cgroup(""), None);
    }

    #[test]
    fn limits_from_own_cgroup_not_the_mount_root() {
        // --cgroupns=host / systemd: the root has no limit files, ours does.
        let d = TmpDir::new("own");
        let own = d.0.join("system.slice/app.service");
        std::fs::create_dir_all(&own).unwrap();
        std::fs::write(own.join("memory.max"), "536870912\n").unwrap();
        std::fs::write(own.join("cpu.max"), "150000 100000\n").unwrap();
        let proc = "0::/system.slice/app.service\n";
        assert_eq!(resolve_memory_max(&d.0, proc), Some(512 << 20));
        assert_eq!(resolve_cpu_limit(&d.0, proc), Some(1.5));
    }

    #[test]
    fn limits_from_the_nearest_limited_ancestor() {
        let d = TmpDir::new("ancestor");
        let parent = d.0.join("kubepods/pod1");
        let own = parent.join("ctr");
        std::fs::create_dir_all(&own).unwrap();
        std::fs::write(own.join("memory.max"), "max\n").unwrap();
        std::fs::write(parent.join("memory.max"), "1073741824\n").unwrap();
        std::fs::write(parent.join("cpu.max"), "200000 100000\n").unwrap();
        let proc = "0::/kubepods/pod1/ctr\n";
        assert_eq!(resolve_memory_max(&d.0, proc), Some(1 << 30));
        assert_eq!(resolve_cpu_limit(&d.0, proc), Some(2.0));
        // A tighter limit further up wins (the kernel enforces every level).
        std::fs::write(d.0.join("kubepods/memory.max"), "268435456\n").unwrap();
        assert_eq!(resolve_memory_max(&d.0, proc), Some(256 << 20));
    }

    #[test]
    fn limits_at_the_namespace_root_or_unknown_cgroup() {
        let d = TmpDir::new("nsroot");
        d.write("memory.max", "268435456\n");
        // cgroupns=private: we're at "/", which is the mount root.
        assert_eq!(resolve_memory_max(&d.0, "0::/\n"), Some(256 << 20));
        // Our path isn't under this mount (a test tree): fall back to its root.
        assert_eq!(resolve_memory_max(&d.0, "0::/not/here\n"), Some(256 << 20));
        // No /proc/self/cgroup (or v1 only): the mount root.
        assert_eq!(resolve_memory_max(&d.0, ""), Some(256 << 20));
        assert_eq!(resolve_cpu_limit(&d.0, ""), None);
    }

    #[test]
    fn statm_parsing() {
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) } as u64;
        assert_eq!(statm_rss_kib("1000 25 3 1 0 9 0\n"), Some(25 * page / 1024));
        assert_eq!(statm_rss_kib(""), None);
        assert_eq!(statm_rss_kib("1000 lots"), None);
        assert!(self_rss_kib() > 0);
    }

    #[test]
    fn explicit_memory_limit_is_used_as_given() {
        let l = MemoryLimit::new(Some(10), Some(1 << 30), 50_000, 2);
        assert_eq!(l, MemoryLimit::Explicit(10));
        // Even below a worker's baseline: the user asked for it.
        assert_eq!(l.against_baseline(200_000), MemoryLimit::Explicit(10));
        assert_eq!(l.kib(), Some(10));
    }

    #[test]
    fn derived_memory_limit_above_baseline_is_kept() {
        let l = MemoryLimit::new(None, Some(1 << 30), 50_000, 2);
        assert_eq!(l, MemoryLimit::Derived((838_860 - 50_000) / 2));
        assert_eq!(l.against_baseline(100_000), l);
        assert_eq!(l.kib(), Some((838_860 - 50_000) / 2));
    }

    #[test]
    fn derived_memory_limit_not_above_baseline_is_disabled() {
        // 250 MB app, 1 GiB, 4 processes: (819 - 250) / 4 = 142 MB < 250 MB.
        let l = MemoryLimit::new(None, Some(1 << 30), 0, 4);
        let off = l.against_baseline(256_000);
        assert_eq!(
            off,
            MemoryLimit::Disabled {
                derived: 838_860 / 4,
                baseline: 256_000
            }
        );
        assert_eq!(off.kib(), None, "disabled: no worker is drained for memory");
        assert!(off.describe().contains("off"), "{}", off.describe());
        // Equal counts too: every job would drain it.
        assert!(matches!(
            l.against_baseline(838_860 / 4),
            MemoryLimit::Disabled { .. }
        ));
        // Once disabled, it stays disabled.
        assert_eq!(off.against_baseline(1), off);
    }

    #[test]
    fn zero_derived_memory_limit_is_disabled() {
        // 0.8 × memory.max below the supervisor's RSS leaves nothing.
        let l = MemoryLimit::new(None, Some(1 << 20), 50_000, 2);
        assert_eq!(l.kib(), None);
        assert!(matches!(l, MemoryLimit::Disabled { derived: 0, .. }));
        assert_eq!(MemoryLimit::new(None, None, 50_000, 2), MemoryLimit::None);
        assert_eq!(MemoryLimit::None.against_baseline(5), MemoryLimit::None);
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
