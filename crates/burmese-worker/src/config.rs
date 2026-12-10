//! Worker configuration.
use crate::sizing::{Sizing, cpu_count, resolve_sizing, system_cpu_limit};
use std::path::PathBuf;
use std::time::Duration;

/// How worker processes are started.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StartMethod {
    /// Forked from the preloaded zygote (copy-on-write sharing of the app).
    #[default]
    Fork,
    /// Each worker process starts fresh and imports the app itself; for
    /// fork-unsafe environments.
    Spawn,
}

#[derive(Debug, Clone)]
pub struct WorkerConfig {
    /// The `-A` app spec.
    pub app: String,
    /// The Python interpreter (`sys.executable` of the launcher).
    pub python: PathBuf,
    /// Working directory of the child processes (where the app is importable).
    pub cwd: PathBuf,
    pub sizing: Sizing,
    pub start_method: StartMethod,
    pub queues: Vec<String>,
    pub hostname: String,
    /// Broker settings; the task-state store uses this Redis too.
    pub redis: burmese_redis::RedisConfig,
    /// Celery `result_backend` URL (may differ from the broker's). `None`
    /// disables result storage, as Celery's `DisabledBackend` does; task
    /// states are still recorded in the broker's Redis.
    pub result_backend_url: Option<String>,
    /// Celery `redis_socket_timeout` for the result backend (the broker's is
    /// `redis.socket_timeout`).
    pub result_socket_timeout: Option<Duration>,
    /// Celery `redis_socket_connect_timeout` for the result backend.
    pub result_socket_connect_timeout: Option<Duration>,
    pub restore_interval: Duration,
    /// `None` waits for running jobs without limit.
    pub shutdown_timeout: Option<Duration>,
    /// Celery `worker_max_memory_per_child` (KiB).
    pub max_memory_per_child_kib: Option<u64>,
    /// Celery `worker_max_tasks_per_child`.
    pub max_tasks_per_child: Option<u64>,
    /// `-l`: the log level (a Celery level name) the children log task
    /// output at (see `burmese._child`).
    pub log_level: String,
    /// How long a launched worker process may take to say hello before it is
    /// killed and relaunched; `None`: [`WorkerConfig::launch_timeout`]'s default.
    pub launch_timeout: Option<Duration>,
    /// Celery `broker_connection_retry_on_startup`: retry the first connection.
    pub connection_retry_on_startup: bool,
    /// Celery `broker_connection_max_retries`; `None` retries forever.
    pub connection_max_retries: Option<u32>,
}

impl WorkerConfig {
    /// Defaults as Celery's worker has them, sized from the cgroup/CPU count.
    pub fn new(app: impl Into<String>, python: impl Into<PathBuf>) -> Self {
        Self {
            app: app.into(),
            python: python.into(),
            cwd: std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")),
            sizing: resolve_sizing(None, None, None, system_cpu_limit(), cpu_count()),
            start_method: StartMethod::Fork,
            queues: vec!["celery".into()],
            hostname: default_hostname(),
            redis: burmese_redis::RedisConfig::default(),
            result_backend_url: None,
            result_socket_timeout: Some(burmese_redis::DEFAULT_SOCKET_TIMEOUT),
            result_socket_connect_timeout: Some(burmese_redis::DEFAULT_SOCKET_CONNECT_TIMEOUT),
            restore_interval: Duration::from_secs(10),
            shutdown_timeout: None,
            max_memory_per_child_kib: None,
            max_tasks_per_child: None,
            log_level: "warning".into(),
            launch_timeout: None,
            connection_retry_on_startup: true,
            connection_max_retries: Some(100),
        }
    }
}

impl WorkerConfig {
    /// The result backend's Redis settings: the broker's, with its own URL and
    /// timeouts. `None` when no `result_backend` is set.
    pub fn result_backend_config(&self) -> Option<burmese_redis::RedisConfig> {
        let url = self.result_backend_url.clone()?;
        Some(burmese_redis::RedisConfig {
            url,
            socket_timeout: self.result_socket_timeout,
            socket_connect_timeout: self.result_socket_connect_timeout,
            ..self.redis.clone()
        })
    }

    /// The launch deadline in effect: 60 s for a fork (the app is already
    /// loaded), 180 s for a spawned process (it imports the app itself).
    pub fn launch_timeout(&self) -> Duration {
        self.launch_timeout.unwrap_or(match self.start_method {
            StartMethod::Fork => Duration::from_secs(60),
            StartMethod::Spawn => Duration::from_secs(180),
        })
    }
}

/// `burmese@<host>`, like Celery's `celery@<host>`.
pub fn default_hostname() -> String {
    let mut buf = [0u8; 256];
    // SAFETY: gethostname writes at most buf.len() bytes into buf.
    let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast(), buf.len()) };
    let host = if rc == 0 {
        let end = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
        String::from_utf8_lossy(&buf[..end]).into_owned()
    } else {
        String::new()
    };
    let host = if host.is_empty() { "localhost" } else { &host };
    format!("burmese@{host}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults() {
        let cfg = WorkerConfig::new("proj", "/usr/bin/python3");
        assert_eq!(cfg.start_method, StartMethod::Fork);
        assert_eq!(cfg.queues, vec!["celery".to_string()]);
        assert!(cfg.hostname.starts_with("burmese@") && cfg.hostname.len() > 8);
        assert_eq!(cfg.restore_interval, Duration::from_secs(10));
        assert_eq!(cfg.sizing.threads, 8);
        assert_eq!(cfg.launch_timeout(), Duration::from_secs(60));
        let spawn = WorkerConfig {
            start_method: StartMethod::Spawn,
            ..cfg.clone()
        };
        assert_eq!(spawn.launch_timeout(), Duration::from_secs(180));
        let set = WorkerConfig {
            launch_timeout: Some(Duration::from_secs(3)),
            ..cfg
        };
        assert_eq!(set.launch_timeout(), Duration::from_secs(3));
    }
}
