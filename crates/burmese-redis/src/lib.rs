//! Redis broker and result backend implementation.
//!
//! The only crate allowed to name Redis keys or depend on the `redis` crate.
mod backend;
mod broker;
mod client;
mod keys;
mod publisher;
mod queues;
mod restore;
mod state_store;

pub use backend::RedisResultBackend;
pub use broker::RedisBroker;
pub use keys::brpop_keys;
pub use publisher::RedisPublisher;
pub use queues::RedisQueueReader;
pub use state_store::RedisStateStore;

use std::time::Duration;

/// Redis transport settings, defaulting to kombu/Celery's defaults.
#[derive(Debug, Clone, PartialEq)]
pub struct RedisConfig {
    pub url: String,
    /// kombu `visibility_timeout`: unacked messages older than this are restored.
    pub visibility_timeout: Duration,
    /// kombu `priority_steps`; step 0 is the bare queue and the highest priority.
    pub priority_steps: Vec<u8>,
    /// kombu `sep` between a queue name and its priority step.
    pub sep: String,
    /// Celery `result_expires`; `None` stores results without a TTL.
    pub result_expires: Option<Duration>,
    /// TTL of Burmese's own task records. The worker sets it to `result_expires`
    /// (or keeps this 1-day default when results never expire): the records sit
    /// in the broker's Redis, so they must not outlive what Celery users size for.
    pub record_expires: Duration,
    /// Response timeout of every command but `BRPOP` (kombu `socket_timeout`,
    /// Celery `redis_socket_timeout` for the result backend). `None` waits forever.
    pub socket_timeout: Option<Duration>,
    /// Timeout of each connection attempt (kombu `socket_connect_timeout`,
    /// Celery `redis_socket_connect_timeout`). `None` waits forever.
    pub socket_connect_timeout: Option<Duration>,
}

/// Default [`RedisConfig::socket_timeout`]. redis-rs's own default (500 ms) is
/// shorter than an ordinary stall (a BGSAVE fork, a failover, a slow TLS link),
/// and a timeout there loses a popped message or leaves an acked one unacked.
pub const DEFAULT_SOCKET_TIMEOUT: Duration = Duration::from_secs(10);
/// Default [`RedisConfig::socket_connect_timeout`] (redis-rs's own is 1 s).
pub const DEFAULT_SOCKET_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

impl Default for RedisConfig {
    fn default() -> Self {
        Self {
            url: "redis://localhost:6379/0".into(),
            visibility_timeout: Duration::from_secs(3600),
            priority_steps: vec![0, 3, 6, 9],
            sep: "\x06\x16".into(),
            result_expires: Some(Duration::from_secs(86400)),
            record_expires: Duration::from_secs(86400),
            socket_timeout: Some(DEFAULT_SOCKET_TIMEOUT),
            socket_connect_timeout: Some(DEFAULT_SOCKET_CONNECT_TIMEOUT),
        }
    }
}
