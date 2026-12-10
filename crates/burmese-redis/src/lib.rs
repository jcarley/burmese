//! Redis broker and result backend implementation.
//!
//! The only crate allowed to name Redis keys or depend on the `redis` crate.
mod backend;
mod broker;
mod client;
mod keys;
mod restore;
mod state_store;

pub use backend::RedisResultBackend;
pub use broker::RedisBroker;
pub use keys::brpop_keys;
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
    /// TTL of Burmese's own task records.
    pub record_expires: Duration,
}

impl Default for RedisConfig {
    fn default() -> Self {
        Self {
            url: "redis://localhost:6379/0".into(),
            visibility_timeout: Duration::from_secs(3600),
            priority_steps: vec![0, 3, 6, 9],
            sep: "\x06\x16".into(),
            result_expires: Some(Duration::from_secs(86400)),
            record_expires: Duration::from_secs(7 * 24 * 3600),
        }
    }
}
