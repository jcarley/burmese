//! Per-task delivery options, resolved from the Celery task objects by the
//! zygote (`burmese._app.task_options`) and sent in its hello: the supervisor
//! never imports the app.
use serde::Deserialize;

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(default)]
pub struct TaskOptions {
    pub acks_late: bool,
    pub reject_on_worker_lost: bool,
    /// Under `acks_late`: ack a failed task (else reject it without requeue).
    pub acks_on_failure: bool,
    /// Under `acks_late`: ack a task that hit its hard time limit (else requeue it).
    pub acks_on_timeout: bool,
    pub ignore_result: bool,
    pub store_errors_even_if_ignored: bool,
    pub track_started: bool,
    /// Hard time limit, seconds.
    pub time_limit: Option<f64>,
    /// Soft time limit, seconds.
    pub soft_time_limit: Option<f64>,
    /// Tasks per second (per worker); `None` is unlimited.
    pub rate_limit: Option<f64>,
}

impl Default for TaskOptions {
    /// Celery's defaults.
    fn default() -> Self {
        Self {
            acks_late: false,
            reject_on_worker_lost: false,
            acks_on_failure: true,
            acks_on_timeout: true,
            ignore_result: false,
            store_errors_even_if_ignored: false,
            track_started: false,
            time_limit: None,
            soft_time_limit: None,
            rate_limit: None,
        }
    }
}
