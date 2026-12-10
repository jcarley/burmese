//! Celery task states.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskState {
    Pending,
    Received,
    Started,
    Success,
    Failure,
    Retry,
    Revoked,
}

impl TaskState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::Received => "RECEIVED",
            Self::Started => "STARTED",
            Self::Success => "SUCCESS",
            Self::Failure => "FAILURE",
            Self::Retry => "RETRY",
            Self::Revoked => "REVOKED",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        Some(match s {
            "PENDING" => Self::Pending,
            "RECEIVED" => Self::Received,
            "STARTED" => Self::Started,
            "SUCCESS" => Self::Success,
            "FAILURE" => Self::Failure,
            "RETRY" => Self::Retry,
            "REVOKED" => Self::Revoked,
            _ => return None,
        })
    }

    /// Ready (terminal) states: Success, Failure, Revoked.
    pub fn is_ready(&self) -> bool {
        matches!(self, Self::Success | Self::Failure | Self::Revoked)
    }
}

/// The dashboard's view of a record: its state, with a held message (RECEIVED
/// with an ETA) split out as Scheduled, or as Retry when it is a retry waiting
/// out its countdown (Celery shows RETRY then). The Redis store's merge script
/// mirrors [`TaskBucket::of`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskBucket {
    Pending,
    Scheduled,
    Running,
    Success,
    Failure,
    Retry,
    Revoked,
}

impl TaskBucket {
    pub const ALL: [TaskBucket; 7] = [
        Self::Pending,
        Self::Scheduled,
        Self::Running,
        Self::Success,
        Self::Failure,
        Self::Retry,
        Self::Revoked,
    ];

    pub fn of(state: TaskState, has_eta: bool, retries: u32) -> Self {
        match state {
            TaskState::Received if has_eta && retries > 0 => Self::Retry,
            TaskState::Received if has_eta => Self::Scheduled,
            TaskState::Received | TaskState::Started => Self::Running,
            TaskState::Pending => Self::Pending,
            TaskState::Success => Self::Success,
            TaskState::Failure => Self::Failure,
            TaskState::Retry => Self::Retry,
            TaskState::Revoked => Self::Revoked,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::Scheduled => "SCHEDULED",
            Self::Running => "RUNNING",
            Self::Success => "SUCCESS",
            Self::Failure => "FAILURE",
            Self::Retry => "RETRY",
            Self::Revoked => "REVOKED",
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bucket_splits_held_messages() {
        use TaskBucket as B;
        use TaskState as S;
        assert_eq!(B::of(S::Received, true, 0), B::Scheduled);
        assert_eq!(B::of(S::Received, true, 2), B::Retry);
        assert_eq!(B::of(S::Received, false, 2), B::Running);
        assert_eq!(B::of(S::Started, true, 0), B::Running);
        assert_eq!(B::of(S::Retry, false, 1), B::Retry);
        assert_eq!(B::of(S::Pending, true, 0), B::Pending);
    }
}
