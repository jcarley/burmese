//! [`DisabledBackend`]: no result backend configured (Celery's `DisabledBackend`).
use crate::result::ResultMeta;
use crate::traits::{BackendError, ResultBackend, StoreOutcome};
use async_trait::async_trait;

/// A result backend that stores nothing, for apps without `result_backend`.
/// As with Celery's `DisabledBackend`, tasks still run; results are dropped.
#[derive(Debug, Default, Clone, Copy)]
pub struct DisabledBackend;

#[async_trait]
impl ResultBackend for DisabledBackend {
    async fn store(&self, _meta: &ResultMeta) -> Result<StoreOutcome, BackendError> {
        Ok(StoreOutcome::Stored)
    }

    async fn get(&self, _task_id: &str) -> Result<Option<ResultMeta>, BackendError> {
        Ok(None)
    }

    async fn wait(
        &self,
        _task_id: &str,
        _timeout: Option<std::time::Duration>,
    ) -> Result<Option<ResultMeta>, BackendError> {
        Err(BackendError::Message("no result backend configured".into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use serde_json::json;

    #[tokio::test]
    async fn stores_nothing() {
        let b = DisabledBackend;
        let meta = ResultMeta::success("id-1".into(), json!(5), Utc::now());
        assert_eq!(b.store(&meta).await.unwrap(), StoreOutcome::Stored);
        assert!(b.get("id-1").await.unwrap().is_none());
    }
}
