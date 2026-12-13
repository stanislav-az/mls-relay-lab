//! Each run has an independent FIFO lock. Wait for it asynchronously, then
//! move the guard into the blocking job so cancellation cannot expose a
//! half-finished step. Idle runs do not occupy a worker thread.

use super::ApiError;
use crate::scenario::ScenarioRun;
use std::{collections::HashMap, sync::Arc};
use tokio::{sync::Mutex, task::spawn_blocking};

type SharedRun = Arc<Mutex<ScenarioRun>>;

#[derive(Clone, Default)]
pub(super) struct Runs(Arc<Mutex<HashMap<u64, SharedRun>>>);

impl Runs {
    pub async fn create(&self) -> Result<u64, ApiError> {
        let run = spawn_blocking(|| ScenarioRun::new().map_err(|_| ApiError::Internal))
            .await
            .map_err(|_| ApiError::Internal)??;
        let id = run.id();
        self.0.lock().await.insert(id, Arc::new(Mutex::new(run)));
        Ok(id)
    }

    pub async fn execute<T: Send + 'static>(
        &self,
        id: u64,
        operation: impl FnOnce(&mut ScenarioRun) -> Result<T, ApiError> + Send + 'static,
    ) -> Result<T, ApiError> {
        let run = self
            .0
            .lock()
            .await
            .get(&id)
            .cloned()
            .ok_or(ApiError::RunNotFound)?;
        let mut guard = run.lock_owned().await;
        spawn_blocking(move || operation(&mut guard))
            .await
            .map_err(|_| ApiError::Internal)?
    }
}
