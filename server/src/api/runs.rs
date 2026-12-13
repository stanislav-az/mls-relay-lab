//! Each run has an independent FIFO lock. Wait for it asynchronously, then
//! move the guard into the blocking job so cancellation cannot expose a
//! half-finished step. Idle runs do not occupy a worker thread.

use super::{ApiError, Command};
use crate::scenario::{ScenarioRun, debugger::Snapshot};
use crate::submission::Device;
use std::{collections::HashMap, sync::Arc};
use tokio::{
    sync::{Mutex, watch},
    task::spawn_blocking,
};

#[derive(Clone)]
pub(super) struct SharedRun {
    scenario: Arc<Mutex<ScenarioRun>>,
    latest: watch::Sender<u64>,
}

#[derive(Clone, Default)]
pub(super) struct Runs(Arc<Mutex<HashMap<u64, SharedRun>>>);

impl Runs {
    pub async fn create(&self) -> Result<u64, ApiError> {
        let run = spawn_blocking(|| ScenarioRun::new().map_err(|_| ApiError::Internal))
            .await
            .map_err(|_| ApiError::Internal)??;
        let id = run.id();
        let entry = SharedRun {
            scenario: Arc::new(Mutex::new(run)),
            latest: watch::Sender::new(0),
        };
        self.0.lock().await.insert(id, entry);
        Ok(id)
    }

    pub async fn get(&self, id: u64) -> Result<SharedRun, ApiError> {
        self.0
            .lock()
            .await
            .get(&id)
            .cloned()
            .ok_or(ApiError::RunNotFound)
    }
}

impl SharedRun {
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.latest.subscribe()
    }

    pub async fn execute<T: Send + 'static>(
        self,
        operation: impl FnOnce(&mut ScenarioRun) -> Result<T, ApiError> + Send + 'static,
    ) -> Result<T, ApiError> {
        let mut guard = self.scenario.lock_owned().await;
        spawn_blocking(move || operation(&mut guard))
            .await
            .map_err(|_| ApiError::Internal)?
    }

    pub async fn command(self, command: Command) -> Result<Snapshot, ApiError> {
        let latest = self.latest.clone();
        self.execute(move |run| {
            if run.is_terminal() {
                return Err(ApiError::RunFinished);
            }
            let device = |name: String| {
                Device::from_identity(name.as_bytes()).ok_or(ApiError::InvalidDevice)
            };
            let result = match command {
                Command::Step {} => run.step().map(|_| ()),
                Command::PauseLink { device: name } => run.pause_link(device(name)?),
                Command::ResumeLink { device: name } => run.resume_link(device(name)?),
            }
            .and_then(|()| run.snapshot());

            // Publish inside the blocking job while the command still owns the
            // run. Dropping the HTTP request cannot cancel or reorder the hint.
            // A failed step may itself have committed a durable failure event.
            let cursor = match &result {
                Ok(snapshot) => Some(snapshot.trace_cursor),
                Err(_) => run.trace_cursor().ok(),
            };
            if let Some(cursor) = cursor {
                latest.send_if_modified(|previous| {
                    if cursor <= *previous {
                        return false;
                    }
                    *previous = cursor;
                    true
                });
            }
            result.map_err(|_| ApiError::Internal)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn resubscribing_after_restart_recovers_the_exact_missing_suffix() {
        let runs = Runs::default();
        let id = runs.create().await.unwrap();
        let run = runs.get(id).await.unwrap();
        let mut updates = run.subscribe();
        run.clone().command(Command::Step {}).await.unwrap();
        let rendered = *updates.borrow_and_update();
        drop(updates);

        for _ in 2..=8 {
            run.clone().command(Command::Step {}).await.unwrap();
        }
        let reconnected = run.subscribe();
        let target = *reconnected.borrow();
        assert!(target > rendered);
        run.execute(move |scenario| {
            let mut cursor = rendered;
            let mut recovered = Vec::new();
            while cursor < target {
                let page = scenario.events(cursor, 3).unwrap();
                assert!(page.next_after > cursor);
                cursor = page.next_after;
                recovered.extend(page.events);
            }
            assert_eq!(cursor, target);
            assert!(recovered.iter().any(|e| e.kind == "relay_restarted"));
            let history = scenario.events(0, 100).unwrap();
            let suffix = history.events.partition_point(|e| e.event_id <= rendered);
            assert_eq!(recovered, history.events[suffix..]);
            Ok(())
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn notifications_coalesce_per_run_and_retain_the_cursor_without_subscribers() {
        let runs = Runs::default();
        let id = runs.create().await.unwrap();
        let run = runs.get(id).await.unwrap();
        let other_id = runs.create().await.unwrap();
        let other = runs.get(other_id).await.unwrap().subscribe();
        let mut slow = run.subscribe();
        assert_eq!(*slow.borrow_and_update(), 0);

        for _ in 0..3 {
            run.clone().command(Command::Step {}).await.unwrap();
        }
        let paused = run
            .clone()
            .command(Command::PauseLink {
                device: "charlie".into(),
            })
            .await
            .unwrap();
        assert!(slow.has_changed().unwrap());
        assert_eq!(*slow.borrow_and_update(), paused.trace_cursor);
        assert!(!other.has_changed().unwrap());

        run.clone()
            .command(Command::PauseLink {
                device: "charlie".into(),
            })
            .await
            .unwrap();
        assert!(!slow.has_changed().unwrap());
        drop(slow);
        let resumed = run
            .clone()
            .command(Command::ResumeLink {
                device: "charlie".into(),
            })
            .await
            .unwrap();
        assert!(resumed.trace_cursor > paused.trace_cursor);
        assert_eq!(*run.subscribe().borrow(), resumed.trace_cursor);
    }
}
