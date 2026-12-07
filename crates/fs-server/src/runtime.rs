use fs_core::{FsError, FsResult};
use std::sync::Arc;
use tokio::sync::Semaphore;

/// Bounded blocking dispatcher offloading synchronous `HoopaCore` and storage calls
/// from Tokio async protocol handlers (`CONSTITUTION.md` Article 1 §5).
/// Enforces explicit max concurrency with zero per-workspace or per-session thread pools.
#[derive(Clone)]
pub struct BlockingDispatcher {
    permits: Arc<Semaphore>,
    max_in_flight: usize,
}

impl BlockingDispatcher {
    pub fn new(max_in_flight: usize) -> Self {
        let cap = max_in_flight.max(1);
        Self {
            permits: Arc::new(Semaphore::new(cap)),
            max_in_flight: cap,
        }
    }

    pub fn max_in_flight(&self) -> usize {
        self.max_in_flight
    }

    pub fn available_permits(&self) -> usize {
        self.permits.available_permits()
    }

    pub async fn run<F, R>(&self, f: F) -> FsResult<R>
    where
        F: FnOnce() -> FsResult<R> + Send + 'static,
        R: Send + 'static,
    {
        let _permit = self
            .permits
            .acquire()
            .await
            .map_err(|_| FsError::Cancelled)?;
        tokio::task::spawn_blocking(f)
            .await
            .map_err(|e| FsError::Io(format!("blocking worker join error: {}", e)))?
    }
}
