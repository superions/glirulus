//! Lifecycle observation hooks for [`PooledWorker`](super::PooledWorker).

use glirulus_core::TaskId;
use glirulus_core::snapshot::SnapshotStatus;
use std::time::Duration;

/// Lifecycle observer hooks invoked by [`PooledWorker`](super::PooledWorker).
///
/// All methods have default no-op implementations so callers only override the
/// transitions they care about (metrics, tracing, domain projections, alerts).
/// Implementations must be fast and non-blocking because hooks run inline on
/// the worker's execution and polling paths.
pub trait WorkerObserver: Send + Sync + 'static {
    /// Called immediately before executing a claimed task.
    fn on_task_started(
        &self,
        _worker_id: &str,
        _instance_id: &str,
        _task_id: TaskId,
        _attempt: u32,
    ) {
    }

    /// Called after a task finishes successfully and its checkpoint is committed.
    fn on_task_completed(
        &self,
        _worker_id: &str,
        _instance_id: &str,
        _task_id: TaskId,
        _duration: Duration,
    ) {
    }

    /// Called when a task fails, panics, or times out.
    ///
    /// `will_retry` is `true` if a retry attempt was scheduled, and `false`
    /// when retries are absent or exhausted and the workflow is transitioning
    /// to [`SnapshotStatus::Failed`].
    fn on_task_failed(
        &self,
        _worker_id: &str,
        _instance_id: &str,
        _task_id: TaskId,
        _error: &str,
        _will_retry: bool,
    ) {
    }

    /// Called when the worker transitions a workflow instance to a terminal
    /// status (`Completed`, `Failed`, or `Cancelled`).
    fn on_workflow_terminal(&self, _worker_id: &str, _instance_id: &str, _status: SnapshotStatus) {}

    /// Called when the worker detects that its task lease was lost or expired
    /// during heartbeat extension or fenced checkpoint commit.
    fn on_lease_lost(&self, _worker_id: &str, _instance_id: &str, _task_id: TaskId) {}

    /// Called when a transient backend error occurs while polling for available
    /// tasks or waiting for wakeup notifications.
    fn on_poll_error(&self, _worker_id: &str, _error: &str) {}
}
