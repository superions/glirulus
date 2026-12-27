//! Worker actor polling, admission, bounded concurrency, and lifecycle.

use super::{
    ExternalTaskExecutor, LiveWorkflowIndex, PooledWorker, WorkerCommand, WorkerHandle,
    WorkerHandleInner, WorkflowIndex, WorkflowLookup, WorkflowRegistry,
};
use glirulus_core::codec::{Codec, EnvelopeCodec, sealed};
use glirulus_core::snapshot::{SignalKind, SignalRequest};
use glirulus_persistence::{PersistentBackend, TaskClaimStore, TaskWakeupHint};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio::task::JoinSet;
use tokio::time;

/// Fallback poll-tick interval, phase-shifted per worker so a fleet spawned
/// together doesn't fire the `find_available_tasks` scan in lockstep.
fn staggered_poll_interval(worker_id: &str, poll_interval: Duration) -> time::Interval {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    worker_id.hash(&mut hasher);
    let period_ns = u64::try_from(poll_interval.as_nanos())
        .unwrap_or(u64::MAX)
        .max(1);
    let offset = Duration::from_nanos(hasher.finish() % period_ns);
    time::interval_at(time::Instant::now() + offset, poll_interval)
}

/// Initial backoff after a transient backend poll or wakeup error.
const POLL_ERROR_MIN_BACKOFF: Duration = Duration::from_millis(100);
/// Ceiling on backoff after repeated backend poll or wakeup errors.
const POLL_ERROR_MAX_BACKOFF: Duration = Duration::from_secs(30);

/// Shutdown mode requested by [`WorkerCommand`].
enum ShutdownMode {
    /// Wait indefinitely for in-flight tasks (outer `shutdown_with_timeout` bounds if desired).
    Unbounded,
    /// Drain in-flight tasks up to `Duration`, then abort and release any remaining claims.
    Graceful(Duration),
}

fn shutdown_mode_from_cmd(cmd: Option<WorkerCommand>) -> ShutdownMode {
    match cmd {
        Some(WorkerCommand::GracefulDrain(timeout)) => ShutdownMode::Graceful(timeout),
        Some(WorkerCommand::Shutdown) | None => ShutdownMode::Unbounded,
    }
}

/// Sleep for `delay` or return `Some(ShutdownMode)` immediately if shutdown arrives.
async fn sleep_backoff_or_shutdown(
    delay: Duration,
    cmd_rx: &mut mpsc::Receiver<WorkerCommand>,
) -> Option<ShutdownMode> {
    tokio::select! {
        biased;
        cmd = cmd_rx.recv() => Some(shutdown_mode_from_cmd(cmd)),
        () = time::sleep(delay) => None,
    }
}

fn next_poll_backoff(current: &mut Option<Duration>) -> Duration {
    let delay = match *current {
        None => POLL_ERROR_MIN_BACKOFF,
        Some(prev) => prev.saturating_mul(2).min(POLL_ERROR_MAX_BACKOFF),
    };
    *current = Some(delay);
    delay
}

/// Acquire a concurrency permit while remaining responsive to shutdown commands
/// and reaping completed tasks from `in_flight`.
async fn acquire_permit_or_shutdown(
    semaphore: &Arc<Semaphore>,
    in_flight: &mut JoinSet<()>,
    cmd_rx: &mut mpsc::Receiver<WorkerCommand>,
) -> Result<OwnedSemaphorePermit, ShutdownMode> {
    loop {
        while in_flight.try_join_next().is_some() {}
        if let Ok(permit) = Arc::clone(semaphore).try_acquire_owned() {
            return Ok(permit);
        }
        tokio::select! {
            biased;
            cmd = cmd_rx.recv() => return Err(shutdown_mode_from_cmd(cmd)),
            res = Arc::clone(semaphore).acquire_owned() => {
                match res {
                    Ok(permit) => return Ok(permit),
                    Err(_) => return Err(ShutdownMode::Unbounded),
                }
            }
            _ = in_flight.join_next(), if !in_flight.is_empty() => {}
        }
    }
}

impl<B> Clone for WorkerHandle<B> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<B> WorkerHandle<B> {
    /// Observe termination without taking ownership of the join future.
    #[must_use]
    pub fn is_finished(&self) -> bool {
        self.inner.join_handle.try_lock().ok().is_some_and(|guard| {
            guard
                .as_ref()
                .is_none_or(tokio::task::JoinHandle::is_finished)
        })
    }

    /// Bound shutdown and reap the aborted actor task before returning on expiry.
    ///
    /// # Errors
    ///
    /// Returns an error if the worker task panicked, returned an error, or exceeded `deadline`.
    pub async fn shutdown_with_timeout(
        &self,
        deadline: Duration,
    ) -> Result<(), crate::error::RuntimeError> {
        self.shutdown();
        let Some(mut handle) = self.inner.join_handle.lock().await.take() else {
            return Ok(());
        };
        if let Ok(result) = time::timeout(deadline, &mut handle).await {
            result?
        } else {
            handle.abort();
            let _ = handle.await;
            Err(glirulus_persistence::BackendError::Backend(
                "worker shutdown deadline exceeded".into(),
            )
            .into())
        }
    }

    /// Gracefully drain the worker: stop claiming new tasks immediately, wait for
    /// all in-flight tasks to finish cleanly up to `drain_timeout`, and only abort
    /// (releasing remaining task claims cleanly) if `drain_timeout` expires.
    ///
    /// Distinct from [`Self::shutdown_with_timeout`], which hard-aborts the actor
    /// task on expiry without giving the actor a chance to release remaining claims.
    ///
    /// # Errors
    ///
    /// Returns an error if the worker panicked, returned an error, or in-flight
    /// tasks did not finish within `drain_timeout`.
    pub async fn shutdown_graceful(
        &self,
        drain_timeout: Duration,
    ) -> Result<(), crate::error::RuntimeError> {
        let _ = self
            .inner
            .shutdown_tx
            .send(WorkerCommand::GracefulDrain(drain_timeout))
            .await;
        self.join().await
    }

    /// Request a graceful shutdown of the worker.
    ///
    /// The worker will finish its in-flight task(s) and then exit.
    /// This is a non-async, fire-and-forget operation — errors are ignored
    /// (the actor may have already stopped).
    pub fn shutdown(&self) {
        let _ = self.inner.shutdown_tx.try_send(WorkerCommand::Shutdown);
    }

    /// Wait for the worker task to finish.
    ///
    /// The first caller gets the real result; subsequent callers get `Ok(())`.
    ///
    /// # Errors
    ///
    /// Returns an error if the worker task panicked or returned an error.
    pub async fn join(&self) -> Result<(), crate::error::RuntimeError> {
        let jh = self.inner.join_handle.lock().await.take();
        match jh {
            Some(jh) => Ok(jh.await??),
            None => Ok(()),
        }
    }

    /// Get a reference to the backend.
    #[must_use]
    pub fn backend(&self) -> &Arc<B> {
        &self.inner.backend
    }
}

impl<B> PooledWorker<B>
where
    B: PersistentBackend + TaskClaimStore + 'static,
{
    pub(super) fn notify_poll_error(&self, error: &str) {
        if let Some(observer) = &self.observer {
            observer.on_poll_error(&self.worker_id, error);
        }
    }

    /// Drain in-flight spawned task handles according to `mode`, releasing any
    /// claims held by tasks that had to be aborted after `drain_timeout`.
    async fn finish_shutdown(
        &self,
        in_flight: &mut JoinSet<()>,
        mode: ShutdownMode,
    ) -> Result<(), crate::error::RuntimeError> {
        match mode {
            ShutdownMode::Unbounded => {
                while in_flight.join_next().await.is_some() {}
                Ok(())
            }
            ShutdownMode::Graceful(drain_timeout) => {
                let drained = time::timeout(drain_timeout, async {
                    while in_flight.join_next().await.is_some() {}
                })
                .await;
                if drained.is_ok() {
                    return Ok(());
                }
                tracing::warn!(
                    worker_id = %self.worker_id,
                    remaining = in_flight.len(),
                    "worker graceful drain timeout exceeded; aborting remaining tasks and releasing claims",
                );
                in_flight.abort_all();
                while in_flight.join_next().await.is_some() {}
                let orphaned: Vec<(String, glirulus_core::TaskId)> = self
                    .active_claims
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .drain()
                    .collect();
                for (instance_id, task_id) in orphaned {
                    let _ = self
                        .backend
                        .release_task_claim(&instance_id, &task_id, &self.worker_id)
                        .await;
                }
                Err(glirulus_persistence::BackendError::Backend(
                    "worker graceful drain timeout exceeded".into(),
                )
                .into())
            }
        }
    }

    /// Request cancellation of a workflow.
    ///
    /// # Errors
    ///
    /// Returns an error if the workflow cannot be cancelled (not found or in terminal state).
    pub async fn cancel_workflow(
        &self,
        instance_id: &str,
        reason: Option<String>,
        cancelled_by: Option<String>,
    ) -> Result<(), crate::error::RuntimeError> {
        self.backend
            .store_signal(
                instance_id,
                SignalKind::Cancel,
                SignalRequest::new(reason, cancelled_by),
            )
            .await?;

        Ok(())
    }

    /// Request pausing of a workflow.
    ///
    /// # Errors
    ///
    /// Returns an error if the workflow cannot be paused (not found or in terminal/paused state).
    pub async fn pause_workflow(
        &self,
        instance_id: &str,
        reason: Option<String>,
        paused_by: Option<String>,
    ) -> Result<(), crate::error::RuntimeError> {
        self.backend
            .store_signal(
                instance_id,
                SignalKind::Pause,
                SignalRequest::new(reason, paused_by),
            )
            .await?;

        Ok(())
    }

    /// Spawn the worker as a background task and return a handle.
    #[must_use]
    pub fn spawn<C, Input, M>(
        self,
        poll_interval: Duration,
        workflows: WorkflowRegistry<C, Input, M>,
    ) -> WorkerHandle<B>
    where
        Input: Send + Sync + 'static,
        M: Send + Sync + 'static,
        C: Codec
            + EnvelopeCodec
            + sealed::DecodeValue<Input>
            + sealed::EncodeValue<Input>
            + 'static,
    {
        let (tx, rx) = mpsc::channel(4);
        let backend = Arc::clone(&self.backend);
        let worker = Arc::new(self);
        let join_handle = tokio::spawn(async move {
            Self::run_actor_loop(worker, poll_interval, workflows, rx).await
        });
        WorkerHandle {
            inner: Arc::new(WorkerHandleInner {
                backend,
                shutdown_tx: tx,
                join_handle: tokio::sync::Mutex::new(Some(join_handle)),
            }),
        }
    }

    /// Spawn the worker with an external executor and return a handle.
    #[must_use]
    pub fn spawn_with_executor(
        self,
        poll_interval: Duration,
        workflows: WorkflowIndex,
        executor: ExternalTaskExecutor,
    ) -> WorkerHandle<B> {
        self.spawn_with_live_executor(poll_interval, workflows.into(), executor)
    }

    /// External execution with immutable definitions registered during intake.
    pub fn spawn_with_live_executor(
        self,
        poll_interval: Duration,
        workflows: LiveWorkflowIndex,
        executor: ExternalTaskExecutor,
    ) -> WorkerHandle<B> {
        let (tx, rx) = mpsc::channel(4);
        let backend = Arc::clone(&self.backend);
        let worker = Arc::new(self);
        let join_handle = tokio::spawn(async move {
            Self::run_external_actor_loop(worker, poll_interval, workflows, executor, rx).await
        });
        WorkerHandle {
            inner: Arc::new(WorkerHandleInner {
                backend,
                shutdown_tx: tx,
                join_handle: tokio::sync::Mutex::new(Some(join_handle)),
            }),
        }
    }

    /// Actor loop for external executor mode.
    #[allow(clippy::too_many_lines)]
    async fn run_external_actor_loop(
        worker: Arc<Self>,
        poll_interval: Duration,
        workflows: LiveWorkflowIndex,
        executor: ExternalTaskExecutor,
        mut cmd_rx: mpsc::Receiver<WorkerCommand>,
    ) -> Result<(), crate::error::RuntimeError> {
        let mut interval = staggered_poll_interval(&worker.worker_id, poll_interval);
        let mut error_backoff: Option<Duration> = None;
        let semaphore = Arc::new(Semaphore::new(worker.max_concurrent_tasks.get()));
        let mut in_flight: JoinSet<()> = JoinSet::new();

        loop {
            // Ensure at least one concurrency slot is free before polling.
            let first_permit =
                match acquire_permit_or_shutdown(&semaphore, &mut in_flight, &mut cmd_rx).await {
                    Ok(permit) => permit,
                    Err(mode) => {
                        tracing::info!(worker_id = %worker.worker_id, "Worker shutting down");
                        return worker.finish_shutdown(&mut in_flight, mode).await;
                    }
                };

            let hint = tokio::select! {
                biased;

                cmd = cmd_rx.recv() => {
                    drop(first_permit);
                    let mode = shutdown_mode_from_cmd(cmd);
                    tracing::info!(worker_id = %worker.worker_id, "Worker shutting down");
                    return worker.finish_shutdown(&mut in_flight, mode).await;
                }
                _ = in_flight.join_next(), if !in_flight.is_empty() => {
                    drop(first_permit);
                    continue;
                }
                _ = interval.tick() => {
                    tracing::trace!(worker_id = %worker.worker_id, "fallback poll tick");
                    None
                }
                hint = worker.backend.wait_for_wakeup(poll_interval) => {
                    match hint {
                        Ok(hint) => {
                            error_backoff = None;
                            tracing::debug!(
                                worker_id = %worker.worker_id,
                                has_hint = hint.is_some(),
                                "wakeup notification",
                            );
                            hint
                        }
                        Err(e) => {
                            drop(first_permit);
                            worker.notify_poll_error(&e.to_string());
                            let delay = next_poll_backoff(&mut error_backoff);
                            tracing::warn!(
                                worker_id = %worker.worker_id,
                                error = %e,
                                backoff_ms = delay.as_millis(),
                                "wait_for_wakeup failed; backing off",
                            );
                            if let Some(mode) = sleep_backoff_or_shutdown(delay, &mut cmd_rx).await {
                                tracing::info!(worker_id = %worker.worker_id, "Worker shutting down during backoff");
                                return worker.finish_shutdown(&mut in_flight, mode).await;
                            }
                            continue;
                        }
                    }
                }
            };

            if let Some(h) = hint.as_ref()
                && !worker.can_handle_hint(h, &workflows)
            {
                drop(first_permit);
                tracing::trace!(
                    worker_id = %worker.worker_id,
                    instance_id = %h.instance_id,
                    "skipping wakeup, hint not handleable here",
                );
                continue;
            }

            if let Some(h) = hint.as_ref() {
                match worker.backend.find_hinted_task(h).await {
                    Ok(Some(task)) => {
                        error_backoff = None;
                        if let Some(ext_wf) = workflows.get(&task.workflow_definition_hash) {
                            let w = Arc::clone(&worker);
                            let exec = Arc::clone(&executor);
                            in_flight.spawn(async move {
                                let _permit = first_permit;
                                match w
                                    .execute_external_task(
                                        &ext_wf,
                                        &task.workflow_definition_hash,
                                        &exec,
                                        &task,
                                    )
                                    .await
                                {
                                    Err(ref e) if e.is_timeout() => {
                                        tracing::warn!(
                                            worker_id = %w.worker_id,
                                            instance_id = %task.instance_id,
                                            error = %e,
                                            "Hinted task timed out — workflow settled, worker continuing"
                                        );
                                    }
                                    Ok(_) => {
                                        tracing::info!(worker_id = %w.worker_id, "completed hinted task");
                                    }
                                    Err(e) => {
                                        tracing::error!(
                                            worker_id = %w.worker_id,
                                            instance_id = %task.instance_id,
                                            error = %e,
                                            "hinted task execution failed"
                                        );
                                    }
                                }
                            });
                            continue;
                        }
                    }
                    Ok(None) => {
                        error_backoff = None;
                    }
                    Err(e) => {
                        drop(first_permit);
                        worker.notify_poll_error(&e.to_string());
                        let delay = next_poll_backoff(&mut error_backoff);
                        tracing::warn!(
                            worker_id = %worker.worker_id,
                            error = %e,
                            backoff_ms = delay.as_millis(),
                            "hinted task lookup failed; backing off",
                        );
                        if let Some(mode) = sleep_backoff_or_shutdown(delay, &mut cmd_rx).await {
                            return worker.finish_shutdown(&mut in_flight, mode).await;
                        }
                        continue;
                    }
                }
            }

            // Cap batch fetch to available concurrency slots (+ the held first_permit).
            let free_slots = semaphore.available_permits().saturating_add(1);
            let fetch_limit = worker.batch_size.get().max(free_slots).min(
                worker
                    .batch_size
                    .get()
                    .max(worker.max_concurrent_tasks.get()),
            );
            let available_tasks = match worker
                .backend
                .find_available_tasks(
                    &worker.worker_id,
                    fetch_limit,
                    chrono::Duration::from_std(worker.aging_interval)
                        .unwrap_or(chrono::Duration::MAX),
                    &worker.tags,
                )
                .await
            {
                Ok(tasks) => {
                    error_backoff = None;
                    tasks
                }
                Err(e) => {
                    drop(first_permit);
                    worker.notify_poll_error(&e.to_string());
                    let delay = next_poll_backoff(&mut error_backoff);
                    tracing::warn!(
                        worker_id = %worker.worker_id,
                        error = %e,
                        backoff_ms = delay.as_millis(),
                        "find_available_tasks failed; backing off",
                    );
                    if let Some(mode) = sleep_backoff_or_shutdown(delay, &mut cmd_rx).await {
                        tracing::info!(worker_id = %worker.worker_id, "Worker shutting down during backoff");
                        return worker.finish_shutdown(&mut in_flight, mode).await;
                    }
                    continue;
                }
            };

            let mut held_permit = Some(first_permit);
            for task in available_tasks {
                match cmd_rx.try_recv() {
                    Ok(cmd) => {
                        drop(held_permit);
                        tracing::info!(worker_id = %worker.worker_id, "Worker shutting down mid-batch");
                        return worker
                            .finish_shutdown(&mut in_flight, shutdown_mode_from_cmd(Some(cmd)))
                            .await;
                    }
                    Err(mpsc::error::TryRecvError::Disconnected) => {
                        drop(held_permit);
                        tracing::info!(worker_id = %worker.worker_id, "Worker shutting down mid-batch");
                        return worker
                            .finish_shutdown(&mut in_flight, ShutdownMode::Unbounded)
                            .await;
                    }
                    Err(mpsc::error::TryRecvError::Empty) => {}
                }

                let Some(ext_wf) = workflows.get(&task.workflow_definition_hash) else {
                    continue;
                };

                let permit = if let Some(p) = held_permit.take() {
                    p
                } else {
                    match acquire_permit_or_shutdown(&semaphore, &mut in_flight, &mut cmd_rx).await
                    {
                        Ok(p) => p,
                        Err(mode) => {
                            tracing::info!(worker_id = %worker.worker_id, "Worker shutting down while waiting for concurrency slot");
                            return worker.finish_shutdown(&mut in_flight, mode).await;
                        }
                    }
                };

                let w = Arc::clone(&worker);
                let exec = Arc::clone(&executor);
                in_flight.spawn(async move {
                    let _permit = permit;
                    match w
                        .execute_external_task(
                            &ext_wf,
                            &task.workflow_definition_hash,
                            &exec,
                            &task,
                        )
                        .await
                    {
                        Err(ref e) if e.is_timeout() => {
                            tracing::warn!(
                                worker_id = %w.worker_id,
                                instance_id = %task.instance_id,
                                error = %e,
                                "Task timed out — workflow settled, worker continuing"
                            );
                        }
                        Ok(_) => {
                            tracing::info!(worker_id = %w.worker_id, "completed task");
                        }
                        Err(e) => {
                            tracing::error!(
                                worker_id = %w.worker_id,
                                instance_id = %task.instance_id,
                                error = %e,
                                "task execution failed"
                            );
                        }
                    }
                });
            }
            drop(held_permit);
        }
    }

    /// True if the worker has the hint's workflow registered and its
    /// tag set covers the hint's tags.
    fn can_handle_hint(&self, hint: &TaskWakeupHint, workflows: &impl WorkflowLookup) -> bool {
        let hash = glirulus_core::DefinitionHash::from_bytes(hint.definition_hash);
        if !workflows.contains_definition_hash(&hash) {
            return false;
        }
        hint.tags.iter().all(|t| self.tags.contains(t))
    }

    /// The actor loop for typed workflows: poll for tasks, execute up to
    /// `max_concurrent_tasks` concurrently, and respond to shutdown/drain.
    #[allow(clippy::too_many_lines)]
    async fn run_actor_loop<C, Input, M>(
        worker: Arc<Self>,
        poll_interval: Duration,
        workflows: WorkflowRegistry<C, Input, M>,
        mut cmd_rx: mpsc::Receiver<WorkerCommand>,
    ) -> Result<(), crate::error::RuntimeError>
    where
        Input: Send + Sync + 'static,
        M: Send + Sync + 'static,
        C: Codec
            + EnvelopeCodec
            + sealed::DecodeValue<Input>
            + sealed::EncodeValue<Input>
            + 'static,
    {
        let mut interval = staggered_poll_interval(&worker.worker_id, poll_interval);
        let mut error_backoff: Option<Duration> = None;
        let semaphore = Arc::new(Semaphore::new(worker.max_concurrent_tasks.get()));
        let mut in_flight: JoinSet<()> = JoinSet::new();

        loop {
            let first_permit =
                match acquire_permit_or_shutdown(&semaphore, &mut in_flight, &mut cmd_rx).await {
                    Ok(permit) => permit,
                    Err(mode) => {
                        tracing::info!(worker_id = %worker.worker_id, "Worker shutting down");
                        return worker.finish_shutdown(&mut in_flight, mode).await;
                    }
                };

            let hint = tokio::select! {
                biased;

                cmd = cmd_rx.recv() => {
                    drop(first_permit);
                    let mode = shutdown_mode_from_cmd(cmd);
                    tracing::info!(worker_id = %worker.worker_id, "Worker shutting down");
                    return worker.finish_shutdown(&mut in_flight, mode).await;
                }
                _ = in_flight.join_next(), if !in_flight.is_empty() => {
                    drop(first_permit);
                    continue;
                }
                _ = interval.tick() => {
                    tracing::trace!(worker_id = %worker.worker_id, "fallback poll tick");
                    None
                }
                hint = worker.backend.wait_for_wakeup(poll_interval) => {
                    match hint {
                        Ok(hint) => {
                            error_backoff = None;
                            tracing::debug!(
                                worker_id = %worker.worker_id,
                                has_hint = hint.is_some(),
                                "wakeup notification",
                            );
                            hint
                        }
                        Err(e) => {
                            drop(first_permit);
                            worker.notify_poll_error(&e.to_string());
                            let delay = next_poll_backoff(&mut error_backoff);
                            tracing::warn!(
                                worker_id = %worker.worker_id,
                                error = %e,
                                backoff_ms = delay.as_millis(),
                                "wait_for_wakeup failed; backing off",
                            );
                            if let Some(mode) = sleep_backoff_or_shutdown(delay, &mut cmd_rx).await {
                                tracing::info!(worker_id = %worker.worker_id, "Worker shutting down during backoff");
                                return worker.finish_shutdown(&mut in_flight, mode).await;
                            }
                            continue;
                        }
                    }
                }
            };

            if let Some(h) = hint.as_ref()
                && !worker.can_handle_hint(h, &workflows)
            {
                drop(first_permit);
                tracing::trace!(
                    worker_id = %worker.worker_id,
                    instance_id = %h.instance_id,
                    "skipping wakeup, hint not handleable here",
                );
                continue;
            }

            let free_slots = semaphore.available_permits().saturating_add(1);
            let fetch_limit = worker.batch_size.get().max(free_slots).min(
                worker
                    .batch_size
                    .get()
                    .max(worker.max_concurrent_tasks.get()),
            );
            let available_tasks = match worker
                .backend
                .find_available_tasks(
                    &worker.worker_id,
                    fetch_limit,
                    chrono::Duration::from_std(worker.aging_interval)
                        .unwrap_or(chrono::Duration::MAX),
                    &worker.tags,
                )
                .await
            {
                Ok(tasks) => {
                    error_backoff = None;
                    tasks
                }
                Err(e) => {
                    drop(first_permit);
                    worker.notify_poll_error(&e.to_string());
                    let delay = next_poll_backoff(&mut error_backoff);
                    tracing::warn!(
                        worker_id = %worker.worker_id,
                        error = %e,
                        backoff_ms = delay.as_millis(),
                        "find_available_tasks failed; backing off",
                    );
                    if let Some(mode) = sleep_backoff_or_shutdown(delay, &mut cmd_rx).await {
                        tracing::info!(worker_id = %worker.worker_id, "Worker shutting down during backoff");
                        return worker.finish_shutdown(&mut in_flight, mode).await;
                    }
                    continue;
                }
            };

            let mut held_permit = Some(first_permit);
            for task in available_tasks {
                match cmd_rx.try_recv() {
                    Ok(cmd) => {
                        drop(held_permit);
                        tracing::info!(worker_id = %worker.worker_id, "Worker shutting down mid-batch");
                        return worker
                            .finish_shutdown(&mut in_flight, shutdown_mode_from_cmd(Some(cmd)))
                            .await;
                    }
                    Err(mpsc::error::TryRecvError::Disconnected) => {
                        drop(held_permit);
                        tracing::info!(worker_id = %worker.worker_id, "Worker shutting down mid-batch");
                        return worker
                            .finish_shutdown(&mut in_flight, ShutdownMode::Unbounded)
                            .await;
                    }
                    Err(mpsc::error::TryRecvError::Empty) => {}
                }

                let Some(workflow) = workflows
                    .iter()
                    .find(|(hash, _)| *hash == task.workflow_definition_hash)
                    .map(|(_, wf)| Arc::clone(wf))
                else {
                    continue;
                };

                let permit = if let Some(p) = held_permit.take() {
                    p
                } else {
                    match acquire_permit_or_shutdown(&semaphore, &mut in_flight, &mut cmd_rx).await
                    {
                        Ok(p) => p,
                        Err(mode) => {
                            tracing::info!(worker_id = %worker.worker_id, "Worker shutting down while waiting for concurrency slot");
                            return worker.finish_shutdown(&mut in_flight, mode).await;
                        }
                    }
                };

                let w = Arc::clone(&worker);
                in_flight.spawn(async move {
                    let _permit = permit;
                    match w.execute_task(&workflow, task).await {
                        Err(ref e) if e.is_timeout() => {
                            tracing::warn!(
                                worker_id = %w.worker_id,
                                error = %e,
                                "Task timed out — workflow settled, worker continuing"
                            );
                        }
                        Ok(_) => {
                            tracing::info!(worker_id = %w.worker_id, "completed task");
                        }
                        Err(e) => {
                            tracing::error!(worker_id = %w.worker_id, error = %e, "task execution failed");
                        }
                    }
                });
            }
            drop(held_permit);
        }
    }
}
