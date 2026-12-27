//! Claimed task execution, deadlines, heartbeats, and fenced checkpoint settlement.

use super::branch_selector::encode_typed_branch_checkpoint;
use super::{ExternalTaskExecutor, ExternalWorkflow, PooledWorker};
use bytes::Bytes;
use futures::FutureExt;
use glirulus_core::codec::{Codec, EnvelopeCodec, sealed};
use glirulus_core::context::{
    CancellationToken, TaskExecutionContext, TaskExecutionMeta, with_task_context_and_meta,
};
use glirulus_core::error::WorkflowError;
use glirulus_core::snapshot::{SignalKind, SnapshotStatus, TaskDeadline, WorkflowSnapshot};
use glirulus_core::task_claim::{AvailableTask, FencedTaskClaim};
use glirulus_core::workflow::{Workflow, WorkflowContinuation, WorkflowStatus};
use glirulus_persistence::{BackendError, PersistentBackend, TaskClaimStore};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time;

/// Maximum ceiling on heartbeat interval (15 seconds).
const MAX_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(15);

/// Consecutive heartbeat extension errors before aborting the in-flight task.
const MAX_CONSECUTIVE_EXTEND_FAILURES: u32 = 3;

/// Owns a claimed task along with its monotonic fencing generation and provides
/// explicit release methods.
///
/// No `Drop` impl — callers must explicitly call `release()` or `release_quietly()`.
struct ActiveTaskClaim<'a, B> {
    backend: &'a B,
    active_claims: &'a std::sync::Mutex<std::collections::HashSet<(String, glirulus_core::TaskId)>>,
    fenced: FencedTaskClaim,
}

impl<B: TaskClaimStore> ActiveTaskClaim<'_, B> {
    fn instance_id(&self) -> &Arc<str> {
        &self.fenced.claim.instance_id
    }

    fn task_id(&self) -> glirulus_core::TaskId {
        self.fenced.claim.task_id
    }

    fn worker_id(&self) -> &str {
        &self.fenced.claim.worker_id
    }

    fn untrack(&self) {
        self.active_claims
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&(self.instance_id().to_string(), self.task_id()));
    }

    /// Forget a lost claim locally without releasing it on the backend (another
    /// worker may now own it).
    fn forget_lost(self) {
        self.untrack();
    }

    /// Release the claim, propagating backend errors.
    async fn release(self) -> Result<(), crate::error::RuntimeError> {
        self.untrack();
        self.backend
            .release_task_claim(self.instance_id(), &self.task_id(), self.worker_id())
            .await?;
        Ok(())
    }

    /// Release the claim, silently ignoring errors. Use for error/panic paths.
    async fn release_quietly(self) {
        let _ = self.release().await;
    }
}

/// Reason `run_with_heartbeat` aborted a running task before it returned.
enum HeartbeatAbort {
    /// Independent deadline timer fired.
    Timeout(crate::error::RuntimeError),
    /// Lease was lost (`ClaimLost`) or 3 consecutive heartbeat extensions failed.
    LeaseLost(BackendError),
}

/// Outcome of running a task through `execute_with_deadline`.
enum ExecutionOutcome {
    /// Task completed successfully.
    Success(Bytes, Duration),
    /// Task execution returned an error.
    TaskError(crate::error::RuntimeError),
    /// Task panicked.
    Panic(Box<dyn std::any::Any + Send>),
    /// Exact deadline timer expired (active cancellation).
    Timeout(crate::error::RuntimeError),
    /// Lease was lost during execution — do not overwrite snapshot or release claim.
    LeaseLost(BackendError),
}

/// Extract a human-readable message from a panic payload.
fn extract_panic_message(payload: &Box<dyn std::any::Any + Send>) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "Task panicked with unknown payload".to_string()
    }
}

/// Compute heartbeat cadence from `claim_ttl`: `(ttl / 4).min(15s)`, floored at 1ms.
fn heartbeat_interval(ttl: Duration) -> Duration {
    (ttl / 4)
        .min(MAX_HEARTBEAT_INTERVAL)
        .max(Duration::from_millis(1))
}

fn is_claim_lost_runtime_err(err: &crate::error::RuntimeError) -> bool {
    matches!(
        err,
        crate::error::RuntimeError::Backend(BackendError::ClaimLost(_))
    )
}

impl<B> PooledWorker<B>
where
    B: PersistentBackend + TaskClaimStore + 'static,
{
    fn notify_task_started(&self, instance_id: &str, task_id: glirulus_core::TaskId, attempt: u32) {
        if let Some(observer) = &self.observer {
            observer.on_task_started(&self.worker_id, instance_id, task_id, attempt);
        }
    }

    fn notify_task_completed(
        &self,
        instance_id: &str,
        task_id: glirulus_core::TaskId,
        duration: Duration,
    ) {
        if let Some(observer) = &self.observer {
            observer.on_task_completed(&self.worker_id, instance_id, task_id, duration);
        }
    }

    fn notify_task_failed(
        &self,
        instance_id: &str,
        task_id: glirulus_core::TaskId,
        error: &str,
        will_retry: bool,
    ) {
        if let Some(observer) = &self.observer {
            observer.on_task_failed(&self.worker_id, instance_id, task_id, error, will_retry);
        }
    }

    fn notify_workflow_terminal(&self, instance_id: &str, status: SnapshotStatus) {
        if let Some(observer) = &self.observer {
            observer.on_workflow_terminal(&self.worker_id, instance_id, status);
        }
    }

    fn notify_lease_lost(&self, instance_id: &str, task_id: glirulus_core::TaskId) {
        if let Some(observer) = &self.observer {
            observer.on_lease_lost(&self.worker_id, instance_id, task_id);
        }
    }

    fn notify_terminal_if_applicable(&self, instance_id: &str, status: &WorkflowStatus) {
        match status {
            WorkflowStatus::Completed => {
                self.notify_workflow_terminal(instance_id, SnapshotStatus::Completed);
            }
            WorkflowStatus::Failed(_) => {
                self.notify_workflow_terminal(instance_id, SnapshotStatus::Failed);
            }
            WorkflowStatus::Cancelled { .. } => {
                self.notify_workflow_terminal(instance_id, SnapshotStatus::Cancelled);
            }
            WorkflowStatus::InProgress
            | WorkflowStatus::Paused { .. }
            | WorkflowStatus::Waiting { .. }
            | WorkflowStatus::AwaitingSignal { .. } => {}
        }
    }
    /// Execute a single task using an external executor.
    #[tracing::instrument(
        name = "workflow",
        skip_all,
        fields(
            worker_id = %self.worker_id,
            instance_id = %available_task.instance_id,
            task_id = %available_task.task_id,
            definition_hash = %definition_hash,
        ),
    )]
    pub(super) async fn execute_external_task(
        &self,
        ext_wf: &ExternalWorkflow,
        definition_hash: &glirulus_core::DefinitionHash,
        executor: &ExternalTaskExecutor,
        available_task: &AvailableTask,
    ) -> Result<WorkflowStatus, crate::error::RuntimeError> {
        #[cfg(feature = "otel")]
        if let Some(ref tp) = available_task.trace_parent {
            use tracing_opentelemetry::OpenTelemetrySpanExt;
            let remote_ctx = crate::trace_context::context_from_trace_parent(tp);
            let _ = tracing::Span::current().set_parent(remote_ctx);
        }

        let already_completed = Self::validate_task_preconditions(
            definition_hash,
            &ext_wf.task_index,
            Some(&ext_wf.continuation),
            available_task,
            &available_task.snapshot,
        )?;
        let Some(claim) = self.claim_task(available_task).await? else {
            return Ok(WorkflowStatus::InProgress);
        };

        if let Some(status) = self.check_post_claim_guards(available_task).await? {
            claim.release_quietly().await;
            return Ok(status);
        }

        let mut snapshot = (*available_task.snapshot).clone();
        if !already_completed
            && Self::park_dispatched_control(
                &ext_wf.continuation,
                &available_task.task_id,
                &mut snapshot,
            )?
        {
            match self
                .backend
                .save_snapshot_fenced(&mut snapshot, &claim.fenced)
                .await
            {
                Ok(()) => {}
                Err(BackendError::ClaimLost(msg)) => {
                    tracing::warn!(instance_id = %available_task.instance_id, error = %msg, "claim lost while parking control");
                    self.notify_lease_lost(&available_task.instance_id, available_task.task_id);
                    claim.forget_lost();
                    return Ok(WorkflowStatus::InProgress);
                }
                Err(e) => {
                    claim.release_quietly().await;
                    return Err(e.into());
                }
            }
            self.drain_pending_signal(&available_task.instance_id, &mut snapshot)
                .await?;
            claim.release().await?;
            return Ok(WorkflowStatus::InProgress);
        }
        if already_completed {
            return self
                .resume_checkpointed_task(
                    &ext_wf.continuation,
                    None,
                    available_task,
                    &mut snapshot,
                    claim,
                )
                .await;
        }

        tracing::debug!(
            instance_id = %available_task.instance_id,
            task_id = %available_task.task_id,
            "Executing task (external)"
        );

        let cancel_token = CancellationToken::new();
        let execution_result = self
            .execute_with_deadline_ext(
                ext_wf,
                executor,
                available_task,
                &mut snapshot,
                &claim,
                cancel_token.clone(),
            )
            .await;

        self.settle_execution_result_ext(
            execution_result,
            &ext_wf.continuation,
            &ext_wf.task_index,
            None,
            available_task,
            &mut snapshot,
            claim,
            &cancel_token,
        )
        .await
    }

    /// Run the external executor with an optional deadline.
    async fn execute_with_deadline_ext(
        &self,
        ext_wf: &ExternalWorkflow,
        executor: &ExternalTaskExecutor,
        available_task: &AvailableTask,
        snapshot: &mut WorkflowSnapshot,
        claim: &ActiveTaskClaim<'_, B>,
        cancel_token: CancellationToken,
    ) -> ExecutionOutcome {
        let task_id = available_task.task_id;
        let input = match Self::resolve_dispatch_input(
            &ext_wf.continuation,
            &task_id,
            available_task,
            snapshot,
            None,
        ) {
            Ok(bytes) => bytes,
            Err(e) => return ExecutionOutcome::TaskError(e),
        };
        let indexed_meta = ext_wf.task_index.get(&task_id);
        let task_name =
            Self::dispatch_task_name(&ext_wf.task_index, Some(&ext_wf.continuation), &task_id)
                .unwrap_or_else(|| Arc::from(task_id.to_hex()));

        let deadline = if let Some(timeout) =
            indexed_meta.and_then(glirulus_core::TaskNodeMetadata::timeout)
        {
            snapshot.set_task_deadline(task_id, timeout);
            snapshot.refresh_task_deadline();
            snapshot.task_deadline.clone()
        } else {
            None
        };

        let attempt = snapshot
            .get_retry_state(&task_id)
            .map_or(1, |rs| rs.attempts.saturating_add(1));
        let max_attempts = ext_wf
            .task_index
            .retry_policy(&task_id)
            .map_or(1, |p| p.max_retries.saturating_add(1));

        let task_ctx = TaskExecutionContext {
            workflow_id: Arc::clone(&ext_wf.workflow_id),
            instance_id: Arc::clone(&available_task.instance_id),
            task_id: Arc::clone(&task_name),
            metadata: ext_wf.task_index.build_task_metadata(&task_id),
            workflow_metadata_json: ext_wf.metadata_json.clone(),
        };
        let task_meta = TaskExecutionMeta {
            cancellation_token: Some(cancel_token.clone()),
            attempt: Some(attempt),
            max_attempts: Some(max_attempts),
            fencing_token: Some(claim.fenced.generation),
        };

        self.notify_task_started(&available_task.instance_id, task_id, attempt);
        let started_at = Instant::now();
        let execution_future =
            with_task_context_and_meta(task_ctx, task_meta, executor(&task_name, input));

        let heartbeat_result = self
            .run_with_heartbeat(
                claim,
                deadline.as_ref(),
                &cancel_token,
                AssertUnwindSafe(execution_future).catch_unwind(),
            )
            .await;

        snapshot.clear_task_deadline();

        match heartbeat_result {
            Err(HeartbeatAbort::Timeout(timeout_err)) => ExecutionOutcome::Timeout(timeout_err),
            Err(HeartbeatAbort::LeaseLost(lease_err)) => ExecutionOutcome::LeaseLost(lease_err),
            Ok(Err(panic_payload)) => ExecutionOutcome::Panic(panic_payload),
            Ok(Ok(Err(e))) => ExecutionOutcome::TaskError(e.into()),
            Ok(Ok(Ok(output))) => ExecutionOutcome::Success(output, started_at.elapsed()),
        }
    }

    /// Settle execution outcome (shared by both typed and external workers):
    /// persist results or terminal failures, invoke [`WorkerObserver`] hooks,
    /// and release claims cleanly.
    #[tracing::instrument(
        name = "settle_result",
        skip_all,
        fields(worker_id = %self.worker_id, instance_id = %available_task.instance_id, task_id = %available_task.task_id),
    )]
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn settle_execution_result_ext(
        &self,
        outcome: ExecutionOutcome,
        continuation: &WorkflowContinuation,
        task_index: &glirulus_core::TaskIndex,
        envelope_codec: Option<&dyn EnvelopeCodec>,
        available_task: &AvailableTask,
        snapshot: &mut WorkflowSnapshot,
        claim: ActiveTaskClaim<'_, B>,
        cancel_token: &CancellationToken,
    ) -> Result<WorkflowStatus, crate::error::RuntimeError> {
        tracing::debug!("settling execution result");
        match outcome {
            ExecutionOutcome::LeaseLost(err) => {
                tracing::warn!(
                    instance_id = %available_task.instance_id,
                    task_id = %available_task.task_id,
                    error = %err,
                    "Lease lost during execution — discarding local result without releasing stolen claim"
                );
                self.notify_lease_lost(&available_task.instance_id, available_task.task_id);
                claim.forget_lost();
                Ok(WorkflowStatus::InProgress)
            }
            ExecutionOutcome::Timeout(err) => {
                if let Some(status) = self
                    .settle_cooperative_cancel_if_pending(cancel_token, available_task, &claim)
                    .await?
                {
                    claim.release_quietly().await;
                    return Ok(status);
                }
                let err_str = err.to_string();
                match self
                    .try_schedule_retry(task_index, available_task, snapshot, &err_str, &claim)
                    .await
                {
                    Ok(Some(status)) => {
                        self.notify_task_failed(
                            &available_task.instance_id,
                            available_task.task_id,
                            &err_str,
                            true,
                        );
                        claim.release_quietly().await;
                        return Ok(status);
                    }
                    Err(ref e) if is_claim_lost_runtime_err(e) => {
                        self.notify_lease_lost(&available_task.instance_id, available_task.task_id);
                        claim.forget_lost();
                        return Ok(WorkflowStatus::InProgress);
                    }
                    Ok(None) => {}
                    Err(save_err) => {
                        claim.release_quietly().await;
                        return Err(save_err);
                    }
                }

                tracing::warn!(
                    instance_id = %available_task.instance_id,
                    task_id = %available_task.task_id,
                    error = %err,
                    "Task timed out — marking workflow failed"
                );
                snapshot.mark_failed(err_str.clone());
                match self
                    .backend
                    .save_snapshot_fenced(snapshot, &claim.fenced)
                    .await
                {
                    Ok(()) => {}
                    Err(BackendError::ClaimLost(_)) => {
                        self.notify_lease_lost(&available_task.instance_id, available_task.task_id);
                        claim.forget_lost();
                        return Ok(WorkflowStatus::InProgress);
                    }
                    Err(save_err) => {
                        claim.release_quietly().await;
                        return Err(save_err.into());
                    }
                }
                self.notify_task_failed(
                    &available_task.instance_id,
                    available_task.task_id,
                    &err_str,
                    false,
                );
                self.notify_workflow_terminal(&available_task.instance_id, SnapshotStatus::Failed);
                claim.release_quietly().await;
                Err(err)
            }
            ExecutionOutcome::Panic(panic_payload) => {
                let panic_msg = extract_panic_message(&panic_payload);

                if let Some(status) = self
                    .settle_cooperative_cancel_if_pending(cancel_token, available_task, &claim)
                    .await?
                {
                    claim.release_quietly().await;
                    return Ok(status);
                }

                match self
                    .try_schedule_retry(task_index, available_task, snapshot, &panic_msg, &claim)
                    .await
                {
                    Ok(Some(status)) => {
                        self.notify_task_failed(
                            &available_task.instance_id,
                            available_task.task_id,
                            &panic_msg,
                            true,
                        );
                        claim.release_quietly().await;
                        return Ok(status);
                    }
                    Err(ref e) if is_claim_lost_runtime_err(e) => {
                        self.notify_lease_lost(&available_task.instance_id, available_task.task_id);
                        claim.forget_lost();
                        return Ok(WorkflowStatus::InProgress);
                    }
                    Ok(None) => {}
                    Err(save_err) => {
                        claim.release_quietly().await;
                        return Err(save_err);
                    }
                }

                tracing::error!(
                    instance_id = %available_task.instance_id,
                    task_id = %available_task.task_id,
                    panic = %panic_msg,
                    "Task panicked - marking workflow failed and releasing claim"
                );
                snapshot.mark_failed(panic_msg.clone());
                match self
                    .backend
                    .save_snapshot_fenced(snapshot, &claim.fenced)
                    .await
                {
                    Ok(()) => {}
                    Err(BackendError::ClaimLost(_)) => {
                        self.notify_lease_lost(&available_task.instance_id, available_task.task_id);
                        claim.forget_lost();
                        return Ok(WorkflowStatus::InProgress);
                    }
                    Err(e) => {
                        claim.release_quietly().await;
                        return Err(e.into());
                    }
                }
                self.notify_task_failed(
                    &available_task.instance_id,
                    available_task.task_id,
                    &panic_msg,
                    false,
                );
                self.notify_workflow_terminal(&available_task.instance_id, SnapshotStatus::Failed);
                claim.release_quietly().await;
                Err(WorkflowError::TaskPanicked(panic_msg).into())
            }
            ExecutionOutcome::TaskError(e) => {
                if let Some(status) = self
                    .settle_cooperative_cancel_if_pending(cancel_token, available_task, &claim)
                    .await?
                {
                    claim.release_quietly().await;
                    return Ok(status);
                }

                let err_str = e.to_string();
                match self
                    .try_schedule_retry(task_index, available_task, snapshot, &err_str, &claim)
                    .await
                {
                    Ok(Some(status)) => {
                        self.notify_task_failed(
                            &available_task.instance_id,
                            available_task.task_id,
                            &err_str,
                            true,
                        );
                        claim.release_quietly().await;
                        return Ok(status);
                    }
                    Err(ref err) if is_claim_lost_runtime_err(err) => {
                        self.notify_lease_lost(&available_task.instance_id, available_task.task_id);
                        claim.forget_lost();
                        return Ok(WorkflowStatus::InProgress);
                    }
                    Ok(None) => {}
                    Err(save_err) => {
                        claim.release_quietly().await;
                        return Err(save_err);
                    }
                }

                tracing::error!(
                    instance_id = %available_task.instance_id,
                    task_id = %available_task.task_id,
                    error = %e,
                    "Task execution failed"
                );
                snapshot.mark_failed(err_str.clone());
                match self
                    .backend
                    .save_snapshot_fenced(snapshot, &claim.fenced)
                    .await
                {
                    Ok(()) => {}
                    Err(BackendError::ClaimLost(_)) => {
                        self.notify_lease_lost(&available_task.instance_id, available_task.task_id);
                        claim.forget_lost();
                        return Ok(WorkflowStatus::InProgress);
                    }
                    Err(save_err) => {
                        claim.release_quietly().await;
                        return Err(save_err.into());
                    }
                }
                self.notify_task_failed(
                    &available_task.instance_id,
                    available_task.task_id,
                    &err_str,
                    false,
                );
                self.notify_workflow_terminal(&available_task.instance_id, SnapshotStatus::Failed);
                claim.release_quietly().await;
                Err(e)
            }
            ExecutionOutcome::Success(output, duration) => {
                self.finish_successful_task(
                    continuation,
                    envelope_codec,
                    available_task,
                    snapshot,
                    output,
                    duration,
                    claim,
                )
                .await
            }
        }
    }

    async fn settle_cooperative_cancel_if_pending(
        &self,
        cancel_token: &CancellationToken,
        available_task: &AvailableTask,
        _claim: &ActiveTaskClaim<'_, B>,
    ) -> Result<Option<WorkflowStatus>, crate::error::RuntimeError> {
        if !cancel_token.is_cancelled() {
            return Ok(None);
        }
        if self
            .backend
            .check_and_cancel(&available_task.instance_id, Some(available_task.task_id))
            .await?
        {
            tracing::info!(
                instance_id = %available_task.instance_id,
                task_id = %available_task.task_id,
                "Workflow cancelled cooperatively via heartbeat cancellation token"
            );
            self.notify_workflow_terminal(&available_task.instance_id, SnapshotStatus::Cancelled);
            return Ok(Some(
                self.load_cancelled_status(&available_task.instance_id)
                    .await,
            ));
        }
        Ok(None)
    }

    /// Hold the claim across `commit_task_result`, `resolve_loop_completions`,
    /// and `determine_post_task_status` so no peer worker can steal or race
    /// between intermediate saves and terminal completion.
    #[allow(clippy::too_many_arguments)]
    async fn finish_successful_task(
        &self,
        continuation: &WorkflowContinuation,
        envelope_codec: Option<&dyn EnvelopeCodec>,
        available_task: &AvailableTask,
        snapshot: &mut WorkflowSnapshot,
        output: Bytes,
        duration: Duration,
        claim: ActiveTaskClaim<'_, B>,
    ) -> Result<WorkflowStatus, crate::error::RuntimeError> {
        snapshot.clear_retry_state(&available_task.task_id);
        let commit_res = self
            .commit_task_result(
                continuation,
                available_task,
                snapshot,
                output.clone(),
                &claim,
            )
            .await;
        if let Err(e) = commit_res {
            if is_claim_lost_runtime_err(&e) {
                tracing::warn!(
                    instance_id = %available_task.instance_id,
                    task_id = %available_task.task_id,
                    error = %e,
                    "Claim lost while committing task result"
                );
                self.notify_lease_lost(&available_task.instance_id, available_task.task_id);
                claim.forget_lost();
                return Ok(WorkflowStatus::InProgress);
            }
            claim.release_quietly().await;
            return Err(e);
        }

        let control_res = self
            .resolve_control_completions(continuation, snapshot, envelope_codec, &claim.fenced)
            .await;
        if let Err(e) = control_res {
            if is_claim_lost_runtime_err(&e) {
                self.notify_lease_lost(&available_task.instance_id, available_task.task_id);
                claim.forget_lost();
                return Ok(WorkflowStatus::InProgress);
            }
            if matches!(
                e,
                crate::error::RuntimeError::Workflow(WorkflowError::MaxIterationsExceeded { .. })
            ) {
                let err_str = e.to_string();
                snapshot.mark_failed(err_str.clone());
                let _ = self
                    .backend
                    .save_snapshot_fenced(snapshot, &claim.fenced)
                    .await;
                self.notify_task_failed(
                    &available_task.instance_id,
                    available_task.task_id,
                    &err_str,
                    false,
                );
                self.notify_workflow_terminal(&available_task.instance_id, SnapshotStatus::Failed);
            }
            claim.release_quietly().await;
            return Err(e);
        }

        let status_res = self
            .determine_post_task_status(continuation, available_task, snapshot, output, &claim)
            .await;
        match status_res {
            Ok(status) => {
                self.notify_task_completed(
                    &available_task.instance_id,
                    available_task.task_id,
                    duration,
                );
                self.notify_terminal_if_applicable(&available_task.instance_id, &status);
                claim.release().await?;
                Ok(status)
            }
            Err(e) if is_claim_lost_runtime_err(&e) => {
                self.notify_lease_lost(&available_task.instance_id, available_task.task_id);
                claim.forget_lost();
                Ok(WorkflowStatus::InProgress)
            }
            Err(e) => {
                claim.release_quietly().await;
                Err(e)
            }
        }
    }

    /// Load cancellation status from a snapshot.
    pub(super) async fn load_cancelled_status(&self, instance_id: &str) -> WorkflowStatus {
        if let Ok(snapshot) = self.backend.load_snapshot(instance_id).await
            && let Some((reason, cancelled_by)) = snapshot.state.cancellation_details()
        {
            return WorkflowStatus::Cancelled {
                reason,
                cancelled_by,
            };
        }
        WorkflowStatus::Cancelled {
            reason: None,
            cancelled_by: None,
        }
    }

    /// Load paused status from a snapshot.
    pub(super) async fn load_paused_status(&self, instance_id: &str) -> WorkflowStatus {
        if let Ok(snapshot) = self.backend.load_snapshot(instance_id).await
            && let Some((reason, paused_by)) = snapshot.state.pause_details()
        {
            return WorkflowStatus::Paused { reason, paused_by };
        }
        WorkflowStatus::Paused {
            reason: None,
            paused_by: None,
        }
    }

    /// Execute a single task from an available task.
    ///
    /// # Errors
    ///
    /// Returns an error if the task cannot be claimed, definition hash mismatches,
    /// task execution fails, or snapshot update fails.
    #[tracing::instrument(
        name = "workflow",
        skip_all,
        fields(
            worker_id = %self.worker_id,
            instance_id = %available_task.instance_id,
            task_id = %available_task.task_id,
            definition_hash = %available_task.workflow_definition_hash,
        ),
    )]
    pub async fn execute_task<C, Input, M>(
        &self,
        workflow: &Workflow<C, Input, M>,
        available_task: AvailableTask,
    ) -> Result<WorkflowStatus, crate::error::RuntimeError>
    where
        Input: Send + 'static,
        M: Send + Sync + 'static,
        C: Codec
            + EnvelopeCodec
            + sealed::DecodeValue<Input>
            + sealed::EncodeValue<Input>
            + 'static,
    {
        #[cfg(feature = "otel")]
        if let Some(ref tp) = available_task.trace_parent {
            use tracing_opentelemetry::OpenTelemetrySpanExt;
            let remote_ctx = crate::trace_context::context_from_trace_parent(tp);
            let _ = tracing::Span::current().set_parent(remote_ctx);
        }

        let already_completed = Self::validate_task_preconditions(
            workflow.definition_hash(),
            workflow.task_index(),
            None,
            &available_task,
            &available_task.snapshot,
        )?;
        let Some(claim) = self.claim_task(&available_task).await? else {
            return Ok(WorkflowStatus::InProgress);
        };

        if let Some(status) = self.check_post_claim_guards(&available_task).await? {
            claim.release_quietly().await;
            return Ok(status);
        }

        let mut snapshot = (*available_task.snapshot).clone();
        if !already_completed
            && Self::park_dispatched_control(
                workflow.continuation(),
                &available_task.task_id,
                &mut snapshot,
            )?
        {
            match self
                .backend
                .save_snapshot_fenced(&mut snapshot, &claim.fenced)
                .await
            {
                Ok(()) => {}
                Err(BackendError::ClaimLost(_)) => {
                    self.notify_lease_lost(&available_task.instance_id, available_task.task_id);
                    claim.forget_lost();
                    return Ok(WorkflowStatus::InProgress);
                }
                Err(e) => {
                    claim.release_quietly().await;
                    return Err(e.into());
                }
            }
            self.drain_pending_signal(&available_task.instance_id, &mut snapshot)
                .await?;
            claim.release().await?;
            return Ok(WorkflowStatus::InProgress);
        }
        if already_completed {
            return self
                .resume_checkpointed_task(
                    workflow.continuation(),
                    Some(workflow.codec().as_ref()),
                    &available_task,
                    &mut snapshot,
                    claim,
                )
                .await;
        }

        tracing::debug!(
            instance_id = %available_task.instance_id,
            task_id = %available_task.task_id,
            "Executing task"
        );

        let cancel_token = CancellationToken::new();
        let execution_result = self
            .execute_with_deadline(
                workflow,
                &available_task,
                &mut snapshot,
                &claim,
                cancel_token.clone(),
            )
            .await;

        self.settle_execution_result(
            execution_result,
            workflow,
            &available_task,
            &mut snapshot,
            claim,
            &cancel_token,
        )
        .await
    }

    /// Run the task future with an optional deadline, returning the panic-wrapped result.
    async fn execute_with_deadline<C, Input, M>(
        &self,
        workflow: &Workflow<C, Input, M>,
        available_task: &AvailableTask,
        snapshot: &mut WorkflowSnapshot,
        claim: &ActiveTaskClaim<'_, B>,
        cancel_token: CancellationToken,
    ) -> ExecutionOutcome
    where
        Input: Send + 'static,
        M: Send + Sync + 'static,
        C: Codec
            + EnvelopeCodec
            + sealed::DecodeValue<Input>
            + sealed::EncodeValue<Input>
            + 'static,
    {
        let continuation = workflow.continuation();
        let task_index = workflow.task_index();
        let task_id = available_task.task_id;
        let input = match Self::resolve_dispatch_input(
            continuation,
            &task_id,
            available_task,
            snapshot,
            Some(workflow.codec().as_ref()),
        ) {
            Ok(bytes) => bytes,
            Err(e) => return ExecutionOutcome::TaskError(e),
        };
        let typed_branch_id = Self::find_branch_node_id(continuation, &task_id).map(str::to_owned);
        let pre_branch_input = typed_branch_id.as_ref().map(|_| input.clone());
        let indexed_meta = task_index.get(&task_id);
        let task_name: Arc<str> =
            indexed_meta.map_or_else(|| Arc::from(task_id.to_hex()), |m| Arc::clone(m.name()));

        let deadline = if let Some(timeout) =
            indexed_meta.and_then(glirulus_core::TaskNodeMetadata::timeout)
        {
            snapshot.set_task_deadline(task_id, timeout);
            snapshot.refresh_task_deadline();
            snapshot.task_deadline.clone()
        } else {
            None
        };

        let attempt = snapshot
            .get_retry_state(&task_id)
            .map_or(1, |rs| rs.attempts.saturating_add(1));
        let max_attempts = task_index
            .retry_policy(&task_id)
            .map_or(1, |p| p.max_retries.saturating_add(1));

        let task_ctx = TaskExecutionContext {
            workflow_id: Arc::from(workflow.context().workflow_id()),
            instance_id: Arc::clone(&available_task.instance_id),
            task_id: Arc::clone(&task_name),
            metadata: task_index.build_task_metadata(&task_id),
            workflow_metadata_json: workflow.context().metadata_json.clone(),
        };
        let task_meta = TaskExecutionMeta {
            cancellation_token: Some(cancel_token.clone()),
            attempt: Some(attempt),
            max_attempts: Some(max_attempts),
            fencing_token: Some(claim.fenced.generation),
        };

        self.notify_task_started(&available_task.instance_id, task_id, attempt);
        let started_at = Instant::now();
        let execution_future = with_task_context_and_meta(task_ctx, task_meta, async move {
            Self::execute_task_by_id(continuation, &task_name, input).await
        });

        let heartbeat_result = self
            .run_with_heartbeat(
                claim,
                deadline.as_ref(),
                &cancel_token,
                AssertUnwindSafe(execution_future).catch_unwind(),
            )
            .await;

        snapshot.clear_task_deadline();

        match heartbeat_result {
            Err(HeartbeatAbort::Timeout(timeout_err)) => ExecutionOutcome::Timeout(timeout_err),
            Err(HeartbeatAbort::LeaseLost(lease_err)) => ExecutionOutcome::LeaseLost(lease_err),
            Ok(Err(panic_payload)) => ExecutionOutcome::Panic(panic_payload),
            Ok(Ok(Err(e))) => ExecutionOutcome::TaskError(e),
            Ok(Ok(Ok(output))) => {
                if let (Some(_branch_id), Some(orig_input)) = (typed_branch_id, pre_branch_input) {
                    match workflow.codec().decode_string(&output) {
                        Ok(key) => {
                            let checkpoint = encode_typed_branch_checkpoint(&key, &orig_input);
                            ExecutionOutcome::Success(checkpoint, started_at.elapsed())
                        }
                        Err(e) => ExecutionOutcome::TaskError(e.into()),
                    }
                } else {
                    ExecutionOutcome::Success(output, started_at.elapsed())
                }
            }
        }
    }

    /// Try to schedule a retry for a failed task using a fenced snapshot save.
    async fn try_schedule_retry(
        &self,
        task_index: &glirulus_core::TaskIndex,
        available_task: &AvailableTask,
        snapshot: &mut WorkflowSnapshot,
        error_msg: &str,
        claim: &ActiveTaskClaim<'_, B>,
    ) -> Result<Option<WorkflowStatus>, crate::error::RuntimeError> {
        let Some(policy) = task_index.retry_policy(&available_task.task_id) else {
            return Ok(None);
        };

        if policy.max_retries == 0 || snapshot.retries_exhausted(&available_task.task_id) {
            snapshot.update_retry_last_error(
                &available_task.task_id,
                error_msg,
                Some(&self.worker_id),
            );
            return Ok(None);
        }

        let next_retry_at = snapshot.record_retry(
            available_task.task_id,
            policy,
            error_msg,
            Some(&self.worker_id),
        );
        snapshot.clear_task_deadline();
        self.backend
            .save_snapshot_fenced(snapshot, &claim.fenced)
            .await?;

        tracing::info!(
            instance_id = %available_task.instance_id,
            task_id = %available_task.task_id,
            attempt = snapshot.get_retry_state(&available_task.task_id).map_or(0, |rs| rs.attempts),
            max_retries = policy.max_retries,
            %next_retry_at,
            "Scheduling retry"
        );

        Ok(Some(WorkflowStatus::InProgress))
    }

    /// Settle the outcome of typed task execution by delegating to the shared
    /// settlement path.
    async fn settle_execution_result<C, Input, M>(
        &self,
        outcome: ExecutionOutcome,
        workflow: &Workflow<C, Input, M>,
        available_task: &AvailableTask,
        snapshot: &mut WorkflowSnapshot,
        claim: ActiveTaskClaim<'_, B>,
        cancel_token: &CancellationToken,
    ) -> Result<WorkflowStatus, crate::error::RuntimeError>
    where
        Input: Send + 'static,
        M: Send + Sync + 'static,
        C: Codec
            + EnvelopeCodec
            + sealed::DecodeValue<Input>
            + sealed::EncodeValue<Input>
            + 'static,
    {
        self.settle_execution_result_ext(
            outcome,
            workflow.continuation(),
            workflow.task_index(),
            Some(workflow.codec().as_ref()),
            available_task,
            snapshot,
            claim,
            cancel_token,
        )
        .await
    }

    /// Acquire a fenced claim on the task, returning an `ActiveTaskClaim`.
    async fn claim_task(
        &self,
        available_task: &AvailableTask,
    ) -> Result<Option<ActiveTaskClaim<'_, B>>, crate::error::RuntimeError> {
        let fenced = self
            .backend
            .claim_task_fenced(
                &available_task.instance_id,
                &available_task.task_id,
                &self.worker_id,
                self.claim_ttl
                    .and_then(|d| chrono::Duration::from_std(d).ok()),
            )
            .await?;

        if let Some(fenced) = fenced {
            tracing::debug!(
                instance_id = %available_task.instance_id,
                task_id = %available_task.task_id,
                generation = fenced.generation,
                "Claim successful"
            );
            self.active_claims
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert((fenced.claim.instance_id.to_string(), fenced.claim.task_id));
            Ok(Some(ActiveTaskClaim {
                backend: &self.backend,
                active_claims: &self.active_claims,
                fenced,
            }))
        } else {
            tracing::debug!(
                instance_id = %available_task.instance_id,
                task_id = %available_task.task_id,
                "Task was already claimed by another worker"
            );
            Ok(None)
        }
    }

    /// Check cancel/pause guards after claiming.
    async fn check_post_claim_guards(
        &self,
        available_task: &AvailableTask,
    ) -> Result<Option<WorkflowStatus>, crate::error::RuntimeError> {
        if self
            .backend
            .check_and_cancel(&available_task.instance_id, Some(available_task.task_id))
            .await?
        {
            tracing::info!(
                instance_id = %available_task.instance_id,
                task_id = %available_task.task_id,
                "Workflow was cancelled, releasing claim"
            );
            self.notify_workflow_terminal(&available_task.instance_id, SnapshotStatus::Cancelled);
            return Ok(Some(
                self.load_cancelled_status(&available_task.instance_id)
                    .await,
            ));
        }

        if self
            .backend
            .check_and_pause(&available_task.instance_id)
            .await?
        {
            tracing::info!(
                instance_id = %available_task.instance_id,
                task_id = %available_task.task_id,
                "Workflow was paused, releasing claim"
            );
            return Ok(Some(
                self.load_paused_status(&available_task.instance_id).await,
            ));
        }

        Ok(None)
    }

    /// Execute a future with:
    /// 1. An independent `sleep_until(deadline)` arm so task timeouts fire on time
    ///    regardless of `claim_ttl` (including when `claim_ttl = None`).
    /// 2. Periodic lease heartbeats at `(ttl / 4).min(15s)` that immediately abort
    ///    the task on `BackendError::ClaimLost` (or 3 consecutive extension errors).
    /// 3. Heartbeat cancel-signal probes that trigger `cancel_token` for cooperative
    ///    cancellation of long-running tasks.
    #[tracing::instrument(
        name = "task",
        skip_all,
        fields(worker_id = %self.worker_id, instance_id = %claim.instance_id(), task_id = %claim.task_id()),
    )]
    #[allow(clippy::too_many_lines)]
    async fn run_with_heartbeat<F, T>(
        &self,
        claim: &ActiveTaskClaim<'_, B>,
        deadline: Option<&TaskDeadline>,
        cancel_token: &CancellationToken,
        future: F,
    ) -> Result<T, HeartbeatAbort>
    where
        F: std::future::Future<Output = T>,
    {
        tracing::debug!("running task with heartbeat");
        let chrono_ttl = self
            .claim_ttl
            .and_then(|d| chrono::Duration::from_std(d).ok());

        let mut heartbeat_timer = self
            .claim_ttl
            .map(|ttl| time::interval(heartbeat_interval(ttl)));
        if let Some(timer) = heartbeat_timer.as_mut() {
            timer.set_missed_tick_behavior(time::MissedTickBehavior::Delay);
            timer.tick().await; // skip immediate tick
        }

        let deadline_sleep = deadline.map(|dl| {
            let remaining = (dl.deadline - chrono::Utc::now())
                .to_std()
                .unwrap_or(Duration::ZERO);
            time::sleep_until(time::Instant::now() + remaining)
        });

        let mut consecutive_extend_failures: u32 = 0;

        tokio::pin!(future);
        tokio::pin!(deadline_sleep);

        loop {
            tokio::select! {
                biased;

                result = &mut future => break Ok(result),

                () = async {
                    if let Some(sleep) = deadline_sleep.as_mut().as_pin_mut() {
                        sleep.await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    cancel_token.cancel();
                    if let Some(dl) = deadline {
                        tracing::warn!(
                            instance_id = %claim.instance_id(),
                            task_id = %dl.task_id,
                            "Task deadline expired, cancelling"
                        );
                        return Err(HeartbeatAbort::Timeout(
                            WorkflowError::TaskTimedOut {
                                task_id: dl.task_id,
                                timeout: Duration::from_millis(dl.timeout_ms),
                            }
                            .into(),
                        ));
                    }
                }

                () = async {
                    if let Some(timer) = heartbeat_timer.as_mut() {
                        timer.tick().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    if let Some(ttl) = chrono_ttl {
                        tracing::trace!(
                            instance_id = %claim.instance_id(),
                            task_id = %claim.task_id(),
                            "Extending task claim via heartbeat"
                        );
                        match self
                            .backend
                            .extend_task_claim(
                                claim.instance_id(),
                                &claim.task_id(),
                                claim.worker_id(),
                                ttl,
                            )
                            .await
                        {
                            Ok(()) => {
                                consecutive_extend_failures = 0;
                            }
                            Err(e @ BackendError::ClaimLost(_)) => {
                                cancel_token.cancel();
                                tracing::warn!(
                                    instance_id = %claim.instance_id(),
                                    task_id = %claim.task_id(),
                                    error = %e,
                                    "Task claim lost during heartbeat, aborting task"
                                );
                                return Err(HeartbeatAbort::LeaseLost(e));
                            }
                            Err(e) => {
                                consecutive_extend_failures =
                                    consecutive_extend_failures.saturating_add(1);
                                tracing::warn!(
                                    instance_id = %claim.instance_id(),
                                    task_id = %claim.task_id(),
                                    consecutive_failures = consecutive_extend_failures,
                                    error = %e,
                                    "Failed to extend task claim"
                                );
                                if consecutive_extend_failures >= MAX_CONSECUTIVE_EXTEND_FAILURES {
                                    cancel_token.cancel();
                                    return Err(HeartbeatAbort::LeaseLost(BackendError::ClaimLost(
                                        format!(
                                            "heartbeat extension failed {consecutive_extend_failures} consecutive times: {e}"
                                        ),
                                    )));
                                }
                            }
                        }
                    }

                    // Probe pending cancel signal so long-running tasks observing
                    // `current_cancellation_token()` can exit cooperatively.
                    if !cancel_token.is_cancelled()
                        && let Ok(Some(_)) = self
                            .backend
                            .get_signal(claim.instance_id(), SignalKind::Cancel)
                            .await
                    {
                        tracing::info!(
                            instance_id = %claim.instance_id(),
                            task_id = %claim.task_id(),
                            "Cancel signal detected on heartbeat — triggering task cancellation token"
                        );
                        cancel_token.cancel();
                    }
                }
            }
        }
    }

    /// A crash can persist the final task result before workflow completion.
    /// Continue that checkpoint under a real claim without repeating its effect.
    async fn resume_checkpointed_task(
        &self,
        continuation: &WorkflowContinuation,
        envelope_codec: Option<&dyn EnvelopeCodec>,
        available_task: &AvailableTask,
        snapshot: &mut WorkflowSnapshot,
        claim: ActiveTaskClaim<'_, B>,
    ) -> Result<WorkflowStatus, crate::error::RuntimeError> {
        let output = snapshot
            .get_task_result(&available_task.task_id)
            .map(|result| result.output.clone())
            .ok_or_else(|| WorkflowError::TaskNotFound(available_task.task_id.to_hex()))?;
        self.finish_successful_task(
            continuation,
            envelope_codec,
            available_task,
            snapshot,
            output,
            Duration::ZERO,
            claim,
        )
        .await
    }

    /// Persist task result while keeping `claim` held by the caller.
    async fn commit_task_result(
        &self,
        continuation: &WorkflowContinuation,
        available_task: &AvailableTask,
        snapshot: &mut WorkflowSnapshot,
        output: Bytes,
        claim: &ActiveTaskClaim<'_, B>,
    ) -> Result<(), crate::error::RuntimeError> {
        snapshot.mark_task_completed(available_task.task_id, output);
        tracing::debug!(
            instance_id = %available_task.instance_id,
            task_id = %available_task.task_id,
            "Task completed"
        );

        self.update_position_after_task(continuation, &available_task.task_id, snapshot)?;
        #[cfg(feature = "otel")]
        {
            snapshot.trace_parent = crate::trace_context::current_trace_parent();
        }
        self.backend
            .save_snapshot_fenced(snapshot, &claim.fenced)
            .await?;

        self.drain_pending_signal(&available_task.instance_id, snapshot)
            .await?;
        Ok(())
    }

    /// If `snapshot` is at `AtSignal`, consume any buffered event that arrived
    /// before this save committed and advance the snapshot to the next position.
    async fn drain_pending_signal(
        &self,
        instance_id: &Arc<str>,
        snapshot: &mut WorkflowSnapshot,
    ) -> Result<(), crate::error::RuntimeError> {
        loop {
            let (signal_id, signal_name, next_task_id) = match &snapshot.state {
                glirulus_core::snapshot::WorkflowSnapshotState::InProgress {
                    position:
                        glirulus_core::snapshot::ExecutionPosition::AtSignal {
                            signal_id,
                            signal_name,
                            next_task_id,
                            ..
                        },
                    ..
                } => (*signal_id, signal_name.clone(), *next_task_id),
                _ => return Ok(()),
            };

            let payload = self
                .backend
                .consume_event(instance_id, &signal_name)
                .await?;
            if crate::execution::refresh_consumed_signal(self.backend.as_ref(), snapshot, signal_id)
                .await?
            {
                continue;
            }
            let Some(payload) = payload else {
                return Ok(());
            };

            tracing::debug!(
                instance_id = %instance_id,
                %signal_name,
                "draining buffered signal that landed during the AtTask→AtSignal transition"
            );
            snapshot.mark_task_completed(signal_id, payload.clone());
            if let Some(next_id) = next_task_id {
                snapshot.update_position(glirulus_core::snapshot::ExecutionPosition::AtTask {
                    task_id: next_id,
                });
            } else {
                snapshot.mark_completed(payload);
            }
            self.backend.save_snapshot(snapshot).await?;
        }
    }

    /// Determine workflow status after a task completes (claim still held).
    async fn determine_post_task_status(
        &self,
        continuation: &WorkflowContinuation,
        available_task: &AvailableTask,
        snapshot: &mut WorkflowSnapshot,
        output: Bytes,
        claim: &ActiveTaskClaim<'_, B>,
    ) -> Result<WorkflowStatus, crate::error::RuntimeError> {
        if self
            .backend
            .check_and_cancel(&available_task.instance_id, None)
            .await?
        {
            tracing::info!(
                instance_id = %available_task.instance_id,
                task_id = %available_task.task_id,
                "Workflow was cancelled after task completion"
            );
            return Ok(self
                .load_cancelled_status(&available_task.instance_id)
                .await);
        }

        if self
            .backend
            .check_and_pause(&available_task.instance_id)
            .await?
        {
            tracing::info!(
                instance_id = %available_task.instance_id,
                task_id = %available_task.task_id,
                "Workflow was paused after task completion"
            );
            return Ok(self.load_paused_status(&available_task.instance_id).await);
        }

        if self.is_workflow_complete(continuation, snapshot) {
            tracing::info!(
                instance_id = %available_task.instance_id,
                task_id = %available_task.task_id,
                "Workflow complete"
            );
            let final_output = snapshot.get_last_task_output().unwrap_or(output);
            snapshot.mark_completed(final_output);
            self.backend
                .save_snapshot_fenced(snapshot, &claim.fenced)
                .await?;
            Ok(WorkflowStatus::Completed)
        } else {
            tracing::debug!(
                instance_id = %available_task.instance_id,
                task_id = %available_task.task_id,
                "Task completed, workflow continues"
            );
            Ok(WorkflowStatus::InProgress)
        }
    }
}
