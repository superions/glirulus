//! Worker continuation lookup, dispatch positioning, control-flow resolution,
//! and checkpoint progression.

use super::branch_selector::{decode_typed_branch_checkpoint, encode_typed_branch_checkpoint};
use super::{BranchSelection, PooledWorker};
use bytes::Bytes;
use glirulus_core::codec::{EnvelopeCodec, LoopDecision};
use glirulus_core::error::{CodecError, WorkflowError};
use glirulus_core::snapshot::{ExecutionPosition, TaskHint, WorkflowSnapshot};
use glirulus_core::task_claim::AvailableTask;
use glirulus_core::workflow::WorkflowContinuation;
use glirulus_persistence::{PersistentBackend, TaskClaimStore};
use std::pin::Pin;
use std::sync::Arc;

enum ForkInputSource {
    InitialInput,
    TaskOutput(glirulus_core::TaskId),
}

/// Internal snapshot task-result key storing `again_value` between loop iterations.
pub(super) fn loop_iter_input_id(loop_id: &str) -> glirulus_core::TaskId {
    glirulus_core::TaskId::from(format!("{loop_id}::glirulus_loop_input").as_str())
}

/// Internal snapshot task-result key preserving the selected branch routing key even after
/// the branch node's primary result is finalized to a `BranchEnvelope`.
pub(super) fn branch_selection_id(branch_id: &str) -> glirulus_core::TaskId {
    glirulus_core::TaskId::from(format!("{branch_id}::glirulus_branch_selection").as_str())
}

impl<B> PooledWorker<B>
where
    B: PersistentBackend + TaskClaimStore + 'static,
{
    /// Resolve a task or branch node's human-readable name from `task_index`
    /// (falling back to walking `continuation` if provided).
    pub(super) fn dispatch_task_name(
        task_index: &glirulus_core::TaskIndex,
        continuation: Option<&WorkflowContinuation>,
        task_id: &glirulus_core::TaskId,
    ) -> Option<Arc<str>> {
        task_index.name(task_id).cloned().or_else(|| {
            continuation?.iter_nodes().find_map(|node| {
                (node.kind == glirulus_core::workflow::NodeKind::Branch
                    && glirulus_core::TaskId::from(node.id) == *task_id)
                    .then(|| Arc::from(node.id))
            })
        })
    }

    /// Validate task preconditions without side effects.
    ///
    /// Checks definition hash match, task existence in continuation,
    /// and whether the current task has a retained result.
    /// `Ok(true)` requires checkpoint continuation after claiming, never execution.
    pub(super) fn validate_task_preconditions(
        definition_hash: &glirulus_core::DefinitionHash,
        task_index: &glirulus_core::TaskIndex,
        continuation: Option<&WorkflowContinuation>,
        available_task: &AvailableTask,
        snapshot: &WorkflowSnapshot,
    ) -> Result<bool, crate::error::RuntimeError> {
        if available_task.workflow_definition_hash != *definition_hash {
            return Err(WorkflowError::DefinitionMismatch {
                expected: *definition_hash,
                found: available_task.workflow_definition_hash,
            }
            .into());
        }

        if Self::dispatch_task_name(task_index, continuation, &available_task.task_id).is_none() {
            tracing::error!(
                instance_id = %available_task.instance_id,
                task_id = %available_task.task_id,
                "Task does not exist in workflow"
            );
            return Err(WorkflowError::TaskNotFound(available_task.task_id.to_hex()).into());
        }

        if snapshot.get_task_result(&available_task.task_id).is_some() {
            tracing::debug!(
                instance_id = %available_task.instance_id,
                task_id = %available_task.task_id,
                "Task already completed, resuming checkpoint"
            );
            return Ok(true);
        }

        Ok(false)
    }

    /// If `task_id` is the entry task of a `Fork`'s join continuation,
    /// return the slice of branches whose outputs feed the join.
    pub(super) fn find_fork_branches_for_join<'a>(
        continuation: &'a WorkflowContinuation,
        task_id: &glirulus_core::TaskId,
    ) -> Option<&'a [Arc<WorkflowContinuation>]> {
        match continuation {
            WorkflowContinuation::Task { next, .. }
            | WorkflowContinuation::Delay { next, .. }
            | WorkflowContinuation::AwaitSignal { next, .. } => next
                .as_deref()
                .and_then(|n| Self::find_fork_branches_for_join(n, task_id)),
            WorkflowContinuation::Fork { branches, join, .. } => {
                if let Some(join_cont) = join {
                    let join_first = glirulus_core::TaskId::from(join_cont.first_task_id());
                    if join_first == *task_id {
                        return Some(&branches[..]);
                    }
                    if let Some(b) = Self::find_fork_branches_for_join(join_cont, task_id) {
                        return Some(b);
                    }
                }
                for branch in branches {
                    if let Some(b) = Self::find_fork_branches_for_join(branch, task_id) {
                        return Some(b);
                    }
                }
                None
            }
            WorkflowContinuation::Branch {
                branches,
                default,
                next,
                ..
            } => {
                for branch_cont in branches.values() {
                    if let Some(b) = Self::find_fork_branches_for_join(branch_cont, task_id) {
                        return Some(b);
                    }
                }
                if let Some(def) = default
                    && let Some(b) = Self::find_fork_branches_for_join(def, task_id)
                {
                    return Some(b);
                }
                next.as_deref()
                    .and_then(|n| Self::find_fork_branches_for_join(n, task_id))
            }
            WorkflowContinuation::Loop { body, next, .. } => {
                Self::find_fork_branches_for_join(body, task_id).or_else(|| {
                    next.as_deref()
                        .and_then(|n| Self::find_fork_branches_for_join(n, task_id))
                })
            }
            WorkflowContinuation::ChildWorkflow { child, next, .. } => {
                Self::find_fork_branches_for_join(child, task_id).or_else(|| {
                    next.as_deref()
                        .and_then(|n| Self::find_fork_branches_for_join(n, task_id))
                })
            }
        }
    }

    /// Resolve the input bytes for `task_id` before dispatch, handling:
    /// 1. `Fork` join (assembling `NamedBranchResults` when `envelope_codec` is available),
    /// 2. `Fork` branch entry (preserving the pre-fork input across all branches),
    /// 3. Typed `Branch` chosen arm entry (preserving the pre-branch input),
    /// 4. `Loop` body re-entry (passing `again_value` from the previous iteration),
    /// 5. Fallback to `available_task.input`.
    pub(super) fn resolve_dispatch_input(
        continuation: &WorkflowContinuation,
        task_id: &glirulus_core::TaskId,
        available_task: &AvailableTask,
        snapshot: &WorkflowSnapshot,
        envelope_codec: Option<&dyn EnvelopeCodec>,
    ) -> Result<Bytes, crate::error::RuntimeError> {
        if let Some(codec) = envelope_codec
            && let Some(branches) = Self::find_fork_branches_for_join(continuation, task_id)
        {
            let mut results = Vec::with_capacity(branches.len());
            for branch in branches {
                let branch_name = branch.id().to_string();
                let terminal_tid = glirulus_core::TaskId::from(branch.terminal_task_id());
                let output = snapshot
                    .get_task_result_bytes(&terminal_tid)
                    .ok_or_else(|| WorkflowError::TaskNotFound(branch_name.clone()))?;
                results.push((branch_name, output));
            }
            return crate::execution::serialize_branch_results(&results, codec);
        }

        if let Some(loop_id) = Self::find_loop_id_for_body_entry(continuation, task_id)
            && let Some(iter_input) = snapshot.get_task_result_bytes(&loop_iter_input_id(loop_id))
        {
            return Ok(iter_input);
        }

        if let Some(branch_id) = Self::find_branch_id_for_arm_entry(continuation, task_id)
            && let Some(branch_payload) =
                snapshot.get_task_result_bytes(&glirulus_core::TaskId::from(branch_id))
            && let Some((_, orig_input)) = decode_typed_branch_checkpoint(&branch_payload)
        {
            return Ok(Bytes::copy_from_slice(orig_input));
        }

        if let Some(source) = Self::find_fork_predecessor_output_id(continuation, task_id, None) {
            match source {
                ForkInputSource::TaskOutput(pred_tid) => {
                    if let Some(pre_fork) = snapshot.get_task_result_bytes(&pred_tid) {
                        return Ok(pre_fork);
                    }
                }
                ForkInputSource::InitialInput => {
                    if let Some(init) = snapshot.initial_input.clone() {
                        return Ok(init);
                    }
                }
            }
        }

        Ok(available_task.input.clone())
    }

    /// Return `Some(pred_task_id)` if `task_id` is the entry task of any branch
    /// of a `Fork`, where `pred_task_id` is `None` for a root `Fork` (use
    /// `snapshot.initial_input`) or `Some(tid)` for the durable output node ID
    /// of the predecessor feeding into the `Fork`.
    fn find_fork_predecessor_output_id(
        continuation: &WorkflowContinuation,
        task_id: &glirulus_core::TaskId,
        predecessor: Option<glirulus_core::TaskId>,
    ) -> Option<ForkInputSource> {
        match continuation {
            WorkflowContinuation::Fork { branches, join, .. } => {
                for branch in branches {
                    if glirulus_core::TaskId::from(branch.first_task_id()) == *task_id {
                        return Some(
                            predecessor
                                .map_or(ForkInputSource::InitialInput, ForkInputSource::TaskOutput),
                        );
                    }
                    if let Some(found) =
                        Self::find_fork_predecessor_output_id(branch, task_id, predecessor)
                    {
                        return Some(found);
                    }
                }
                join.as_deref()
                    .and_then(|j| Self::find_fork_predecessor_output_id(j, task_id, None))
            }
            WorkflowContinuation::Task { id, next, .. }
            | WorkflowContinuation::Delay { id, next, .. }
            | WorkflowContinuation::AwaitSignal { id, next, .. } => {
                let pred = Some(glirulus_core::TaskId::from(id.as_str()));
                next.as_deref()
                    .and_then(|n| Self::find_fork_predecessor_output_id(n, task_id, pred))
            }
            WorkflowContinuation::Branch {
                id,
                branches,
                default,
                next,
                ..
            } => {
                for b in branches.values() {
                    if let Some(found) =
                        Self::find_fork_predecessor_output_id(b, task_id, predecessor)
                    {
                        return Some(found);
                    }
                }
                if let Some(d) = default
                    && let Some(found) =
                        Self::find_fork_predecessor_output_id(d, task_id, predecessor)
                {
                    return Some(found);
                }
                let pred = Some(glirulus_core::TaskId::from(id.as_str()));
                next.as_deref()
                    .and_then(|n| Self::find_fork_predecessor_output_id(n, task_id, pred))
            }
            WorkflowContinuation::Loop { id, body, next, .. } => {
                Self::find_fork_predecessor_output_id(body, task_id, predecessor).or_else(|| {
                    let pred = Some(glirulus_core::TaskId::from(id.as_str()));
                    next.as_deref()
                        .and_then(|n| Self::find_fork_predecessor_output_id(n, task_id, pred))
                })
            }
            WorkflowContinuation::ChildWorkflow { id, child, next } => {
                Self::find_fork_predecessor_output_id(child, task_id, predecessor).or_else(|| {
                    let pred = Some(glirulus_core::TaskId::from(id.as_str()));
                    next.as_deref()
                        .and_then(|n| Self::find_fork_predecessor_output_id(n, task_id, pred))
                })
            }
        }
    }

    /// Return `branch_id` if `task_id` is the entry task of any arm (or default) of a `Branch`.
    fn find_branch_id_for_arm_entry<'a>(
        continuation: &'a WorkflowContinuation,
        task_id: &glirulus_core::TaskId,
    ) -> Option<&'a str> {
        match continuation {
            WorkflowContinuation::Branch {
                id,
                branches,
                default,
                next,
                ..
            } => {
                for b in branches.values() {
                    if glirulus_core::TaskId::from(b.first_task_id()) == *task_id {
                        return Some(id.as_str());
                    }
                    if let Some(found) = Self::find_branch_id_for_arm_entry(b, task_id) {
                        return Some(found);
                    }
                }
                if let Some(d) = default {
                    if glirulus_core::TaskId::from(d.first_task_id()) == *task_id {
                        return Some(id.as_str());
                    }
                    if let Some(found) = Self::find_branch_id_for_arm_entry(d, task_id) {
                        return Some(found);
                    }
                }
                next.as_deref()
                    .and_then(|n| Self::find_branch_id_for_arm_entry(n, task_id))
            }
            WorkflowContinuation::Task { next, .. }
            | WorkflowContinuation::Delay { next, .. }
            | WorkflowContinuation::AwaitSignal { next, .. } => next
                .as_deref()
                .and_then(|n| Self::find_branch_id_for_arm_entry(n, task_id)),
            WorkflowContinuation::Fork { branches, join, .. } => branches
                .iter()
                .find_map(|b| Self::find_branch_id_for_arm_entry(b, task_id))
                .or_else(|| {
                    join.as_deref()
                        .and_then(|j| Self::find_branch_id_for_arm_entry(j, task_id))
                }),
            WorkflowContinuation::Loop { body, next, .. } => {
                Self::find_branch_id_for_arm_entry(body, task_id).or_else(|| {
                    next.as_deref()
                        .and_then(|n| Self::find_branch_id_for_arm_entry(n, task_id))
                })
            }
            WorkflowContinuation::ChildWorkflow { child, next, .. } => {
                Self::find_branch_id_for_arm_entry(child, task_id).or_else(|| {
                    next.as_deref()
                        .and_then(|n| Self::find_branch_id_for_arm_entry(n, task_id))
                })
            }
        }
    }

    /// Return `loop_id` if `task_id` is the entry task of a `Loop`'s body.
    fn find_loop_id_for_body_entry<'a>(
        continuation: &'a WorkflowContinuation,
        task_id: &glirulus_core::TaskId,
    ) -> Option<&'a str> {
        match continuation {
            WorkflowContinuation::Loop { id, body, next, .. } => {
                if glirulus_core::TaskId::from(body.first_task_id()) == *task_id {
                    return Some(id.as_str());
                }
                Self::find_loop_id_for_body_entry(body, task_id).or_else(|| {
                    next.as_deref()
                        .and_then(|n| Self::find_loop_id_for_body_entry(n, task_id))
                })
            }
            WorkflowContinuation::Task { next, .. }
            | WorkflowContinuation::Delay { next, .. }
            | WorkflowContinuation::AwaitSignal { next, .. } => next
                .as_deref()
                .and_then(|n| Self::find_loop_id_for_body_entry(n, task_id)),
            WorkflowContinuation::Fork { branches, join, .. } => branches
                .iter()
                .find_map(|b| Self::find_loop_id_for_body_entry(b, task_id))
                .or_else(|| {
                    join.as_deref()
                        .and_then(|j| Self::find_loop_id_for_body_entry(j, task_id))
                }),
            WorkflowContinuation::Branch {
                branches,
                default,
                next,
                ..
            } => branches
                .values()
                .find_map(|b| Self::find_loop_id_for_body_entry(b, task_id))
                .or_else(|| {
                    default
                        .as_deref()
                        .and_then(|d| Self::find_loop_id_for_body_entry(d, task_id))
                })
                .or_else(|| {
                    next.as_deref()
                        .and_then(|n| Self::find_loop_id_for_body_entry(n, task_id))
                }),
            WorkflowContinuation::ChildWorkflow { child, next, .. } => {
                Self::find_loop_id_for_body_entry(child, task_id).or_else(|| {
                    next.as_deref()
                        .and_then(|n| Self::find_loop_id_for_body_entry(n, task_id))
                })
            }
        }
    }

    /// Return the branch node ID string if `task_id` matches a `Branch` node directly.
    pub(super) fn find_branch_node_id<'a>(
        continuation: &'a WorkflowContinuation,
        task_id: &glirulus_core::TaskId,
    ) -> Option<&'a str> {
        match Self::find_continuation(continuation, task_id) {
            Some(WorkflowContinuation::Branch { id, .. }) => Some(id.as_str()),
            _ => None,
        }
    }

    /// A persisted signal/delay advancement names its next node by ID. If that
    /// head is another control node, park it under the normal dispatch claim;
    /// it has no task body and must never reach the external task executor.
    pub(super) fn park_dispatched_control(
        continuation: &WorkflowContinuation,
        task_id: &glirulus_core::TaskId,
        snapshot: &mut WorkflowSnapshot,
    ) -> Result<bool, crate::error::RuntimeError> {
        match Self::find_continuation(continuation, task_id) {
            Some(
                head @ (WorkflowContinuation::AwaitSignal { .. }
                | WorkflowContinuation::Delay { .. }),
            ) => {
                Self::set_position_at(head, snapshot)?;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    /// Locate a dispatchable task/control head without choosing a Branch arm.
    pub(super) fn find_continuation<'a>(
        continuation: &'a WorkflowContinuation,
        task_id: &glirulus_core::TaskId,
    ) -> Option<&'a WorkflowContinuation> {
        match continuation {
            WorkflowContinuation::Task { id, next, .. }
            | WorkflowContinuation::Delay { id, next, .. }
            | WorkflowContinuation::AwaitSignal { id, next, .. } => {
                if glirulus_core::TaskId::from(id.as_str()) == *task_id {
                    Some(continuation)
                } else {
                    next.as_deref()
                        .and_then(|next| Self::find_continuation(next, task_id))
                }
            }
            WorkflowContinuation::Fork { branches, join, .. } => branches
                .iter()
                .find_map(|branch| Self::find_continuation(branch, task_id))
                .or_else(|| {
                    join.as_deref()
                        .and_then(|next| Self::find_continuation(next, task_id))
                }),
            WorkflowContinuation::Branch {
                id,
                branches,
                default,
                next,
                ..
            } => {
                if glirulus_core::TaskId::from(id.as_str()) == *task_id {
                    return Some(continuation);
                }
                branches
                    .values()
                    .find_map(|branch| Self::find_continuation(branch, task_id))
                    .or_else(|| {
                        default
                            .as_deref()
                            .and_then(|branch| Self::find_continuation(branch, task_id))
                    })
                    .or_else(|| {
                        next.as_deref()
                            .and_then(|next| Self::find_continuation(next, task_id))
                    })
            }
            WorkflowContinuation::Loop { body, next, .. } => Self::find_continuation(body, task_id)
                .or_else(|| {
                    next.as_deref()
                        .and_then(|next| Self::find_continuation(next, task_id))
                }),
            WorkflowContinuation::ChildWorkflow { child, next, .. } => {
                Self::find_continuation(child, task_id).or_else(|| {
                    next.as_deref()
                        .and_then(|next| Self::find_continuation(next, task_id))
                })
            }
        }
    }

    /// Tree-walk predicate used to select the containing execution subtree.
    fn find_task_id_in_continuation(
        continuation: &WorkflowContinuation,
        task_id: &glirulus_core::TaskId,
    ) -> bool {
        Self::find_continuation(continuation, task_id).is_some()
    }

    /// Execute a task or typed `Branch` key function by ID from the workflow continuation.
    #[allow(clippy::manual_async_fn, clippy::too_many_lines)]
    pub(super) fn execute_task_by_id<'a>(
        continuation: &'a WorkflowContinuation,
        task_id: &'a str,
        input: Bytes,
    ) -> impl std::future::Future<Output = Result<Bytes, crate::error::RuntimeError>> + Send + 'a
    {
        async move {
            let task_id_hash = glirulus_core::TaskId::from(task_id);
            let task_id = &task_id_hash;
            let mut current = continuation;

            loop {
                match current {
                    WorkflowContinuation::Task { id, func, next, .. } => {
                        if glirulus_core::TaskId::from(id.as_str()) == *task_id {
                            let func = func
                                .as_ref()
                                .ok_or_else(|| WorkflowError::TaskNotImplemented(id.clone()))?;
                            return Ok(func.run(input).await?);
                        } else if let Some(next_cont) = next {
                            current = next_cont;
                        } else {
                            return Err(WorkflowError::TaskNotFound(task_id.to_string()).into());
                        }
                    }
                    WorkflowContinuation::Delay { next, .. }
                    | WorkflowContinuation::AwaitSignal { next, .. } => {
                        if let Some(next_cont) = next {
                            current = next_cont;
                        } else {
                            return Err(WorkflowError::TaskNotFound(task_id.to_string()).into());
                        }
                    }
                    WorkflowContinuation::Fork { branches, join, .. } => {
                        let mut found_in_branch = false;
                        for branch in branches {
                            if Self::find_task_id_in_continuation(branch, task_id) {
                                current = branch;
                                found_in_branch = true;
                                break;
                            }
                        }
                        if found_in_branch {
                            continue;
                        }
                        if let Some(join_cont) = join {
                            current = join_cont;
                        } else {
                            return Err(WorkflowError::TaskNotFound(task_id.to_string()).into());
                        }
                    }
                    WorkflowContinuation::Branch {
                        id,
                        key_fn,
                        branches,
                        default,
                        next,
                    } => {
                        if glirulus_core::TaskId::from(id.as_str()) == *task_id {
                            let key_fn = key_fn.as_ref().ok_or_else(|| {
                                WorkflowError::TaskNotImplemented(
                                    glirulus_core::workflow::key_fn_id(id),
                                )
                            })?;
                            return Ok(key_fn.run(input).await?);
                        }
                        let mut found = false;
                        for branch_cont in branches.values() {
                            if Self::find_task_id_in_continuation(branch_cont, task_id) {
                                current = branch_cont;
                                found = true;
                                break;
                            }
                        }
                        if found {
                            continue;
                        }
                        if let Some(def) = default
                            && Self::find_task_id_in_continuation(def, task_id)
                        {
                            current = def;
                            continue;
                        }
                        if let Some(next_cont) = next {
                            current = next_cont;
                        } else {
                            return Err(WorkflowError::TaskNotFound(task_id.to_string()).into());
                        }
                    }
                    WorkflowContinuation::Loop { body, next, .. } => {
                        if Self::find_task_id_in_continuation(body, task_id) {
                            current = body;
                            continue;
                        }
                        if let Some(next_cont) = next {
                            current = next_cont;
                        } else {
                            return Err(WorkflowError::TaskNotFound(task_id.to_string()).into());
                        }
                    }
                    WorkflowContinuation::ChildWorkflow { child, next, .. } => {
                        if Self::find_task_id_in_continuation(child, task_id) {
                            current = child;
                            continue;
                        }
                        if let Some(next_cont) = next {
                            current = next_cont;
                        } else {
                            return Err(WorkflowError::TaskNotFound(task_id.to_string()).into());
                        }
                    }
                }
            }
        }
    }

    /// Set the snapshot's execution position to reflect "execution is now at
    /// the head of `cont`", preserving pre-fork input when entering a `Fork`.
    fn set_position_at(
        cont: &WorkflowContinuation,
        snapshot: &mut WorkflowSnapshot,
    ) -> Result<(), crate::error::RuntimeError> {
        use crate::execution::control_flow::{compute_signal_timeout, compute_wake_at};
        match cont {
            WorkflowContinuation::Delay { id, duration, next } => {
                let wake_at = compute_wake_at(duration)?;
                let entered_at = chrono::Utc::now();
                let next_hint = next.as_deref().map(WorkflowContinuation::first_task_hint);
                let next_task_id = next_hint.as_ref().map(|h| h.id);
                snapshot.set_task_hint(next_hint.as_ref().unwrap_or(&TaskHint::default()));
                let delay_id = glirulus_core::TaskId::from(id.as_str());
                snapshot.update_position(ExecutionPosition::AtDelay {
                    delay_id,
                    entered_at,
                    wake_at,
                    next_task_id,
                });
                let passthrough = snapshot.get_last_task_output().unwrap_or_default();
                snapshot.mark_task_completed(delay_id, passthrough);
            }
            WorkflowContinuation::AwaitSignal {
                id,
                signal_name,
                timeout,
                next,
            } => {
                let wake_at = compute_signal_timeout(timeout.as_ref());
                let next_hint = next.as_deref().map(WorkflowContinuation::first_task_hint);
                let next_task_id = next_hint.as_ref().map(|h| h.id);
                snapshot.set_task_hint(next_hint.as_ref().unwrap_or(&TaskHint::default()));
                snapshot.update_position(ExecutionPosition::AtSignal {
                    signal_id: glirulus_core::TaskId::from(id.as_str()),
                    signal_name: signal_name.clone(),
                    wake_at,
                    next_task_id,
                });
            }
            _ => {
                let hint = cont.first_task_hint();
                snapshot.update_position(ExecutionPosition::AtTask { task_id: hint.id });
                snapshot.set_task_hint(&hint);
            }
        }
        Ok(())
    }

    /// Update execution position after a task completes.
    pub(super) fn update_position_after_task(
        &self,
        continuation: &WorkflowContinuation,
        completed_task_id: &glirulus_core::TaskId,
        snapshot: &mut WorkflowSnapshot,
    ) -> Result<(), crate::error::RuntimeError> {
        match continuation {
            WorkflowContinuation::Task { id, next, .. }
            | WorkflowContinuation::Delay { id, next, .. }
            | WorkflowContinuation::AwaitSignal { id, next, .. } => {
                if glirulus_core::TaskId::from(id.as_str()) == *completed_task_id {
                    if let Some(next_cont) = next.as_deref() {
                        Self::set_position_at(next_cont, snapshot)?;
                    }
                } else if let Some(next_cont) = next {
                    self.update_position_after_task(next_cont, completed_task_id, snapshot)?;
                }
            }
            WorkflowContinuation::Fork { branches, join, .. } => {
                for branch in branches {
                    self.update_position_after_task(branch, completed_task_id, snapshot)?;
                }
                if let Some(join_cont) = join {
                    self.update_position_after_task(join_cont, completed_task_id, snapshot)?;
                }

                let still_at_completed = snapshot
                    .current_task_id()
                    .is_some_and(|c| c == *completed_task_id);
                if !still_at_completed {
                    return Ok(());
                }

                for branch in branches {
                    if !self.is_workflow_complete(branch, snapshot) {
                        let first_tid = glirulus_core::TaskId::from(branch.first_task_id());
                        if snapshot.get_task_result(&first_tid).is_none() {
                            Self::set_position_at(branch, snapshot)?;
                            return Ok(());
                        }
                    }
                }

                if let Some(join_cont) = join {
                    Self::set_position_at(join_cont, snapshot)?;
                }
            }
            WorkflowContinuation::Branch {
                id,
                branches,
                default,
                next,
                ..
            } => {
                let branch_id = glirulus_core::TaskId::from(id.as_str());
                if snapshot.get_task_result(&branch_id).is_some()
                    || snapshot.get_task_result(&branch_selection_id(id)).is_some()
                {
                    let Some(chosen) =
                        self.chosen_branch(id, branches, default.as_deref(), snapshot)?
                    else {
                        if let Some(next_cont) = next {
                            if branch_id == *completed_task_id {
                                Self::set_position_at(next_cont, snapshot)?;
                            } else {
                                self.update_position_after_task(
                                    next_cont,
                                    completed_task_id,
                                    snapshot,
                                )?;
                            }
                        }
                        return Ok(());
                    };
                    if branch_id == *completed_task_id {
                        Self::set_position_at(chosen, snapshot)?;
                    } else if Self::find_task_id_in_continuation(chosen, completed_task_id) {
                        self.update_position_after_task(chosen, completed_task_id, snapshot)?;
                        if self.is_workflow_complete(chosen, snapshot)
                            && let Some(next_cont) = next
                        {
                            Self::set_position_at(next_cont, snapshot)?;
                        }
                    } else if let Some(next_cont) = next {
                        self.update_position_after_task(next_cont, completed_task_id, snapshot)?;
                    }
                }
            }
            WorkflowContinuation::Loop { body, next, .. } => {
                self.update_position_after_task(body, completed_task_id, snapshot)?;
                if let Some(next_cont) = next {
                    self.update_position_after_task(next_cont, completed_task_id, snapshot)?;
                }
            }
            WorkflowContinuation::ChildWorkflow { child, next, .. } => {
                self.update_position_after_task(child, completed_task_id, snapshot)?;
                if let Some(next_cont) = next {
                    self.update_position_after_task(next_cont, completed_task_id, snapshot)?;
                }
            }
        }
        Ok(())
    }

    /// Walk the continuation tree bottom-up and resolve completed control-flow
    /// nodes (`Loop`, typed `Branch`, `ChildWorkflow`, and enclosing `Fork`
    /// advancement) under the active fenced claim.
    pub(super) async fn resolve_control_completions(
        &self,
        continuation: &WorkflowContinuation,
        snapshot: &mut WorkflowSnapshot,
        envelope_codec: Option<&dyn EnvelopeCodec>,
        claim: &glirulus_core::task_claim::FencedTaskClaim,
    ) -> Result<(), crate::error::RuntimeError> {
        self.resolve_controls_recursive(continuation, snapshot, envelope_codec, claim)
            .await
    }

    #[allow(clippy::too_many_lines)]
    fn resolve_controls_recursive<'a>(
        &'a self,
        continuation: &'a WorkflowContinuation,
        snapshot: &'a mut WorkflowSnapshot,
        envelope_codec: Option<&'a dyn EnvelopeCodec>,
        claim: &'a glirulus_core::task_claim::FencedTaskClaim,
    ) -> Pin<
        Box<dyn std::future::Future<Output = Result<(), crate::error::RuntimeError>> + Send + 'a>,
    > {
        Box::pin(async move {
            match continuation {
                WorkflowContinuation::Loop {
                    id,
                    body,
                    max_iterations,
                    on_max,
                    next,
                } => {
                    // Resolve inner control nodes inside the loop body first.
                    self.resolve_controls_recursive(body, snapshot, envelope_codec, claim)
                        .await?;

                    let loop_id = glirulus_core::TaskId::from(id.as_str());
                    if snapshot.get_task_result(&loop_id).is_none() {
                        let terminal_id = glirulus_core::TaskId::from(body.terminal_task_id());
                        if let Some(result) = snapshot.get_task_result(&terminal_id) {
                            let output = result.output.clone();
                            match crate::execution::decode_loop_envelope(&output) {
                                Ok((LoopDecision::Done, inner)) => {
                                    snapshot.remove_task_result(&loop_iter_input_id(id));
                                    snapshot.clear_loop_iteration(&loop_id);
                                    snapshot.mark_task_completed(loop_id, inner);
                                    if let Some(next_cont) = next.as_deref() {
                                        Self::set_position_at(next_cont, snapshot)?;
                                    }
                                    self.backend.save_snapshot_fenced(snapshot, claim).await?;
                                }
                                Ok((LoopDecision::Again, again_value)) => {
                                    let current_iter = snapshot.loop_iteration(&loop_id);
                                    let next_iter = current_iter.saturating_add(1);
                                    if next_iter >= *max_iterations {
                                        match on_max {
                                            glirulus_core::workflow::MaxIterationsPolicy::Fail => {
                                                return Err(
                                                    WorkflowError::MaxIterationsExceeded {
                                                        loop_id,
                                                        max_iterations: *max_iterations,
                                                    }
                                                    .into(),
                                                );
                                            }
                                            glirulus_core::workflow::MaxIterationsPolicy::ExitWithLast => {
                                                snapshot.remove_task_result(&loop_iter_input_id(id));
                                                snapshot.clear_loop_iteration(&loop_id);
                                                snapshot.mark_task_completed(loop_id, again_value);
                                                if let Some(next_cont) = next.as_deref() {
                                                    Self::set_position_at(next_cont, snapshot)?;
                                                }
                                                self.backend.save_snapshot_fenced(snapshot, claim).await?;
                                            }
                                        }
                                    } else {
                                        // Clear body task results, persist `again_value`,
                                        // and reset position back to `body.first_task_id()`.
                                        let body_ser = body.to_serializable();
                                        for tid in &body_ser.task_ids() {
                                            snapshot.remove_task_result(
                                                &glirulus_core::TaskId::from(*tid),
                                            );
                                        }
                                        snapshot.mark_task_completed(
                                            loop_iter_input_id(id),
                                            again_value,
                                        );
                                        snapshot.set_loop_iteration(loop_id, next_iter);
                                        Self::set_position_at(body, snapshot)?;
                                        self.backend.save_snapshot_fenced(snapshot, claim).await?;
                                    }
                                }
                                Err(e) => {
                                    return Err(CodecError::DecodeFailed {
                                        task_id: loop_id,
                                        expected_type: "LoopEnvelope",
                                        source: e,
                                    }
                                    .into());
                                }
                            }
                        }
                    }

                    if let Some(next) = next {
                        self.resolve_controls_recursive(next, snapshot, envelope_codec, claim)
                            .await?;
                    }
                }
                WorkflowContinuation::Branch {
                    id,
                    branches,
                    default,
                    next,
                    ..
                } => {
                    let branch_id = glirulus_core::TaskId::from(id.as_str());
                    let sel_id = branch_selection_id(id);

                    if (snapshot.get_task_result(&sel_id).is_some()
                        || snapshot.get_task_result(&branch_id).is_some())
                        && let Ok(Some(chosen)) =
                            self.chosen_branch(id, branches, default.as_deref(), snapshot)
                    {
                        self.resolve_controls_recursive(chosen, snapshot, envelope_codec, claim)
                            .await?;

                        if self.is_workflow_complete(chosen, snapshot) {
                            let pending_typed_key =
                                snapshot.get_task_result_bytes(&branch_id).and_then(|raw| {
                                    decode_typed_branch_checkpoint(&raw).map(|(k, _)| k.to_string())
                                });
                            if let Some(key) = pending_typed_key {
                                let term_id =
                                    glirulus_core::TaskId::from(chosen.terminal_task_id());
                                let arm_output = snapshot
                                    .get_task_result_bytes(&term_id)
                                    .or_else(|| snapshot.get_last_task_output())
                                    .unwrap_or_default();
                                let wrapped = match envelope_codec {
                                    Some(codec) => {
                                        codec.encode_branch_envelope(&key, &arm_output)?
                                    }
                                    None => arm_output,
                                };
                                let sel_marker = encode_typed_branch_checkpoint(&key, &[]);
                                self.backend
                                    .save_task_result_fenced(
                                        &snapshot.instance_id,
                                        &sel_id,
                                        sel_marker.clone(),
                                        claim,
                                    )
                                    .await?;
                                snapshot.mark_task_completed(sel_id, sel_marker);
                                snapshot.mark_task_completed(branch_id, wrapped);
                                if let Some(next_cont) = next.as_deref() {
                                    Self::set_position_at(next_cont, snapshot)?;
                                }
                                self.backend.save_snapshot_fenced(snapshot, claim).await?;
                            } else if let Some(next_cont) = next.as_deref()
                                && snapshot.current_task_id().is_some_and(|cur| {
                                    Self::find_task_id_in_continuation(chosen, &cur)
                                })
                            {
                                Self::set_position_at(next_cont, snapshot)?;
                                self.backend.save_snapshot_fenced(snapshot, claim).await?;
                            }
                        }
                    }

                    if let Some(next) = next {
                        self.resolve_controls_recursive(next, snapshot, envelope_codec, claim)
                            .await?;
                    }
                }
                WorkflowContinuation::ChildWorkflow { id, child, next } => {
                    self.resolve_controls_recursive(child, snapshot, envelope_codec, claim)
                        .await?;

                    let child_id = glirulus_core::TaskId::from(id.as_str());
                    if snapshot.get_task_result(&child_id).is_none()
                        && self.is_workflow_complete(child, snapshot)
                    {
                        let term_id = glirulus_core::TaskId::from(child.terminal_task_id());
                        let child_output = snapshot
                            .get_task_result_bytes(&term_id)
                            .or_else(|| snapshot.get_last_task_output())
                            .unwrap_or_default();
                        snapshot.mark_task_completed(child_id, child_output);
                        if let Some(next_cont) = next.as_deref() {
                            Self::set_position_at(next_cont, snapshot)?;
                        }
                        self.backend.save_snapshot_fenced(snapshot, claim).await?;
                    }

                    if let Some(next) = next {
                        self.resolve_controls_recursive(next, snapshot, envelope_codec, claim)
                            .await?;
                    }
                }
                WorkflowContinuation::Fork { branches, join, .. } => {
                    for branch in branches {
                        self.resolve_controls_recursive(branch, snapshot, envelope_codec, claim)
                            .await?;
                    }

                    // If an inner control node (e.g. Loop/Branch/ChildWorkflow) just
                    // finished a fork branch, advance to the next incomplete branch or join.
                    let cur_in_completed_branch = snapshot.current_task_id().is_some_and(|cur| {
                        branches.iter().any(|b| {
                            Self::find_task_id_in_continuation(b, &cur)
                                && self.is_workflow_complete(b, snapshot)
                        })
                    });
                    if cur_in_completed_branch {
                        let mut advanced = false;
                        for branch in branches {
                            if !self.is_workflow_complete(branch, snapshot) {
                                Self::set_position_at(branch, snapshot)?;
                                advanced = true;
                                break;
                            }
                        }
                        if !advanced && let Some(join_cont) = join.as_deref() {
                            Self::set_position_at(join_cont, snapshot)?;
                            advanced = true;
                        }
                        if advanced {
                            self.backend.save_snapshot_fenced(snapshot, claim).await?;
                        }
                    }

                    if let Some(join) = join {
                        self.resolve_controls_recursive(join, snapshot, envelope_codec, claim)
                            .await?;
                    }
                }
                WorkflowContinuation::Task { next, .. }
                | WorkflowContinuation::Delay { next, .. }
                | WorkflowContinuation::AwaitSignal { next, .. } => {
                    if let Some(next) = next {
                        self.resolve_controls_recursive(next, snapshot, envelope_codec, claim)
                            .await?;
                    }
                }
            }
            Ok(())
        })
    }

    /// Resolve the chosen child arm of a `Branch` node via [`Self::branch_selector`].
    ///
    /// Reads the dedicated `branch_selection_id(id)` checkpoint first (for typed
    /// branches whose primary `branch_id` result is overwritten with a `BranchEnvelope`),
    /// falling back to `branch_id` (for external executors).
    fn chosen_branch<'a>(
        &self,
        id: &str,
        branches: &'a std::collections::HashMap<String, Box<WorkflowContinuation>>,
        default: Option<&'a WorkflowContinuation>,
        snapshot: &WorkflowSnapshot,
    ) -> Result<Option<&'a WorkflowContinuation>, crate::error::RuntimeError> {
        let payload = snapshot
            .get_task_result_bytes(&branch_selection_id(id))
            .or_else(|| snapshot.get_task_result_bytes(&glirulus_core::TaskId::from(id)))
            .ok_or_else(|| {
                WorkflowError::ResumeError("branch selector checkpoint unavailable".into())
            })?;

        match self.branch_selector.select(id, &payload)? {
            BranchSelection::Empty(key) => {
                if branches.contains_key(&key) || default.is_some() {
                    return Err(WorkflowError::ResumeError(
                        "empty branch conflicts with a declared child".into(),
                    )
                    .into());
                }
                Ok(None)
            }
            BranchSelection::Key(key) => branches
                .get(&key)
                .map(Box::as_ref)
                .or(default)
                .map(Some)
                .ok_or_else(|| {
                    WorkflowError::ResumeError("branch routing key is undeclared".into()).into()
                }),
        }
    }

    /// Check if the workflow is complete based on the snapshot.
    pub(super) fn is_workflow_complete(
        &self,
        continuation: &WorkflowContinuation,
        snapshot: &WorkflowSnapshot,
    ) -> bool {
        match continuation {
            WorkflowContinuation::Task { id, next, .. } => {
                if snapshot
                    .get_task_result(&glirulus_core::TaskId::from(id))
                    .is_none()
                {
                    return false;
                }
                next.as_ref()
                    .is_none_or(|n| self.is_workflow_complete(n, snapshot))
            }
            WorkflowContinuation::Delay { id, next, .. }
            | WorkflowContinuation::AwaitSignal { id, next, .. } => {
                if snapshot
                    .get_task_result(&glirulus_core::TaskId::from(id))
                    .is_none()
                {
                    return false;
                }
                next.as_ref()
                    .is_none_or(|n| self.is_workflow_complete(n, snapshot))
            }
            WorkflowContinuation::Fork { branches, join, .. } => {
                for branch in branches {
                    if !self.is_workflow_complete(branch, snapshot) {
                        return false;
                    }
                }
                join.as_ref()
                    .is_none_or(|j| self.is_workflow_complete(j, snapshot))
            }
            WorkflowContinuation::Branch {
                id,
                branches,
                default,
                next,
                ..
            } => self
                .chosen_branch(id, branches, default.as_deref(), snapshot)
                .is_ok_and(|chosen| {
                    chosen.is_none_or(|c| self.is_workflow_complete(c, snapshot))
                        && next
                            .as_ref()
                            .is_none_or(|n| self.is_workflow_complete(n, snapshot))
                }),
            WorkflowContinuation::Loop { id, next, .. } => {
                if snapshot
                    .get_task_result(&glirulus_core::TaskId::from(id))
                    .is_none()
                {
                    return false;
                }
                next.as_ref()
                    .is_none_or(|n| self.is_workflow_complete(n, snapshot))
            }
            WorkflowContinuation::ChildWorkflow { id, next, .. } => {
                if snapshot
                    .get_task_result(&glirulus_core::TaskId::from(id))
                    .is_none()
                {
                    return false;
                }
                next.as_ref()
                    .is_none_or(|n| self.is_workflow_complete(n, snapshot))
            }
        }
    }
}
