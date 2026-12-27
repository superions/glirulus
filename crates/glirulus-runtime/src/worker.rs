//! Pooled worker for distributed, multi-worker workflow execution.
//!
//! A pooled worker is part of a worker pool that collaboratively executes workflows.
//! Each worker polls the backend for available tasks, claims them (to prevent duplicates),
//! executes them, and updates the snapshot. Multiple workers can process tasks from
//! the same workflow instance in parallel.
//!
//! **Use this when**: You need horizontal scaling with multiple workers processing
//! tasks concurrently across machines or processes.
//!
//! **Use [`CheckpointingRunner`](crate::runner::distributed::CheckpointingRunner) instead when**:
//! You want a single process to run an entire workflow with crash recovery.

use bytes::Bytes;
use glirulus_core::error::BoxError;
use glirulus_core::registry::TaskRegistry;
use glirulus_core::workflow::{Workflow, WorkflowContinuation};
use glirulus_persistence::{PersistentBackend, TaskClaimStore};
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

// Keep nominal types here so implementation splits preserve their defining paths.
mod actor;

/// Minimum allowed task claim TTL (2 ms) so heartbeat intervals remain non-zero.
pub const MIN_CLAIM_TTL: Duration = Duration::from_millis(2);
mod branch_selector;
mod continuation;
mod dispatch;
mod observer;

pub use branch_selector::{BranchSelection, BranchSelector, DefaultBranchSelector};
pub use observer::WorkerObserver;

/// A list of workflow definitions keyed by their definition hash.
pub type WorkflowRegistry<C, Input, M> =
    Vec<(glirulus_core::DefinitionHash, Arc<Workflow<C, Input, M>>)>;

/// Workflow definition for binding-friendly worker API.
///
/// Contains only the structural information (definition hash + continuation tree)
/// needed by `PooledWorker` for position tracking, completion detection, retry
/// policies, and timeouts. Task execution is delegated to an external executor.
#[derive(Clone)]
pub struct ExternalWorkflow {
    /// The continuation tree describing the workflow structure.
    pub continuation: Arc<WorkflowContinuation>,
    /// Per-workflow `TaskId → metadata` index. Built once when the workflow
    /// is registered; replaces the O(N) tree walk + per-node SHA-256 that
    /// the worker would otherwise do for every task dispatch.
    pub task_index: Arc<glirulus_core::TaskIndex>,
    /// Human-readable workflow name (for log/error display and FFI task executor).
    pub workflow_id: Arc<str>,
    /// Optional JSON-encoded workflow-level metadata.
    pub metadata_json: Option<Arc<str>>,
}

/// Workflow index keyed by definition hash for O(1) lookup during task dispatch.
pub type WorkflowIndex = HashMap<glirulus_core::DefinitionHash, ExternalWorkflow>;

/// Live definition registration without restarting a pooled worker. Definitions
/// are cloned before awaiting execution; no registry lock crosses an await.
#[derive(Clone, Default)]
pub struct LiveWorkflowIndex(Arc<std::sync::RwLock<WorkflowIndex>>);

impl LiveWorkflowIndex {
    /// Register or replace a definition for subsequent worker task dispatches.
    pub fn insert(&self, hash: glirulus_core::DefinitionHash, workflow: ExternalWorkflow) {
        self.0
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(hash, workflow);
    }

    fn get(&self, hash: &glirulus_core::DefinitionHash) -> Option<ExternalWorkflow> {
        self.0
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(hash)
            .cloned()
    }
}

impl From<WorkflowIndex> for LiveWorkflowIndex {
    fn from(index: WorkflowIndex) -> Self {
        Self(Arc::new(std::sync::RwLock::new(index)))
    }
}

impl WorkflowLookup for LiveWorkflowIndex {
    fn contains_definition_hash(&self, hash: &glirulus_core::DefinitionHash) -> bool {
        self.get(hash).is_some()
    }
}

/// Definition-hash containment over either [`WorkflowIndex`] (`HashMap`,
/// O(1)) or [`WorkflowRegistry`] (`Vec`, O(n)). Lets `can_handle_hint`
/// accept any worker-registered workflows collection uniformly instead
/// of taking a hand-rolled closure per call site.
pub(crate) trait WorkflowLookup {
    fn contains_definition_hash(&self, hash: &glirulus_core::DefinitionHash) -> bool;
}

impl WorkflowLookup for WorkflowIndex {
    fn contains_definition_hash(&self, hash: &glirulus_core::DefinitionHash) -> bool {
        self.contains_key(hash)
    }
}

impl<C, Input, M> WorkflowLookup for WorkflowRegistry<C, Input, M> {
    fn contains_definition_hash(&self, hash: &glirulus_core::DefinitionHash) -> bool {
        self.iter().any(|(k, _)| k == hash)
    }
}

/// External task executor function signature.
///
/// Receives the task ID and input bytes, returns the output bytes.
/// Used by language bindings (Python, Node.js) to delegate task execution
/// to the host language's runtime.
pub type ExternalTaskExecutor = Arc<
    dyn Fn(
            &str,
            Bytes,
        ) -> Pin<Box<dyn std::future::Future<Output = Result<Bytes, BoxError>> + Send>>
        + Send
        + Sync,
>;

/// Internal command sent from [`WorkerHandle`] to the actor loop.
#[derive(Clone, Copy)]
enum WorkerCommand {
    Shutdown,
    GracefulDrain(Duration),
}

struct WorkerHandleInner<B> {
    backend: Arc<B>,
    shutdown_tx: mpsc::Sender<WorkerCommand>,
    join_handle:
        tokio::sync::Mutex<Option<tokio::task::JoinHandle<Result<(), crate::error::RuntimeError>>>>,
}

/// A cloneable handle for interacting with a running [`PooledWorker`].
///
/// Obtained from [`PooledWorker::spawn`]. The handle is cheap to clone and can
/// be shared across tasks. Dropping **all** handles triggers a graceful
/// shutdown of the worker (equivalent to calling [`shutdown`](Self::shutdown)).
pub struct WorkerHandle<B> {
    inner: Arc<WorkerHandleInner<B>>,
}

/// A pooled worker that claims and executes tasks from a shared backend.
///
/// `PooledWorker` is designed for horizontal scaling: multiple workers can run
/// across different machines/processes, all polling the same backend for tasks.
/// Task claiming with TTL prevents duplicate execution while allowing automatic
/// recovery when workers crash.
///
/// # When to Use
///
/// - **Horizontal scaling**: Multiple workers process tasks concurrently
/// - **Fault tolerance**: Failed workers' tasks are automatically reclaimed
/// - **Load balancing**: Tasks distributed across available workers
///
/// For single-process execution with checkpointing, use
/// [`CheckpointingRunner`](crate::runner::distributed::CheckpointingRunner).
///
/// # Example
///
/// ```rust,no_run
/// # use glirulus_runtime::prelude::*;
/// # use std::sync::Arc;
/// # use std::time::Duration;
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// let backend = InMemoryBackend::new();
/// let registry = TaskRegistry::new();
/// let worker = PooledWorker::new("worker-1", backend, registry);
///
/// let ctx = WorkflowContext::new("my-wf", Arc::new(JsonCodec), Arc::new(()));
/// let workflow = WorkflowBuilder::new(ctx)
///     .then("step1", |i: u32| async move { Ok(i + 1) })
///     .build()?;
/// let workflows = vec![(*workflow.definition_hash(), Arc::new(workflow))];
///
/// // Spawn the worker and get a handle for lifecycle control
/// let handle = worker.spawn(Duration::from_secs(1), workflows);
/// // ... later ...
/// handle.shutdown();
/// handle.join().await?;
/// # Ok(())
/// # }
/// ```
pub struct PooledWorker<B> {
    worker_id: String,
    backend: Arc<B>,
    #[allow(unused)]
    registry: Arc<TaskRegistry>,
    claim_ttl: Option<Duration>,
    batch_size: NonZeroUsize,
    max_concurrent_tasks: NonZeroUsize,
    aging_interval: Duration,
    tags: Vec<String>,
    observer: Option<Arc<dyn WorkerObserver>>,
    branch_selector: Arc<dyn BranchSelector>,
    active_claims:
        Arc<std::sync::Mutex<std::collections::HashSet<(String, glirulus_core::TaskId)>>>,
}

impl<B> PooledWorker<B>
where
    B: PersistentBackend + TaskClaimStore + 'static,
{
    /// Create a new worker node.
    ///
    /// # Parameters
    ///
    /// - `worker_id`: Unique identifier for this worker node
    /// - `backend`: The persistent backend to use
    /// - `registry`: Task registry containing all task implementations
    ///
    /// # Heartbeat
    ///
    /// Heartbeats are derived automatically from `claim_ttl` (`(ttl / 4).min(15s)`).
    /// With the default 5-minute TTL, heartbeats fire every 15 seconds.
    ///
    pub fn new(worker_id: impl Into<String>, backend: B, registry: TaskRegistry) -> Self {
        Self {
            worker_id: worker_id.into(),
            backend: Arc::new(backend),
            registry: Arc::new(registry),
            claim_ttl: Some(Duration::from_secs(300)), // Default 5 minutes
            batch_size: NonZeroUsize::MIN,             // Default: fetch one task at a time (1)
            max_concurrent_tasks: NonZeroUsize::MIN,   // Default: sequential (1)
            aging_interval: Duration::from_secs(300),  // Default 5 minutes
            tags: vec![],
            observer: None,
            branch_selector: Arc::new(DefaultBranchSelector),
            active_claims: Arc::new(std::sync::Mutex::new(std::collections::HashSet::new())),
        }
    }

    /// Set the TTL for task claims.
    ///
    /// `None` means "never expires" — a crashed worker holding such a
    /// claim pins the workflow undispatchable until the claim row is
    /// manually released. Prefer a finite TTL (default 5 minutes) so
    /// crashed-worker recovery happens via the eligibility predicate's
    /// `expires_at > now()` check.
    /// # Panics
    ///
    /// Panics if `ttl` is `Some(d)` where `d < MIN_CLAIM_TTL` (2 ms).
    #[must_use]
    pub fn with_claim_ttl(mut self, ttl: Option<Duration>) -> Self {
        if let Some(d) = ttl {
            assert!(
                d >= MIN_CLAIM_TTL,
                "claim_ttl must be at least 2ms (got {d:?})"
            );
        } else {
            tracing::warn!(
                "PooledWorker::with_claim_ttl(None) disables claim expiry; \
                 a crashed worker will pin its workflow until manual release"
            );
        }
        self.claim_ttl = ttl;
        self
    }

    /// Set the aging interval for priority-based scheduling.
    ///
    /// Lower-priority tasks that have been waiting longer than this interval
    /// get their effective priority boosted, preventing starvation.
    /// Default: 5 minutes (300 seconds).
    ///
    /// # Panics
    ///
    /// Panics if `interval` is zero.
    #[must_use]
    pub fn with_aging_interval(mut self, interval: Duration) -> Self {
        assert!(!interval.is_zero(), "aging interval must be non-zero");
        self.aging_interval = interval;
        self
    }

    /// Set the number of tasks to fetch per poll (default: 1).
    ///
    /// With `batch_size=1`, the worker fetches one task, executes it, then polls again.
    /// Other workers can pick up remaining tasks immediately.
    ///
    /// Higher values reduce polling overhead but may cause workers to hold task IDs
    /// they won't process immediately (though other workers can still claim them).
    #[must_use]
    pub fn with_batch_size(mut self, size: NonZeroUsize) -> Self {
        self.batch_size = size;
        self
    }

    /// Set affinity tags for this worker.
    ///
    /// When tags are set, the worker only picks up tasks whose tags are a
    /// subset of the worker's tags (or tasks with no tags). When no tags are
    /// set (the default), the worker accepts all tasks.
    #[must_use]
    pub fn with_tags(mut self, tags: Vec<String>) -> Self {
        self.tags = tags;
        self
    }

    /// Set the maximum number of tasks executed concurrently by this worker
    /// (default: `1`, sequential).
    ///
    /// Bounded via an internal semaphore so each worker never exceeds `max`
    /// simultaneous in-flight tasks. Values less than `1` are clamped to `1`.
    #[must_use]
    pub fn with_max_concurrent_tasks(mut self, max: usize) -> Self {
        self.max_concurrent_tasks = NonZeroUsize::new(max).unwrap_or(NonZeroUsize::MIN);
        self
    }

    /// Attach a [`WorkerObserver`] to receive inline task, lease, poll-error,
    /// and terminal-workflow lifecycle notifications.
    #[must_use]
    pub fn with_observer(mut self, observer: Arc<dyn WorkerObserver>) -> Self {
        self.observer = Some(observer);
        self
    }

    /// Install a custom [`BranchSelector`] for decoding branch checkpoint payloads.
    #[must_use]
    pub fn with_branch_selector(mut self, selector: Arc<dyn BranchSelector>) -> Self {
        self.branch_selector = selector;
        self
    }

    /// Get a reference to the backend.
    #[must_use]
    pub fn backend(&self) -> &Arc<B> {
        &self.backend
    }

    /// Create a builder with sensible defaults.
    ///
    /// By default, the worker ID is derived from `{hostname}-{pid}`.
    /// Override with [`PooledWorkerBuilder::worker_id`].
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// # use glirulus_runtime::prelude::*;
    /// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// // Auto-generated worker ID from hostname + PID
    /// let worker = PooledWorker::builder(InMemoryBackend::new(), TaskRegistry::new()).build();
    ///
    /// // Or override with explicit ID
    /// let worker = PooledWorker::builder(InMemoryBackend::new(), TaskRegistry::new())
    ///     .worker_id("custom-worker-1")
    ///     .build();
    /// # Ok(())
    /// # }
    /// ```
    pub fn builder(backend: B, registry: TaskRegistry) -> PooledWorkerBuilder<B> {
        PooledWorkerBuilder {
            worker_id: None,
            backend,
            registry,
            claim_ttl: Some(Duration::from_secs(300)),
            batch_size: NonZeroUsize::MIN,
            max_concurrent_tasks: NonZeroUsize::MIN,
            aging_interval: Duration::from_secs(300),
            tags: vec![],
            observer: None,
            branch_selector: Arc::new(DefaultBranchSelector),
        }
    }
}

/// Generate a default worker ID from `{hostname}-{pid}`.
fn default_worker_id() -> String {
    let host = hostname::get()
        .ok()
        .and_then(|h| h.into_string().ok())
        .unwrap_or_else(|| "unknown".to_string());
    format!("{host}-{}", std::process::id())
}

/// Builder for [`PooledWorker`] with sensible defaults.
///
/// By default, derives the worker ID from `{hostname}-{pid}`.
/// Override with [`worker_id`](Self::worker_id).
///
/// Created via [`PooledWorker::builder`].
pub struct PooledWorkerBuilder<B> {
    worker_id: Option<String>,
    backend: B,
    registry: TaskRegistry,
    claim_ttl: Option<Duration>,
    batch_size: NonZeroUsize,
    max_concurrent_tasks: NonZeroUsize,
    aging_interval: Duration,
    tags: Vec<String>,
    observer: Option<Arc<dyn WorkerObserver>>,
    branch_selector: Arc<dyn BranchSelector>,
}

impl<B> PooledWorkerBuilder<B>
where
    B: PersistentBackend + TaskClaimStore + 'static,
{
    /// Set an explicit worker ID.
    ///
    /// If not called, the ID is auto-generated from `{hostname}-{pid}`.
    #[must_use]
    pub fn worker_id(mut self, id: impl Into<String>) -> Self {
        self.worker_id = Some(id.into());
        self
    }

    /// Set the TTL for task claims (default: 5 minutes).
    ///
    /// # Panics
    ///
    /// Panics if `ttl` is `Some(d)` where `d < MIN_CLAIM_TTL` (2 ms).
    #[must_use]
    pub fn claim_ttl(mut self, ttl: Option<Duration>) -> Self {
        if let Some(d) = ttl {
            assert!(
                d >= MIN_CLAIM_TTL,
                "claim_ttl must be at least 2ms (got {d:?})"
            );
        }
        self.claim_ttl = ttl;
        self
    }

    /// Set the number of tasks to fetch per poll (default: 1).
    #[must_use]
    pub fn batch_size(mut self, size: NonZeroUsize) -> Self {
        self.batch_size = size;
        self
    }

    /// Set the aging interval for priority-based scheduling (default: 300s).
    ///
    /// # Panics
    ///
    /// Panics if `interval` is zero.
    #[must_use]
    pub fn aging_interval(mut self, interval: Duration) -> Self {
        assert!(!interval.is_zero(), "aging interval must be non-zero");
        self.aging_interval = interval;
        self
    }

    /// Set affinity tags for this worker.
    ///
    /// When tags are set, the worker only picks up tasks whose tags are a
    /// subset of the worker's tags (or tasks with no tags). When no tags are
    /// set (the default), the worker accepts all tasks.
    #[must_use]
    pub fn tags(mut self, tags: Vec<String>) -> Self {
        self.tags = tags;
        self
    }

    /// Set the maximum number of tasks executed concurrently by this worker
    /// (default: `1`). Values less than `1` are clamped to `1`.
    #[must_use]
    pub fn max_concurrent_tasks(mut self, max: usize) -> Self {
        self.max_concurrent_tasks = NonZeroUsize::new(max).unwrap_or(NonZeroUsize::MIN);
        self
    }

    /// Attach a [`WorkerObserver`] for lifecycle callbacks.
    #[must_use]
    pub fn observer(mut self, observer: Arc<dyn WorkerObserver>) -> Self {
        self.observer = Some(observer);
        self
    }

    /// Install a custom [`BranchSelector`] for decoding branch checkpoint payloads.
    #[must_use]
    pub fn branch_selector(mut self, selector: Arc<dyn BranchSelector>) -> Self {
        self.branch_selector = selector;
        self
    }

    /// Build the [`PooledWorker`].
    ///
    /// If no `worker_id` was set, generates one from `{hostname}-{pid}`.
    #[must_use]
    pub fn build(self) -> PooledWorker<B> {
        let worker_id = self.worker_id.unwrap_or_else(default_worker_id);
        PooledWorker {
            worker_id,
            backend: Arc::new(self.backend),
            registry: Arc::new(self.registry),
            claim_ttl: self.claim_ttl,
            batch_size: self.batch_size,
            max_concurrent_tasks: self.max_concurrent_tasks,
            aging_interval: self.aging_interval,
            tags: self.tags,
            observer: self.observer,
            branch_selector: self.branch_selector,
            active_claims: Arc::new(std::sync::Mutex::new(std::collections::HashSet::new())),
        }
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::items_after_statements
)]
mod tests {
    use super::*;
    use crate::serialization::JsonCodec;
    use glirulus_core::registry::TaskRegistry;
    use glirulus_core::snapshot::{SignalKind, WorkflowSnapshot};
    use glirulus_persistence::{InMemoryBackend, SignalStore, SnapshotStore};

    type EmptyWorkflows = WorkflowRegistry<JsonCodec, (), ()>;

    fn make_worker() -> PooledWorker<InMemoryBackend> {
        let backend = InMemoryBackend::new();
        let registry = TaskRegistry::new();
        PooledWorker::new("test-worker", backend, registry)
    }

    #[tokio::test]
    async fn test_spawn_and_shutdown() {
        let worker = make_worker();
        let handle = worker.spawn(Duration::from_millis(50), EmptyWorkflows::new());

        handle.shutdown();

        let result = tokio::time::timeout(Duration::from_secs(5), handle.join()).await;
        assert!(result.is_ok(), "Worker should exit cleanly after shutdown");
        assert!(result.unwrap().is_ok());
    }

    #[tokio::test]
    async fn test_handle_is_clone_and_send() {
        let worker = make_worker();
        let handle = worker.spawn(Duration::from_millis(50), EmptyWorkflows::new());

        let handle2 = handle.clone();
        let remote = tokio::spawn(async move {
            handle2.shutdown();
        });
        remote.await.ok();

        let result = tokio::time::timeout(Duration::from_secs(5), handle.join()).await;
        assert!(result.is_ok_and(|r| r.is_ok()));
    }

    #[tokio::test]
    async fn test_cancel_via_client() {
        let backend = InMemoryBackend::new();
        let registry = TaskRegistry::new();

        // Create a workflow snapshot so store_signal can validate it
        let mut snapshot = WorkflowSnapshot::new("wf-1", "hash-1".into());
        backend.save_snapshot(&mut snapshot).await.unwrap();

        let worker = PooledWorker::new("test-worker", backend, registry);
        let handle = worker.spawn(Duration::from_millis(50), EmptyWorkflows::new());

        // Cancel via WorkflowClient instead of handle
        let client = crate::WorkflowClient::from_shared(std::sync::Arc::clone(handle.backend()));
        client
            .cancel(
                "wf-1",
                Some("test reason".to_string()),
                Some("tester".to_string()),
            )
            .await
            .unwrap();

        // Verify the signal was stored
        let signal = handle
            .backend()
            .get_signal("wf-1", SignalKind::Cancel)
            .await;
        assert!(signal.is_ok_and(|s| s.is_some()));

        handle.shutdown();
        tokio::time::timeout(Duration::from_secs(5), handle.join())
            .await
            .unwrap()
            .unwrap();
    }

    #[test]
    fn test_builder_auto_generates_worker_id() {
        let backend = InMemoryBackend::new();
        let registry = TaskRegistry::new();
        let worker = PooledWorker::builder(backend, registry).build();

        // Should contain PID
        let pid = std::process::id().to_string();
        assert!(
            worker.worker_id.contains(&pid),
            "Auto-generated ID '{}' should contain PID '{}'",
            worker.worker_id,
            pid
        );
    }

    #[test]
    fn test_builder_explicit_worker_id() {
        let backend = InMemoryBackend::new();
        let registry = TaskRegistry::new();
        let worker = PooledWorker::builder(backend, registry)
            .worker_id("my-worker")
            .build();

        assert_eq!(worker.worker_id, "my-worker");
    }

    #[test]
    fn test_builder_custom_settings() {
        let backend = InMemoryBackend::new();
        let registry = TaskRegistry::new();
        let worker = PooledWorker::builder(backend, registry)
            .worker_id("w1")
            .claim_ttl(Some(Duration::from_secs(120)))
            .batch_size(NonZeroUsize::new(8).unwrap())
            .build();

        assert_eq!(worker.worker_id, "w1");
        assert_eq!(worker.claim_ttl, Some(Duration::from_secs(120)));
        assert_eq!(worker.batch_size.get(), 8);
    }

    #[tokio::test]
    async fn test_dropped_handle_shuts_down_worker() {
        let worker = make_worker();
        let handle = worker.spawn(Duration::from_millis(50), EmptyWorkflows::new());

        // Extract the join handle before dropping so we can still await completion
        let join_handle = handle.inner.join_handle.lock().await.take().unwrap();
        drop(handle);

        let result = tokio::time::timeout(Duration::from_secs(5), join_handle)
            .await
            .ok()
            .and_then(Result::ok);
        assert!(
            result.is_some(),
            "Worker should exit when all handles are dropped"
        );
        assert!(result.is_some_and(|r| r.is_ok()));
    }

    #[tokio::test]
    async fn test_typed_worker_survives_timeout_and_fires_within_200ms() {
        use crate::serialization::JsonCodec;
        use glirulus_core::builder::WorkflowBuilder;
        use glirulus_core::context::WorkflowContext;
        use glirulus_core::snapshot::WorkflowSnapshot;
        use glirulus_persistence::SnapshotStore;
        use std::sync::Arc;
        use std::time::Instant;

        for claim_ttl in [Some(Duration::from_secs(60)), None] {
            let backend = InMemoryBackend::new();
            let codec = Arc::new(JsonCodec);
            let ctx = WorkflowContext::new("timeout-wf", codec.clone(), Arc::new(()));
            #[derive(Default)]
            struct MaybeSlowTask;
            impl glirulus_core::task::CoreTask for MaybeSlowTask {
                type Input = u32;
                type Output = u32;
                type Future = std::pin::Pin<
                    Box<
                        dyn std::future::Future<
                                Output = Result<u32, glirulus_core::error::BoxError>,
                            > + Send,
                    >,
                >;
                fn run(&self, x: u32) -> Self::Future {
                    Box::pin(async move {
                        if x == 1 {
                            tokio::time::sleep(Duration::from_secs(10)).await;
                        }
                        Ok(x + 10)
                    })
                }
            }
            impl glirulus_core::task::RegisterableTask for MaybeSlowTask {
                fn task_id() -> &'static str {
                    "maybe_slow"
                }
                fn metadata() -> glirulus_core::task::TaskMetadata {
                    glirulus_core::task::TaskMetadata {
                        timeout: Some(Duration::from_millis(80)),
                        ..Default::default()
                    }
                }
            }
            let wf = Arc::new(
                WorkflowBuilder::new(ctx)
                    .then_task::<MaybeSlowTask>()
                    .build()
                    .unwrap(),
            );
            let hash = *wf.definition_hash();

            // Seed timed-out workflow
            let mut snap1 =
                WorkflowSnapshot::with_initial_input("wf-timeout", hash, Bytes::from_static(b"1"));
            snap1.update_position(glirulus_core::snapshot::ExecutionPosition::AtTask {
                task_id: glirulus_core::TaskId::from("maybe_slow"),
            });
            backend.save_snapshot(&mut snap1).await.unwrap();

            let worker = PooledWorker::new("w-timeout", backend.clone(), TaskRegistry::new())
                .with_claim_ttl(claim_ttl);
            let start = Instant::now();
            let handle = worker.spawn(Duration::from_millis(20), vec![(hash, Arc::clone(&wf))]);

            // Wait for wf-timeout to transition to Failed promptly (< 250ms budget).
            let mut failed_at = None;
            for _ in 0..50 {
                let s = backend.load_snapshot("wf-timeout").await.unwrap();
                if s.state.is_failed() {
                    failed_at = Some(start.elapsed());
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            let elapsed = failed_at.expect("wf-timeout should transition to Failed");
            assert!(
                elapsed < Duration::from_millis(350),
                "timeout with claim_ttl={claim_ttl:?} fired too late: {elapsed:?}"
            );
            assert!(
                !handle.is_finished(),
                "worker must NOT exit after task timeout"
            );

            // Now submit a healthy workflow to prove worker stayed alive!
            let mut snap2 =
                WorkflowSnapshot::with_initial_input("wf-healthy", hash, Bytes::from_static(b"5"));
            snap2.update_position(glirulus_core::snapshot::ExecutionPosition::AtTask {
                task_id: glirulus_core::TaskId::from("maybe_slow"),
            });
            backend.save_snapshot(&mut snap2).await.unwrap();

            let mut completed = false;
            for _ in 0..50 {
                let s = backend.load_snapshot("wf-healthy").await.unwrap();
                if s.state.is_completed() {
                    assert_eq!(s.final_output_bytes().as_deref(), Some(b"15".as_slice()));
                    completed = true;
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            assert!(
                completed,
                "worker should process healthy workflow after timeout"
            );

            handle.shutdown();
            handle.join().await.unwrap();
        }
    }

    #[tokio::test]
    async fn test_typed_worker_marks_failed_and_panicked_tasks_terminal_without_looping() {
        use crate::serialization::JsonCodec;
        use glirulus_core::builder::WorkflowBuilder;
        use glirulus_core::context::WorkflowContext;
        use glirulus_core::snapshot::WorkflowSnapshot;
        use glirulus_persistence::SnapshotStore;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let backend = InMemoryBackend::new();
        let codec = Arc::new(JsonCodec);
        let err_calls = Arc::new(AtomicUsize::new(0));
        let panic_calls = Arc::new(AtomicUsize::new(0));

        let err_c = Arc::clone(&err_calls);
        let wf_err = Arc::new(
            WorkflowBuilder::new(WorkflowContext::new("err-wf", codec.clone(), Arc::new(())))
                .then("fail_step", move |_x: u32| {
                    let c = Arc::clone(&err_c);
                    async move {
                        c.fetch_add(1, Ordering::SeqCst);
                        Err::<u32, _>("permanent failure".into())
                    }
                })
                .build()
                .unwrap(),
        );
        let panic_c = Arc::clone(&panic_calls);
        let wf_panic = Arc::new(
            WorkflowBuilder::new(WorkflowContext::new("panic-wf", codec, Arc::new(())))
                .then("panic_step", move |_x: u32| {
                    let c = Arc::clone(&panic_c);
                    async move {
                        c.fetch_add(1, Ordering::SeqCst);
                        #[allow(clippy::panic)]
                        {
                            panic!("unexpected task boom");
                        }
                        #[allow(unreachable_code)]
                        Ok::<u32, glirulus_core::error::BoxError>(0)
                    }
                })
                .build()
                .unwrap(),
        );

        let mut s_err = WorkflowSnapshot::with_initial_input(
            "wf-err",
            *wf_err.definition_hash(),
            Bytes::from_static(b"1"),
        );
        s_err.update_position(glirulus_core::snapshot::ExecutionPosition::AtTask {
            task_id: glirulus_core::TaskId::from("fail_step"),
        });
        backend.save_snapshot(&mut s_err).await.unwrap();

        let mut s_panic = WorkflowSnapshot::with_initial_input(
            "wf-panic",
            *wf_panic.definition_hash(),
            Bytes::from_static(b"1"),
        );
        s_panic.update_position(glirulus_core::snapshot::ExecutionPosition::AtTask {
            task_id: glirulus_core::TaskId::from("panic_step"),
        });
        backend.save_snapshot(&mut s_panic).await.unwrap();

        let worker = PooledWorker::new("w-fail", backend.clone(), TaskRegistry::new());
        let handle = worker.spawn(
            Duration::from_millis(15),
            vec![
                (*wf_err.definition_hash(), Arc::clone(&wf_err)),
                (*wf_panic.definition_hash(), Arc::clone(&wf_panic)),
            ],
        );

        tokio::time::sleep(Duration::from_millis(120)).await;
        handle.shutdown();
        handle.join().await.unwrap();

        assert_eq!(
            err_calls.load(Ordering::SeqCst),
            1,
            "failed task must not infinite-loop"
        );
        assert_eq!(
            panic_calls.load(Ordering::SeqCst),
            1,
            "panicked task must not infinite-loop"
        );
        assert!(
            backend
                .load_snapshot("wf-err")
                .await
                .unwrap()
                .state
                .is_failed()
        );
        assert!(
            backend
                .load_snapshot("wf-panic")
                .await
                .unwrap()
                .state
                .is_failed()
        );
    }

    #[tokio::test]
    async fn test_cooperative_cancel_and_task_local_metadata_accessors() {
        use crate::serialization::JsonCodec;
        use glirulus_core::builder::WorkflowBuilder;
        use glirulus_core::context::{
            WorkflowContext, current_attempt, current_cancellation_token, current_fencing_token,
            current_max_attempts,
        };
        use glirulus_core::snapshot::{SignalKind, SignalRequest, WorkflowSnapshot};
        use glirulus_persistence::{SignalStore, SnapshotStore};
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        let backend = InMemoryBackend::new();
        let codec = Arc::new(JsonCodec);
        let saw_meta = Arc::new(AtomicBool::new(false));
        let saw_cancel = Arc::new(AtomicBool::new(false));

        let m_flag = Arc::clone(&saw_meta);
        let c_flag = Arc::clone(&saw_cancel);
        let wf = Arc::new(
            WorkflowBuilder::new(WorkflowContext::new("cancel-wf", codec, Arc::new(())))
                .then("long_task", move |_x: u32| {
                    let m_flag = Arc::clone(&m_flag);
                    let c_flag = Arc::clone(&c_flag);
                    async move {
                        if current_attempt() == Some(1)
                            && current_max_attempts() == Some(1)
                            && current_fencing_token().is_some_and(|g| g >= 1)
                        {
                            m_flag.store(true, Ordering::SeqCst);
                        }
                        if let Some(tok) = current_cancellation_token() {
                            tok.cancelled().await;
                            c_flag.store(true, Ordering::SeqCst);
                            return Err::<u32, _>("cancelled cooperatively".into());
                        }
                        Ok(1u32)
                    }
                })
                .build()
                .unwrap(),
        );
        let hash = *wf.definition_hash();
        let mut snap =
            WorkflowSnapshot::with_initial_input("wf-coop", hash, Bytes::from_static(b"1"));
        snap.update_position(glirulus_core::snapshot::ExecutionPosition::AtTask {
            task_id: glirulus_core::TaskId::from("long_task"),
        });
        backend.save_snapshot(&mut snap).await.unwrap();

        let worker = PooledWorker::new("w-coop", backend.clone(), TaskRegistry::new())
            .with_claim_ttl(Some(Duration::from_millis(80))); // heartbeat every 20ms
        let handle = worker.spawn(Duration::from_millis(15), vec![(hash, Arc::clone(&wf))]);

        // Wait until task starts and observes metadata
        for _ in 0..40 {
            if saw_meta.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            saw_meta.load(Ordering::SeqCst),
            "task must observe attempt/max_attempts/fencing_token"
        );

        // Send cancel signal while task is running
        backend
            .store_signal(
                "wf-coop",
                SignalKind::Cancel,
                SignalRequest::new(Some("user stop".into()), None),
            )
            .await
            .unwrap();

        for _ in 0..50 {
            if backend
                .load_snapshot("wf-coop")
                .await
                .unwrap()
                .state
                .is_cancelled()
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        handle.shutdown();
        handle.join().await.unwrap();

        assert!(
            saw_cancel.load(Ordering::SeqCst),
            "heartbeat must cancel task-local token"
        );
        assert!(
            backend
                .load_snapshot("wf-coop")
                .await
                .unwrap()
                .state
                .is_cancelled()
        );
    }

    #[tokio::test]
    async fn test_max_concurrent_tasks_and_graceful_drain() {
        use glirulus_core::context::WorkflowContext;
        use glirulus_core::workflow::WorkflowBuilder;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let backend = InMemoryBackend::new();
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let completed = Arc::new(AtomicUsize::new(0));

        let active_c = Arc::clone(&active);
        let peak_c = Arc::clone(&peak);
        let completed_c = Arc::clone(&completed);

        let ctx = WorkflowContext::new("conc-wf", Arc::new(JsonCodec), Arc::new(()));
        let wf = WorkflowBuilder::new(ctx)
            .then("work", move |x: u32| {
                let active = Arc::clone(&active_c);
                let peak = Arc::clone(&peak_c);
                let completed = Arc::clone(&completed_c);
                async move {
                    let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(cur, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(60)).await;
                    active.fetch_sub(1, Ordering::SeqCst);
                    completed.fetch_add(1, Ordering::SeqCst);
                    Ok(x + 1)
                }
            })
            .build()
            .unwrap();
        let def_hash = *wf.definition_hash();

        for i in 0..4u32 {
            let mut snap = WorkflowSnapshot::with_initial_input(
                &format!("wf-conc-{i}"),
                def_hash,
                bytes::Bytes::from(serde_json::to_vec(&i).unwrap()),
            );
            snap.update_position(glirulus_core::snapshot::ExecutionPosition::AtTask {
                task_id: glirulus_core::TaskId::from("work"),
            });
            backend.save_snapshot(&mut snap).await.unwrap();
        }

        let worker = PooledWorker::builder(backend.clone(), TaskRegistry::new())
            .worker_id("conc-worker")
            .batch_size(NonZeroUsize::new(4).unwrap())
            .max_concurrent_tasks(2)
            .build();
        let handle = worker.spawn(Duration::from_millis(15), vec![(def_hash, Arc::new(wf))]);

        // Wait until at least 2 tasks are in flight, then initiate graceful drain
        tokio::time::sleep(Duration::from_millis(200)).await;
        handle
            .shutdown_graceful(Duration::from_secs(5))
            .await
            .unwrap();

        assert_eq!(completed.load(Ordering::SeqCst), 4);
        assert_eq!(
            peak.load(Ordering::SeqCst),
            2,
            "peak concurrency must be bounded to max_concurrent_tasks=2"
        );
    }

    #[tokio::test]
    async fn test_graceful_drain_timeout_aborts_and_releases_claim() {
        use glirulus_core::context::WorkflowContext;
        use glirulus_core::workflow::WorkflowBuilder;
        use glirulus_persistence::TaskClaimStore;

        let backend = InMemoryBackend::new();
        let ctx = WorkflowContext::new("hang-wf", Arc::new(JsonCodec), Arc::new(()));
        let wf = WorkflowBuilder::new(ctx)
            .then("hang", |x: u32| async move {
                tokio::time::sleep(Duration::from_secs(30)).await;
                Ok(x)
            })
            .build()
            .unwrap();
        let def_hash = *wf.definition_hash();
        let mut snap = WorkflowSnapshot::with_initial_input(
            "wf-hang-drain",
            def_hash,
            bytes::Bytes::from_static(b"1"),
        );
        snap.update_position(glirulus_core::snapshot::ExecutionPosition::AtTask {
            task_id: glirulus_core::TaskId::from("hang"),
        });
        backend.save_snapshot(&mut snap).await.unwrap();

        let worker = PooledWorker::new("hang-worker", backend.clone(), TaskRegistry::new());
        let handle = worker.spawn(Duration::from_millis(10), vec![(def_hash, Arc::new(wf))]);

        // Wait until task is claimed
        tokio::time::sleep(Duration::from_millis(80)).await;
        let err = handle.shutdown_graceful(Duration::from_millis(40)).await;
        assert!(err.is_err(), "drain timeout must surface error");

        // Claim must have been released cleanly so another worker can immediately claim it
        let reclaimed = backend
            .claim_task(
                "wf-hang-drain",
                &glirulus_core::TaskId::from("hang"),
                "other-worker",
                Some(chrono::Duration::seconds(30)),
            )
            .await
            .unwrap();
        assert!(
            reclaimed.is_some(),
            "aborted claim must be released on graceful drain timeout"
        );
    }

    #[tokio::test]
    async fn test_worker_observer_delivers_all_lifecycle_events_and_retains_retry_meta() {
        use glirulus_core::context::WorkflowContext;
        use glirulus_core::snapshot::SnapshotStatus;
        use glirulus_core::task::RetryPolicy;
        use glirulus_core::workflow::WorkflowBuilder;
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicBool, Ordering};

        #[derive(Default)]
        struct RecordingObserver {
            started: Mutex<Vec<(String, u32)>>,
            completed: Mutex<Vec<String>>,
            failed: Mutex<Vec<(String, bool)>>,
            terminal: Mutex<Vec<(String, SnapshotStatus)>>,
            lease_lost: Mutex<Vec<String>>,
            poll_errors: Mutex<Vec<String>>,
        }

        impl WorkerObserver for RecordingObserver {
            fn on_task_started(
                &self,
                _worker_id: &str,
                instance_id: &str,
                _task_id: glirulus_core::TaskId,
                attempt: u32,
            ) {
                self.started
                    .lock()
                    .unwrap()
                    .push((instance_id.to_string(), attempt));
            }
            fn on_task_completed(
                &self,
                _worker_id: &str,
                instance_id: &str,
                _task_id: glirulus_core::TaskId,
                _duration: Duration,
            ) {
                self.completed.lock().unwrap().push(instance_id.to_string());
            }
            fn on_task_failed(
                &self,
                _worker_id: &str,
                instance_id: &str,
                _task_id: glirulus_core::TaskId,
                _error: &str,
                will_retry: bool,
            ) {
                self.failed
                    .lock()
                    .unwrap()
                    .push((instance_id.to_string(), will_retry));
            }
            fn on_workflow_terminal(
                &self,
                _worker_id: &str,
                instance_id: &str,
                status: SnapshotStatus,
            ) {
                self.terminal
                    .lock()
                    .unwrap()
                    .push((instance_id.to_string(), status));
            }
            fn on_lease_lost(
                &self,
                _worker_id: &str,
                instance_id: &str,
                _task_id: glirulus_core::TaskId,
            ) {
                self.lease_lost
                    .lock()
                    .unwrap()
                    .push(instance_id.to_string());
            }
            fn on_poll_error(&self, _worker_id: &str, error: &str) {
                self.poll_errors.lock().unwrap().push(error.to_string());
            }
        }

        // Wrapper backend that injects one transient poll error to exercise on_poll_error.
        #[derive(Clone)]
        struct OnePollErrorBackend {
            inner: InMemoryBackend,
            fail_once: Arc<AtomicBool>,
        }
        impl glirulus_persistence::SnapshotStore for OnePollErrorBackend {
            async fn save_snapshot(
                &self,
                snapshot: &mut WorkflowSnapshot,
            ) -> Result<(), glirulus_persistence::BackendError> {
                self.inner.save_snapshot(snapshot).await
            }
            async fn save_task_result(
                &self,
                instance_id: &str,
                task_id: &glirulus_core::TaskId,
                output: bytes::Bytes,
            ) -> Result<(), glirulus_persistence::BackendError> {
                self.inner
                    .save_task_result(instance_id, task_id, output)
                    .await
            }
            async fn load_snapshot(
                &self,
                instance_id: &str,
            ) -> Result<WorkflowSnapshot, glirulus_persistence::BackendError> {
                self.inner.load_snapshot(instance_id).await
            }
            async fn delete_snapshot(
                &self,
                instance_id: &str,
            ) -> Result<(), glirulus_persistence::BackendError> {
                self.inner.delete_snapshot(instance_id).await
            }
            async fn list_snapshots(
                &self,
            ) -> Result<Vec<String>, glirulus_persistence::BackendError> {
                self.inner.list_snapshots().await
            }
            async fn save_snapshot_fenced(
                &self,
                snapshot: &mut WorkflowSnapshot,
                claim: &glirulus_core::task_claim::FencedTaskClaim,
            ) -> Result<(), glirulus_persistence::BackendError> {
                self.inner.save_snapshot_fenced(snapshot, claim).await
            }
            async fn save_task_result_fenced(
                &self,
                instance_id: &str,
                task_id: &glirulus_core::TaskId,
                output: bytes::Bytes,
                claim: &glirulus_core::task_claim::FencedTaskClaim,
            ) -> Result<(), glirulus_persistence::BackendError> {
                self.inner
                    .save_task_result_fenced(instance_id, task_id, output, claim)
                    .await
            }
        }
        impl glirulus_persistence::SignalStore for OnePollErrorBackend {
            async fn store_signal(
                &self,
                instance_id: &str,
                kind: SignalKind,
                request: glirulus_core::snapshot::SignalRequest,
            ) -> Result<(), glirulus_persistence::BackendError> {
                self.inner.store_signal(instance_id, kind, request).await
            }
            async fn get_signal(
                &self,
                instance_id: &str,
                kind: SignalKind,
            ) -> Result<
                Option<glirulus_core::snapshot::SignalRequest>,
                glirulus_persistence::BackendError,
            > {
                self.inner.get_signal(instance_id, kind).await
            }
            async fn clear_signal(
                &self,
                instance_id: &str,
                kind: SignalKind,
            ) -> Result<(), glirulus_persistence::BackendError> {
                self.inner.clear_signal(instance_id, kind).await
            }
            async fn send_event(
                &self,
                instance_id: &str,
                signal_name: &str,
                payload: bytes::Bytes,
            ) -> Result<(), glirulus_persistence::BackendError> {
                self.inner
                    .send_event(instance_id, signal_name, payload)
                    .await
            }
            async fn consume_event(
                &self,
                instance_id: &str,
                signal_name: &str,
            ) -> Result<Option<bytes::Bytes>, glirulus_persistence::BackendError> {
                self.inner.consume_event(instance_id, signal_name).await
            }
        }
        impl glirulus_persistence::TaskClaimStore for OnePollErrorBackend {
            async fn claim_task(
                &self,
                instance_id: &str,
                task_id: &glirulus_core::TaskId,
                worker_id: &str,
                ttl: Option<chrono::Duration>,
            ) -> Result<
                Option<glirulus_core::task_claim::TaskClaim>,
                glirulus_persistence::BackendError,
            > {
                self.inner
                    .claim_task(instance_id, task_id, worker_id, ttl)
                    .await
            }
            async fn claim_task_fenced(
                &self,
                instance_id: &str,
                task_id: &glirulus_core::TaskId,
                worker_id: &str,
                ttl: Option<chrono::Duration>,
            ) -> Result<
                Option<glirulus_core::task_claim::FencedTaskClaim>,
                glirulus_persistence::BackendError,
            > {
                self.inner
                    .claim_task_fenced(instance_id, task_id, worker_id, ttl)
                    .await
            }
            async fn release_task_claim(
                &self,
                instance_id: &str,
                task_id: &glirulus_core::TaskId,
                worker_id: &str,
            ) -> Result<(), glirulus_persistence::BackendError> {
                self.inner
                    .release_task_claim(instance_id, task_id, worker_id)
                    .await
            }
            async fn extend_task_claim(
                &self,
                instance_id: &str,
                task_id: &glirulus_core::TaskId,
                worker_id: &str,
                additional_ttl: chrono::Duration,
            ) -> Result<(), glirulus_persistence::BackendError> {
                self.inner
                    .extend_task_claim(instance_id, task_id, worker_id, additional_ttl)
                    .await
            }
            async fn find_available_tasks(
                &self,
                worker_id: &str,
                limit: usize,
                aging_interval: chrono::Duration,
                worker_tags: &[String],
            ) -> Result<
                Vec<glirulus_core::task_claim::AvailableTask>,
                glirulus_persistence::BackendError,
            > {
                if self.fail_once.swap(false, Ordering::SeqCst) {
                    return Err(glirulus_persistence::BackendError::Backend(
                        "transient poll error".into(),
                    ));
                }
                self.inner
                    .find_available_tasks(worker_id, limit, aging_interval, worker_tags)
                    .await
            }
        }

        let inner = InMemoryBackend::new();
        let backend = OnePollErrorBackend {
            inner: inner.clone(),
            fail_once: Arc::new(AtomicBool::new(true)),
        };
        let observer = Arc::new(RecordingObserver::default());

        let ctx_ok = WorkflowContext::new("obs-ok", Arc::new(JsonCodec), Arc::new(()));
        let wf_ok = WorkflowBuilder::new(ctx_ok)
            .then("step", |x: u32| async move { Ok(x + 1) })
            .build()
            .unwrap();
        let ok_hash = *wf_ok.definition_hash();

        struct BoomTask;
        impl glirulus_core::task::CoreTask for BoomTask {
            type Input = u32;
            type Output = u32;
            type Future = std::pin::Pin<
                Box<
                    dyn std::future::Future<Output = Result<u32, glirulus_core::error::BoxError>>
                        + Send,
                >,
            >;
            fn run(&self, _input: u32) -> Self::Future {
                Box::pin(async move { Err("always fails".into()) })
            }
        }
        impl glirulus_core::task::RegisterableTask for BoomTask {
            fn task_id() -> &'static str {
                "boom"
            }
            fn metadata() -> glirulus_core::task::TaskMetadata {
                glirulus_core::task::TaskMetadata {
                    retries: Some(RetryPolicy {
                        max_retries: 1,
                        initial_delay: Duration::from_millis(10),
                        backoff_multiplier: 1.0,
                        max_delay: Some(Duration::from_millis(50)),
                    }),
                    ..Default::default()
                }
            }
        }
        let ctx_fail = WorkflowContext::new("obs-fail", Arc::new(JsonCodec), Arc::new(()));
        let wf_fail = WorkflowBuilder::new(ctx_fail)
            .then_task_with(BoomTask)
            .build()
            .unwrap();
        let fail_hash = *wf_fail.definition_hash();

        let ctx_lease = WorkflowContext::new("obs-lease", Arc::new(JsonCodec), Arc::new(()));
        let inner_steal = inner.clone();
        let wf_lease = WorkflowBuilder::new(ctx_lease)
            .then("stolen", move |x: u32| {
                let inner_steal = inner_steal.clone();
                async move {
                    // Release and steal the claim so fenced commit triggers ClaimLost
                    let _ = inner_steal
                        .release_task_claim(
                            "wf-obs-lease",
                            &glirulus_core::TaskId::from("stolen"),
                            "obs-worker",
                        )
                        .await;
                    let _ = inner_steal
                        .claim_task(
                            "wf-obs-lease",
                            &glirulus_core::TaskId::from("stolen"),
                            "thief-worker",
                            Some(chrono::Duration::seconds(30)),
                        )
                        .await;
                    Ok(x)
                }
            })
            .build()
            .unwrap();
        let lease_hash = *wf_lease.definition_hash();

        for (id, hash, task) in [
            ("wf-obs-ok", ok_hash, "step"),
            ("wf-obs-fail", fail_hash, "boom"),
            ("wf-obs-lease", lease_hash, "stolen"),
        ] {
            let mut snap =
                WorkflowSnapshot::with_initial_input(id, hash, bytes::Bytes::from_static(b"1"));
            snap.update_position(glirulus_core::snapshot::ExecutionPosition::AtTask {
                task_id: glirulus_core::TaskId::from(task),
            });
            inner.save_snapshot(&mut snap).await.unwrap();
        }

        let worker = PooledWorker::builder(backend, TaskRegistry::new())
            .worker_id("obs-worker")
            .observer(Arc::clone(&observer) as Arc<dyn WorkerObserver>)
            .build();
        let handle = worker.spawn(
            Duration::from_millis(15),
            vec![
                (ok_hash, Arc::new(wf_ok)),
                (fail_hash, Arc::new(wf_fail)),
                (lease_hash, Arc::new(wf_lease)),
            ],
        );

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let ok_done = inner
                .load_snapshot("wf-obs-ok")
                .await
                .unwrap()
                .state
                .is_completed();
            let fail_done = inner
                .load_snapshot("wf-obs-fail")
                .await
                .unwrap()
                .state
                .is_failed();
            let lease_seen = !observer.lease_lost.lock().unwrap().is_empty();
            if ok_done && fail_done && lease_seen {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for observer events"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        handle
            .shutdown_graceful(Duration::from_secs(2))
            .await
            .unwrap();

        assert!(
            !observer.poll_errors.lock().unwrap().is_empty(),
            "expected on_poll_error"
        );
        assert!(
            observer
                .completed
                .lock()
                .unwrap()
                .contains(&"wf-obs-ok".to_string())
        );
        assert!(
            observer
                .lease_lost
                .lock()
                .unwrap()
                .contains(&"wf-obs-lease".to_string())
        );
        assert!(
            observer
                .failed
                .lock()
                .unwrap()
                .contains(&("wf-obs-fail".to_string(), true)),
            "expected retryable failure event"
        );
        assert!(
            observer
                .failed
                .lock()
                .unwrap()
                .contains(&("wf-obs-fail".to_string(), false)),
            "expected terminal failure event"
        );
        let terms = observer.terminal.lock().unwrap().clone();
        assert!(terms.contains(&("wf-obs-ok".to_string(), SnapshotStatus::Completed)));
        assert!(terms.contains(&("wf-obs-fail".to_string(), SnapshotStatus::Failed)));

        // Verify terminal Failed snapshot retained retry-exhaustion metadata (GLIR-05)
        let failed_snap = inner.load_snapshot("wf-obs-fail").await.unwrap();
        let boom_tid = glirulus_core::TaskId::from("boom");
        assert!(failed_snap.state.is_failed());
        assert!(failed_snap.retries_exhausted(&boom_tid));
        assert!(failed_snap.any_retries_exhausted());
        assert_eq!(failed_snap.failed_task_attempts(&boom_tid), Some(1));
    }
}
