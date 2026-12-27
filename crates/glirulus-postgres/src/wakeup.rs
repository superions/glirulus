//! LISTEN/NOTIFY plumbing for the polling wakeup path.
//!
//! Producers pipeline `pg_notify` into the same statement that writes
//! the snapshot via [`build_task_ready_payload`] — PG defers delivery
//! to commit time, so readers never see a wakeup without an underlying
//! row change. The payload is a binary-encoded [`TaskWakeupHint`]
//! wrapped in base64 (PG `NOTIFY` payloads must be valid text). The
//! hint lets the worker filter at receive time and target the named
//! task with a one-row eligibility check, skipping the full
//! `find_available_tasks` scan.
//!
//! The consumer is spawned **lazily** on the first [`LazyWakeupListener::wait`]
//! or explicit [`LazyWakeupListener::enable`] call so client-only / CLI callers
//! hold zero idle `LISTEN` connections. It runs `LISTEN sayiir_task_ready` over
//! a `PgListener` and coalesces duplicate `(instance_id, task_id)` hints before
//! enqueuing them into a bounded `flume` mpmc channel.

use std::collections::HashSet;
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use backon::{BackoffBuilder, ExponentialBuilder};
use glirulus_persistence::TaskWakeupHint;
use sqlx::PgPool;
use sqlx::postgres::PgListener;
use tokio_util::sync::CancellationToken;

/// Process-global counter of wakeup hints dropped because the in-memory
/// mpmc channel was full or the payload exceeded PostgreSQL's 8000-byte cap.
static WAKEUP_DROPS: AtomicU64 = AtomicU64::new(0);

/// Snapshot of the wakeup-drop counter. Monotonic; callers can record the value
/// at scenario start and end to compute the delta.
#[must_use]
pub fn wakeup_drops_total() -> u64 {
    WAKEUP_DROPS.load(Ordering::Relaxed)
}

/// PG channel name for "a task is ready" wakeups. Listener and producers
/// share this single source of truth.
pub(crate) const TASK_READY_CHANNEL: &str = "sayiir_task_ready";

/// Default bounded capacity of the in-memory wakeup channel.
///
/// Sized conservatively at `1024` entries (~8 MiB worst-case if every hint hits
/// PostgreSQL's 8 KB NOTIFY cap) with `(instance_id, task_id)` coalescing.
/// Callers can override this before the listener starts via
/// [`crate::PostgresBackend::with_wakeup_channel_capacity`].
pub const DEFAULT_WAKEUP_CHANNEL_CAPACITY: usize = 1024;

/// First reconnect delay after a listener failure.
const RECONNECT_MIN_DELAY: Duration = Duration::from_secs(5);

/// Ceiling on the reconnect delay.
const RECONNECT_MAX_DELAY: Duration = Duration::from_secs(60);

/// PostgreSQL `pg_notify` hard payload limit in bytes (strictly `< 8000`).
const MAX_PG_NOTIFY_PAYLOAD_BYTES: usize = 8000;

/// Coalescing key for pending wakeup hints: `(instance_id, task_id)`.
type WakeupKey = (String, [u8; 32]);

/// Build the wakeup-hint payload for a snapshot, if it warrants a wake.
/// Only `InProgress AtTask` qualifies — `find_hinted_task` targets a
/// concrete task, and every other in-progress position relies on the
/// timer-tick fallback poll. Returns the base64-encoded hint bytes
/// ready for `pg_notify($channel, $payload)`.
pub(crate) fn build_task_ready_payload(
    snapshot: &glirulus_core::snapshot::WorkflowSnapshot,
) -> Option<String> {
    let task_id = snapshot.current_task_id()?;
    let encoded = TaskWakeupHint {
        instance_id: snapshot.instance_id.to_string(),
        task_id: *task_id.as_bytes(),
        definition_hash: *snapshot.definition_hash.as_bytes(),
        tags: snapshot.current_task_tags().to_vec(),
    }
    .encode();
    if encoded.len() >= MAX_PG_NOTIFY_PAYLOAD_BYTES {
        WAKEUP_DROPS.fetch_add(1, Ordering::Relaxed);
        tracing::warn!(
            payload_len = encoded.len(),
            instance_id = %snapshot.instance_id,
            "wakeup hint exceeds PostgreSQL 8000-byte NOTIFY cap; dropping hint and falling back to poll",
        );
        return None;
    }
    Some(encoded)
}

/// Lazy wrapper around [`WakeupListener`] so client-only callers open zero
/// `LISTEN` connections until [`Self::wait`] or [`Self::enable`] is called.
pub(crate) struct LazyWakeupListener {
    pool: PgPool,
    capacity: AtomicUsize,
    listener: OnceLock<Arc<WakeupListener>>,
}

impl LazyWakeupListener {
    pub(crate) fn new(pool: PgPool) -> Self {
        Self {
            pool,
            capacity: AtomicUsize::new(DEFAULT_WAKEUP_CHANNEL_CAPACITY),
            listener: OnceLock::new(),
        }
    }

    pub(crate) fn set_capacity(&self, capacity: usize) {
        self.capacity.store(capacity.max(1), Ordering::Relaxed);
    }

    pub(crate) fn enable(&self) {
        let _ = self.get_or_spawn();
    }

    pub(crate) fn is_active(&self) -> bool {
        self.listener.get().is_some()
    }

    fn get_or_spawn(&self) -> &Arc<WakeupListener> {
        self.listener.get_or_init(|| {
            let cap = self.capacity.load(Ordering::Relaxed).max(1);
            WakeupListener::spawn(self.pool.clone(), cap)
        })
    }

    pub(crate) async fn wait(&self, timeout: Duration) -> Option<TaskWakeupHint> {
        self.get_or_spawn().wait(timeout).await
    }
}

pub(crate) struct WakeupListener {
    rx: flume::Receiver<TaskWakeupHint>,
    queued_keys: Arc<Mutex<HashSet<WakeupKey>>>,
    shutdown: CancellationToken,
}

impl WakeupListener {
    /// Spawn the listener task and return a shared handle. Must be called
    /// from a tokio runtime.
    pub(crate) fn spawn(pool: PgPool, capacity: usize) -> Arc<Self> {
        let (tx, rx) = flume::bounded(capacity.max(1));
        let queued_keys = Arc::new(Mutex::new(HashSet::new()));
        let shutdown = CancellationToken::new();
        tokio::spawn(run_listener(
            pool,
            tx,
            Arc::clone(&queued_keys),
            shutdown.clone(),
        ));
        Arc::new(Self {
            rx,
            queued_keys,
            shutdown,
        })
    }

    /// Wait for the next wakeup or until `timeout` elapses.
    pub(crate) async fn wait(&self, timeout: Duration) -> Option<TaskWakeupHint> {
        match tokio::time::timeout(timeout, self.rx.recv_async()).await {
            Ok(Ok(hint)) => {
                let key = (hint.instance_id.clone(), hint.task_id);
                self.queued_keys
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .remove(&key);
                Some(hint)
            }
            Ok(Err(flume::RecvError::Disconnected)) | Err(_) => None,
        }
    }
}

impl Drop for WakeupListener {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

/// Coalesce duplicate `(instance_id, task_id)` hints and push into the bounded channel.
///
/// Returns `true` if enqueued, `false` if coalesced, full, or disconnected.
fn enqueue_hint_coalesced(
    tx: &flume::Sender<TaskWakeupHint>,
    queued_keys: &Mutex<HashSet<WakeupKey>>,
    hint: TaskWakeupHint,
) -> bool {
    let key = (hint.instance_id.clone(), hint.task_id);
    let inserted = queued_keys
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(key.clone());
    if !inserted {
        tracing::trace!(
            instance_id = %key.0,
            "coalescing duplicate wakeup hint already queued",
        );
        return false;
    }
    match tx.try_send(hint) {
        Ok(()) => true,
        Err(flume::TrySendError::Disconnected(_)) => {
            queued_keys
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&key);
            false
        }
        Err(flume::TrySendError::Full(_)) => {
            queued_keys
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .remove(&key);
            WAKEUP_DROPS.fetch_add(1, Ordering::Relaxed);
            tracing::warn!("wakeup channel full, dropping hint; worker falls back to poll",);
            false
        }
    }
}

async fn run_listener(
    pool: PgPool,
    tx: flume::Sender<TaskWakeupHint>,
    queued_keys: Arc<Mutex<HashSet<WakeupKey>>>,
    shutdown: CancellationToken,
) {
    loop {
        let listener = match connect_and_listen(&pool, &shutdown).await {
            ControlFlow::Break(()) => break,
            ControlFlow::Continue(l) => l,
        };
        match recv_until_error(listener, &tx, &queued_keys, &shutdown).await {
            ControlFlow::Break(()) => break,
            ControlFlow::Continue(()) => {}
        }
    }
    tracing::debug!("wakeup listener: exiting");
}

async fn connect_and_listen(
    pool: &PgPool,
    shutdown: &CancellationToken,
) -> ControlFlow<(), PgListener> {
    let mut backoff = ExponentialBuilder::default()
        .with_min_delay(RECONNECT_MIN_DELAY)
        .with_max_delay(RECONNECT_MAX_DELAY)
        .with_factor(2.0)
        .with_jitter()
        .without_max_times()
        .build();

    loop {
        if shutdown.is_cancelled() || pool.is_closed() {
            return ControlFlow::Break(());
        }

        let mut listener = match shutdown
            .run_until_cancelled(PgListener::connect_with(pool))
            .await
        {
            None | Some(Err(sqlx::Error::PoolClosed)) => return ControlFlow::Break(()),
            Some(Ok(l)) => l,
            Some(Err(e)) => {
                tracing::warn!(error = %e, "wakeup listener: connect failed, retrying");
                sleep_or_break(shutdown, &mut backoff).await?;
                continue;
            }
        };

        match shutdown
            .run_until_cancelled(listener.listen(TASK_READY_CHANNEL))
            .await
        {
            None => return ControlFlow::Break(()),
            Some(Ok(())) => {
                tracing::debug!(channel = TASK_READY_CHANNEL, "wakeup listener subscribed");
                return ControlFlow::Continue(listener);
            }
            Some(Err(e)) => {
                tracing::warn!(error = %e, "wakeup listener: LISTEN failed, retrying");
                sleep_or_break(shutdown, &mut backoff).await?;
            }
        }
    }
}

async fn recv_until_error(
    mut listener: PgListener,
    tx: &flume::Sender<TaskWakeupHint>,
    queued_keys: &Mutex<HashSet<WakeupKey>>,
    shutdown: &CancellationToken,
) -> ControlFlow<(), ()> {
    loop {
        match shutdown.run_until_cancelled(listener.recv()).await {
            None | Some(Err(sqlx::Error::PoolClosed)) => return ControlFlow::Break(()),
            Some(Ok(notification)) => match TaskWakeupHint::decode(notification.payload()) {
                Ok(hint) => {
                    let _ = enqueue_hint_coalesced(tx, queued_keys, hint);
                }
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        payload_len = notification.payload().len(),
                        "wakeup listener: dropping unparseable hint",
                    );
                }
            },
            Some(Err(e)) => {
                tracing::warn!(error = %e, "wakeup listener: recv failed, reconnecting");
                return ControlFlow::Continue(());
            }
        }
    }
}

async fn sleep_or_break<B: Iterator<Item = Duration>>(
    shutdown: &CancellationToken,
    backoff: &mut B,
) -> ControlFlow<()> {
    let delay = backoff.next().unwrap_or(RECONNECT_MAX_DELAY);
    match shutdown
        .run_until_cancelled(tokio::time::sleep(delay))
        .await
    {
        None => ControlFlow::Break(()),
        Some(()) => ControlFlow::Continue(()),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use glirulus_core::snapshot::{ExecutionPosition, WorkflowSnapshot};

    #[test]
    fn oversized_tags_drop_wakeup_hint_instead_of_exceeding_pg_notify_cap() {
        let mut snap = WorkflowSnapshot::new("wf-oversized", "def".into());
        snap.update_position(ExecutionPosition::AtTask {
            task_id: "t1".into(),
        });
        snap.task_tags = (0..64)
            .map(|i| format!("tag-{i:02}-{}", "x".repeat(110)))
            .collect();

        let before = wakeup_drops_total();
        let payload = build_task_ready_payload(&snap);
        assert!(payload.is_none());
        assert!(wakeup_drops_total() > before);
    }

    #[test]
    fn coalesces_duplicate_instance_task_hints_and_re_admits_after_dequeue() {
        let (tx, rx) = flume::bounded(2);
        let keys = Mutex::new(HashSet::new());
        let h1 = TaskWakeupHint {
            instance_id: "wf-1".into(),
            task_id: [1; 32],
            definition_hash: [2; 32],
            tags: vec![],
        };
        let h2 = TaskWakeupHint {
            instance_id: "wf-1".into(),
            task_id: [3; 32],
            definition_hash: [2; 32],
            tags: vec![],
        };
        assert!(enqueue_hint_coalesced(&tx, &keys, h1.clone()));
        // Duplicate of h1 coalesced — does not consume second channel slot
        assert!(!enqueue_hint_coalesced(&tx, &keys, h1.clone()));
        assert!(enqueue_hint_coalesced(&tx, &keys, h2));
        assert_eq!(rx.len(), 2);

        // Simulate dequeue + key removal
        let popped = rx.recv().unwrap();
        keys.lock()
            .unwrap()
            .remove(&(popped.instance_id, popped.task_id));
        // Now h1 can be admitted again
        assert!(enqueue_hint_coalesced(&tx, &keys, h1));
    }
}
