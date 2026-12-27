//! Persistent backend traits for storing and retrieving workflow snapshots.
//!
//! The trait hierarchy is decomposed into focused sub-traits:
//!
//! - [`SnapshotStore`]: Core CRUD for workflow snapshots (5 methods).
//! - [`SignalStore`]: Cancel + pause signal primitives with default composite
//!   implementations (3 required + 3 default methods).
//! - [`TaskClaimStore`]: Distributed task claiming (4 methods, opt-in).
//! - [`PersistentBackend`]: Supertrait = `SnapshotStore + SignalStore`, blanket-implemented.
//!
//! A minimal backend only needs to implement `SnapshotStore` + 3 `SignalStore` primitives
//! (8 methods total) to satisfy `PersistentBackend`.

use chrono::Duration;
use glirulus_core::snapshot::{
    PauseRequest, SignalKind, SignalRequest, SnapshotStatus, WorkflowSnapshot,
    WorkflowSnapshotState,
};
use glirulus_core::task_claim::{AvailableTask, FencedTaskClaim, TaskClaim};

/// Wire-side representation of a 32-byte SHA-256 hash.
///
/// Producers convert with `*hash.as_bytes()`; consumers wrap back with
/// `TaskId::from_bytes(field)` / `DefinitionHash::from_bytes(field)`. The
/// type-system guarantees live on either side of this alias — over the wire
/// the payload is just 32 raw bytes.
pub type HashBytes = [u8; 32];

/// Maximum accepted base64 wire payload length (matches PostgreSQL `NOTIFY` 8000-byte limit).
pub const MAX_WAKEUP_PAYLOAD_BYTES: usize = 8000;

/// Maximum number of tags accepted in a decoded [`TaskWakeupHint`].
pub const MAX_WAKEUP_TAGS: usize = glirulus_core::validation::MAX_TASK_TAGS;

/// Maximum byte length of a single tag accepted in a decoded [`TaskWakeupHint`].
pub const MAX_WAKEUP_TAG_LEN: usize = glirulus_core::validation::MAX_TASK_TAG_LEN;

/// Routing-and-eligibility hint a producer attaches to a "task ready"
/// wakeup. Workers consume it to:
///
/// * **Filter** — drop the wake without polling if the worker's tags don't
///   match, or if the worker doesn't have the workflow registered. Cuts
///   PG load proportional to NOTIFY volume × fleet-tag-fragmentation.
/// * **Direct-claim** — call [`TaskClaimStore::find_hinted_task`] to skip
///   the full `find_available_tasks` scan on the happy path; the producer
///   already named the task that just became ready.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskWakeupHint {
    /// Workflow instance the task belongs to (user-supplied, human-readable
    /// — *not* a hash; this is the same string the user passes to
    /// `runner.run("…")` and that appears in Postgres `instance_id` columns
    /// and log spans).
    pub instance_id: String,
    /// SHA-256 of the task node id — wraps to [`glirulus_core::TaskId`].
    pub task_id: HashBytes,
    /// SHA-256 of the workflow definition — wraps to [`glirulus_core::DefinitionHash`].
    /// Workers without this definition registered drop the wake without
    /// touching the DB.
    pub definition_hash: HashBytes,
    /// Task tags. A worker can handle the task only if its tag set is a
    /// superset of `tags` (untagged tasks are claimable by anyone).
    pub tags: Vec<String>,
}

/// Wire-format version byte prepended to the binary hint blob. Bump on
/// any breaking change to [`TaskWakeupHint`]'s field layout so decoders
/// reject payloads they don't understand instead of silently
/// misparsing them.
const HINT_WIRE_VERSION: u8 = 2;

fn read_u32_le(input: &mut &[u8], field: &str) -> Result<usize, String> {
    let Some((head, tail)) = input.split_at_checked(4) else {
        return Err(format!("truncated {field} length"));
    };
    *input = tail;
    let Ok(bytes) = <[u8; 4]>::try_from(head) else {
        return Err(format!("truncated {field} length"));
    };
    let len = u32::from_le_bytes(bytes);
    usize::try_from(len).map_err(|_| format!("{field} length overflows platform usize"))
}

fn read_bounded_str(input: &mut &[u8], field: &str, max_len: usize) -> Result<String, String> {
    let len = read_u32_le(input, field)?;
    if len > max_len {
        return Err(format!("{field} length {len} exceeds maximum {max_len}"));
    }
    if len > input.len() {
        return Err(format!(
            "{field} length {len} exceeds remaining payload {}",
            input.len()
        ));
    }
    let Some((raw, tail)) = input.split_at_checked(len) else {
        return Err(format!("truncated {field} bytes"));
    };
    *input = tail;
    let s = std::str::from_utf8(raw).map_err(|_| format!("invalid utf-8 in {field}"))?;
    Ok(s.to_owned())
}

fn read_hash(input: &mut &[u8], field: &str) -> Result<HashBytes, String> {
    let Some((raw, tail)) = input.split_at_checked(32) else {
        return Err(format!("truncated {field}"));
    };
    *input = tail;
    <[u8; 32]>::try_from(raw).map_err(|_| format!("truncated {field}"))
}

fn write_len_prefixed(buf: &mut Vec<u8>, s: &str) {
    let len = u32::try_from(s.len()).unwrap_or(u32::MAX);
    buf.extend_from_slice(&len.to_le_bytes());
    buf.extend_from_slice(s.as_bytes());
}

impl TaskWakeupHint {
    /// Encode to a base64-wrapped binary blob, suitable for any text-only
    /// transport (e.g. PG's `pg_notify` payload).
    ///
    /// Wire layout (all lengths are little-endian `u32`):
    /// `[version: u8][instance_id_len][instance_id][task_id: 32B][definition_hash: 32B][tag_count]([tag_len][tag])*`.
    /// Typical hint encodes to ~75–110 bytes raw and ~100–148 bytes base64 —
    /// comfortably under PG's 8 kB `NOTIFY` payload cap.
    #[must_use]
    pub fn encode(&self) -> String {
        use base64::Engine;

        let estimated = 1 + 4 + self.instance_id.len() + 32 + 32 + 4 + self.tags.len() * 16;
        let mut buf = Vec::with_capacity(estimated);
        buf.push(HINT_WIRE_VERSION);
        write_len_prefixed(&mut buf, &self.instance_id);
        buf.extend_from_slice(&self.task_id);
        buf.extend_from_slice(&self.definition_hash);
        let tag_count = u32::try_from(self.tags.len()).unwrap_or(u32::MAX);
        buf.extend_from_slice(&tag_count.to_le_bytes());
        for tag in &self.tags {
            write_len_prefixed(&mut buf, tag);
        }
        base64::engine::general_purpose::STANDARD_NO_PAD.encode(&buf)
    }

    /// Decode from the wire format produced by [`Self::encode`].
    ///
    /// Strictly validates payload length (`<= 8000` bytes), wire version,
    /// field bounds, and UTF-8 before allocating. Returns `Err` with a
    /// human-readable reason for any corrupt, truncated, oversized, or
    /// version-mismatched payload. The caller should log and treat the
    /// failure as a missed wakeup — the fallback poll will catch up.
    pub fn decode(payload: &str) -> Result<Self, String> {
        use base64::Engine;

        if payload.len() > MAX_WAKEUP_PAYLOAD_BYTES {
            return Err(format!(
                "payload length {} exceeds maximum {MAX_WAKEUP_PAYLOAD_BYTES}",
                payload.len()
            ));
        }
        let bytes = base64::engine::general_purpose::STANDARD_NO_PAD
            .decode(payload)
            .map_err(|e| format!("base64: {e}"))?;
        let Some((&version, mut body)) = bytes.split_first() else {
            return Err("empty payload".into());
        };
        if version != HINT_WIRE_VERSION {
            return Err(format!("unsupported wire version: {version}"));
        }

        let instance_id =
            read_bounded_str(&mut body, "instance_id", glirulus_core::MAX_INSTANCE_ID_LEN)?;
        let task_id = read_hash(&mut body, "task_id")?;
        let definition_hash = read_hash(&mut body, "definition_hash")?;
        let tag_count = read_u32_le(&mut body, "tag_count")?;
        if tag_count > MAX_WAKEUP_TAGS {
            return Err(format!(
                "tag_count {tag_count} exceeds maximum {MAX_WAKEUP_TAGS}"
            ));
        }
        // Each tag requires at least a 4-byte length prefix in the remaining bytes.
        if tag_count > body.len() / 4 {
            return Err(format!(
                "tag_count {tag_count} exceeds remaining payload {}",
                body.len()
            ));
        }
        let mut tags = Vec::with_capacity(tag_count);
        for _ in 0..tag_count {
            tags.push(read_bounded_str(&mut body, "tag", MAX_WAKEUP_TAG_LEN)?);
        }
        if !body.is_empty() {
            return Err(format!("unexpected trailing bytes: {}", body.len()));
        }

        Ok(Self {
            instance_id,
            task_id,
            definition_hash,
            tags,
        })
    }
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
mod hint_tests {
    use super::{MAX_WAKEUP_PAYLOAD_BYTES, MAX_WAKEUP_TAGS, TaskWakeupHint};

    fn sample() -> TaskWakeupHint {
        TaskWakeupHint {
            instance_id: "wf-abc-123".to_string(),
            task_id: [0x42; 32],
            definition_hash: [0xab; 32],
            tags: vec!["gpu".to_string(), "cuda-12".to_string()],
        }
    }

    #[test]
    fn roundtrip() {
        let hint = sample();
        let encoded = hint.encode();
        let decoded = TaskWakeupHint::decode(&encoded).expect("roundtrip");
        assert_eq!(hint, decoded);
    }

    #[test]
    fn roundtrip_empty_tags() {
        let mut hint = sample();
        hint.tags.clear();
        let decoded = TaskWakeupHint::decode(&hint.encode()).unwrap();
        assert_eq!(hint, decoded);
    }

    #[test]
    fn rejects_garbage_payload() {
        assert!(TaskWakeupHint::decode("not base64!@#").is_err());
        assert!(TaskWakeupHint::decode("").is_err());
    }

    #[test]
    fn rejects_unknown_version() {
        use base64::Engine;
        let buf = vec![99u8, 0, 0, 0, 0, 0, 0, 0, 0];
        let payload = base64::engine::general_purpose::STANDARD_NO_PAD.encode(&buf);
        let err = TaskWakeupHint::decode(&payload).unwrap_err();
        assert!(err.contains("unsupported wire version"));
    }

    #[test]
    fn rejects_crafted_12_byte_oom_payload_without_allocating() {
        use base64::Engine;
        // Crafted 12-byte payload declaring a huge u32/u64 length prefix right after version byte.
        let crafted = [2u8, 0xff, 0xff, 0xff, 0x7f, 0xff, 0xff, 0xff, 0x7f, 0, 0, 0];
        let payload = base64::engine::general_purpose::STANDARD_NO_PAD.encode(crafted);
        let err = TaskWakeupHint::decode(&payload).unwrap_err();
        assert!(err.contains("exceeds"));
    }

    #[test]
    fn rejects_oversized_base64_payload() {
        let oversized = "A".repeat(MAX_WAKEUP_PAYLOAD_BYTES + 1);
        let err = TaskWakeupHint::decode(&oversized).unwrap_err();
        assert!(err.contains("exceeds maximum"));
    }

    #[test]
    fn rejects_excessive_tag_count_and_trailing_bytes() {
        let mut hint = sample();
        hint.tags = (0..=MAX_WAKEUP_TAGS).map(|i| format!("t{i}")).collect();
        let err = TaskWakeupHint::decode(&hint.encode()).unwrap_err();
        assert!(err.contains("tag_count"));

        use base64::Engine;
        let mut raw = base64::engine::general_purpose::STANDARD_NO_PAD
            .decode(sample().encode())
            .unwrap();
        raw.push(0x00);
        let with_trailing = base64::engine::general_purpose::STANDARD_NO_PAD.encode(raw);
        let err = TaskWakeupHint::decode(&with_trailing).unwrap_err();
        assert!(err.contains("trailing"));
    }
}

/// Error type for backend operations.
#[derive(Debug, thiserror::Error)]
pub enum BackendError {
    /// Snapshot not found.
    #[error("Snapshot not found: {0}")]
    NotFound(String),
    /// Serialization/deserialization error.
    #[error("Serialization error: {0}")]
    Serialization(String),
    /// Backend-specific error.
    #[error("Backend error: {0}")]
    Backend(String),
    /// Cannot cancel workflow in current state.
    #[error("Cannot cancel workflow in state: {0}")]
    CannotCancel(String),
    /// Cannot pause workflow in current state.
    #[error("Cannot pause workflow in state: {0}")]
    CannotPause(String),
    /// Task claim was lost, stolen, or expired before commit or heartbeat completed.
    #[error("Claim lost: {0}")]
    ClaimLost(String),
}

impl BackendError {
    /// Returns `true` if this error indicates a lost, stolen, or expired claim.
    #[must_use]
    pub fn is_claim_lost(&self) -> bool {
        matches!(self, Self::ClaimLost(_))
    }
}

// ---------------------------------------------------------------------------
// SnapshotStore — core CRUD, every backend implements this
// ---------------------------------------------------------------------------

/// Outcome of an atomic create-if-absent snapshot admission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CreateOutcome {
    /// No snapshot existed for `instance_id`; the new snapshot was persisted.
    Created,
    /// A snapshot already existed for `instance_id` and was preserved unchanged.
    Existing {
        /// Definition hash stored on the existing snapshot.
        definition_hash: glirulus_core::DefinitionHash,
        /// Current lifecycle status of the existing snapshot.
        status: SnapshotStatus,
    },
}

/// Default page size for [`SnapshotStore::list_workflows`] when [`WorkflowFilter::limit`] is `0`.
pub const DEFAULT_WORKFLOW_LIST_LIMIT: usize = 50;

/// Maximum page size accepted by [`SnapshotStore::list_workflows`].
pub const MAX_WORKFLOW_LIST_LIMIT: usize = 1000;

/// Maximum encoded byte length accepted for a pagination cursor.
const MAX_WORKFLOW_CURSOR_BYTES: usize = 1024;

/// Query filter for bounded, cursor-paginated workflow listing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WorkflowFilter {
    /// Optional status filter (`InProgress`, `Completed`, `Failed`, `Cancelled`, `Paused`).
    pub status: Option<SnapshotStatus>,
    /// Optional workflow definition hash filter.
    pub definition_hash: Option<glirulus_core::DefinitionHash>,
    /// Inclusive lower bound on `updated_at`.
    pub updated_after: Option<chrono::DateTime<chrono::Utc>>,
    /// Inclusive upper bound on `updated_at`.
    pub updated_before: Option<chrono::DateTime<chrono::Utc>>,
    /// Maximum number of items to return (`0` defaults to `50`; clamped to `1000`).
    pub limit: usize,
    /// Opaque keyset pagination cursor returned by a previous [`WorkflowPage::next_cursor`].
    pub cursor: Option<String>,
}

impl WorkflowFilter {
    /// Normalize `limit` into `1..=MAX_WORKFLOW_LIST_LIMIT`.
    #[must_use]
    pub fn effective_limit(&self) -> usize {
        if self.limit == 0 {
            DEFAULT_WORKFLOW_LIST_LIMIT
        } else {
            self.limit.min(MAX_WORKFLOW_LIST_LIMIT)
        }
    }
}

/// Lightweight metadata summary for a single workflow instance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowSummary {
    /// Workflow instance identifier.
    pub instance_id: String,
    /// Workflow definition hash.
    pub definition_hash: glirulus_core::DefinitionHash,
    /// Current lifecycle status.
    pub status: SnapshotStatus,
    /// Timestamp when the workflow was created.
    pub created_at: chrono::DateTime<chrono::Utc>,
    /// Timestamp when the workflow was last updated.
    pub updated_at: chrono::DateTime<chrono::Utc>,
    /// Number of completed tasks recorded on the snapshot.
    pub completed_task_count: u32,
    /// Terminal error message (if failed/cancelled with error).
    pub error: Option<String>,
}

/// A single page of cursor-paginated workflow summaries ordered by `(updated_at DESC, instance_id DESC)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkflowPage {
    /// Summaries in this page.
    pub items: Vec<WorkflowSummary>,
    /// Opaque cursor to pass into the next [`WorkflowFilter::cursor`], or `None` when exhausted.
    pub next_cursor: Option<String>,
}

/// Encode a `(updated_at, instance_id)` keyset cursor for [`WorkflowPage::next_cursor`].
#[must_use]
pub fn encode_workflow_cursor(
    updated_at: chrono::DateTime<chrono::Utc>,
    instance_id: &str,
) -> String {
    use base64::Engine;
    let raw = format!("{}:{instance_id}", updated_at.timestamp_micros());
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw.as_bytes())
}

/// Decode a keyset cursor produced by [`encode_workflow_cursor`].
///
/// # Errors
///
/// Returns [`BackendError::Backend`] if the cursor is oversized, malformed base64,
/// invalid UTF-8, or lacks a valid microsecond timestamp prefix.
pub fn decode_workflow_cursor(
    cursor: &str,
) -> Result<(chrono::DateTime<chrono::Utc>, String), BackendError> {
    use base64::Engine;
    if cursor.len() > MAX_WORKFLOW_CURSOR_BYTES {
        return Err(BackendError::Backend(
            "workflow pagination cursor exceeds maximum length".into(),
        ));
    }
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(cursor)
        .map_err(|e| BackendError::Backend(format!("invalid workflow pagination cursor: {e}")))?;
    let text = String::from_utf8(bytes).map_err(|e| {
        BackendError::Backend(format!("invalid workflow pagination cursor UTF-8: {e}"))
    })?;
    let Some((ts_str, instance_id)) = text.split_once(':') else {
        return Err(BackendError::Backend(
            "invalid workflow pagination cursor format".into(),
        ));
    };
    let micros: i64 = ts_str
        .parse()
        .map_err(|e| BackendError::Backend(format!("invalid cursor timestamp: {e}")))?;
    let ts = chrono::DateTime::from_timestamp_micros(micros).ok_or_else(|| {
        BackendError::Backend("workflow pagination cursor timestamp out of range".into())
    })?;
    Ok((ts, instance_id.to_string()))
}

/// Build a [`WorkflowSummary`] from a loaded [`WorkflowSnapshot`].
#[must_use]
pub fn summary_from_snapshot(snapshot: &WorkflowSnapshot) -> WorkflowSummary {
    let created_at = i64::try_from(snapshot.created_at)
        .ok()
        .and_then(|s| chrono::DateTime::from_timestamp(s, 0))
        .unwrap_or(chrono::DateTime::UNIX_EPOCH);
    let updated_at = i64::try_from(snapshot.updated_at)
        .ok()
        .and_then(|s| chrono::DateTime::from_timestamp(s, 0))
        .unwrap_or(chrono::DateTime::UNIX_EPOCH);
    WorkflowSummary {
        instance_id: snapshot.instance_id.to_string(),
        definition_hash: snapshot.definition_hash,
        status: SnapshotStatus::from(&snapshot.state),
        created_at,
        updated_at,
        completed_task_count: u32::try_from(snapshot.completed_task_count()).unwrap_or(u32::MAX),
        error: snapshot.error_message().map(ToString::to_string),
    }
}

/// Apply [`WorkflowFilter`] and keyset pagination to an arbitrary iterator of [`WorkflowSummary`].
///
/// # Errors
///
/// Returns [`BackendError::Backend`] if [`WorkflowFilter::cursor`] is invalid.
pub fn paginate_workflow_summaries<I>(
    items: I,
    filter: &WorkflowFilter,
) -> Result<WorkflowPage, BackendError>
where
    I: IntoIterator<Item = WorkflowSummary>,
{
    let cursor = match filter.cursor.as_deref() {
        Some(c) => Some(decode_workflow_cursor(c)?),
        None => None,
    };
    let limit = filter.effective_limit();
    let mut filtered: Vec<WorkflowSummary> = items
        .into_iter()
        .filter(|s| filter.status.is_none_or(|st| s.status == st))
        .filter(|s| {
            filter
                .definition_hash
                .is_none_or(|h| s.definition_hash == h)
        })
        .filter(|s| {
            filter
                .updated_after
                .is_none_or(|after| s.updated_at >= after)
        })
        .filter(|s| {
            filter
                .updated_before
                .is_none_or(|before| s.updated_at <= before)
        })
        .filter(|s| match &cursor {
            Some((cts, cid)) => {
                s.updated_at < *cts
                    || (s.updated_at == *cts && s.instance_id.as_str() < cid.as_str())
            }
            None => true,
        })
        .collect();

    filtered.sort_by(|a, b| {
        b.updated_at
            .cmp(&a.updated_at)
            .then_with(|| b.instance_id.cmp(&a.instance_id))
    });

    let has_more = filtered.len() > limit;
    filtered.truncate(limit);
    let next_cursor = if has_more {
        filtered
            .last()
            .map(|last| encode_workflow_cursor(last.updated_at, &last.instance_id))
    } else {
        None
    };

    Ok(WorkflowPage {
        items: filtered,
        next_cursor,
    })
}

/// Core snapshot CRUD operations.
///
/// Every persistent backend must implement these 5 methods.
pub trait SnapshotStore: Send + Sync {
    /// Save a workflow snapshot.
    ///
    /// If a snapshot with the same instance_id already exists, it should be overwritten.
    ///
    /// Takes `&mut` so backends can encode the blob without cloning the
    /// snapshot (strip task outputs in place, encode, restore) and clear
    /// any in-memory "output unflushed" marker once the write lands. The
    /// snapshot is logically unchanged on return.
    fn save_snapshot(
        &self,
        snapshot: &mut WorkflowSnapshot,
    ) -> impl Future<Output = Result<(), BackendError>> + Send;

    /// Save a single task result atomically.
    ///
    /// This is more granular than `save_snapshot` and allows concurrent task
    /// completions (e.g., in fork branches) without overwriting each other.
    fn save_task_result(
        &self,
        instance_id: &str,
        task_id: &glirulus_core::TaskId,
        output: bytes::Bytes,
    ) -> impl Future<Output = Result<(), BackendError>> + Send;

    /// Load a workflow snapshot by instance ID.
    fn load_snapshot(
        &self,
        instance_id: &str,
    ) -> impl Future<Output = Result<WorkflowSnapshot, BackendError>> + Send;

    /// Delete a workflow snapshot.
    fn delete_snapshot(
        &self,
        instance_id: &str,
    ) -> impl Future<Output = Result<(), BackendError>> + Send;

    /// List all snapshot instance IDs.
    fn list_snapshots(&self) -> impl Future<Output = Result<Vec<String>, BackendError>> + Send;

    /// List workflow summaries with bounded, cursor-paginated filtering.
    ///
    /// Ordered deterministically by `(updated_at DESC, instance_id DESC)`.
    /// Backends should override this with a server-side indexed query; the
    /// default implementation falls back to [`Self::list_snapshots`] and
    /// [`Self::load_snapshot`].
    fn list_workflows(
        &self,
        filter: WorkflowFilter,
    ) -> impl Future<Output = Result<WorkflowPage, BackendError>> + Send {
        async move {
            let ids = self.list_snapshots().await?;
            let mut summaries = Vec::with_capacity(ids.len());
            for id in ids {
                if let Ok(snap) = self.load_snapshot(&id).await {
                    summaries.push(summary_from_snapshot(&snap));
                }
            }
            paginate_workflow_summaries(summaries, &filter)
        }
    }

    /// Save a workflow snapshot only if the caller still owns `claim`.
    ///
    /// Backends that enforce claim fencing verify `(worker_id, task_id, generation)`
    /// and claim liveness before persisting, returning [`BackendError::ClaimLost`]
    /// if the lease was stolen or expired. Default delegates to [`Self::save_snapshot`].
    fn save_snapshot_fenced(
        &self,
        snapshot: &mut WorkflowSnapshot,
        _claim: &FencedTaskClaim,
    ) -> impl Future<Output = Result<(), BackendError>> + Send {
        self.save_snapshot(snapshot)
    }

    /// Save a single task result only if the caller still owns `claim`.
    ///
    /// Default delegates to [`Self::save_task_result`].
    fn save_task_result_fenced(
        &self,
        instance_id: &str,
        task_id: &glirulus_core::TaskId,
        output: bytes::Bytes,
        _claim: &FencedTaskClaim,
    ) -> impl Future<Output = Result<(), BackendError>> + Send {
        self.save_task_result(instance_id, task_id, output)
    }

    /// Atomically create a snapshot only if `snapshot.instance_id` does not
    /// already exist, returning [`CreateOutcome::Created`] or
    /// [`CreateOutcome::Existing`].
    ///
    /// Backends with native atomic upsert/lock primitives override this to
    /// eliminate check-then-act races under concurrent submissions.
    fn create_snapshot_if_absent_outcome(
        &self,
        snapshot: &mut WorkflowSnapshot,
    ) -> impl Future<Output = Result<CreateOutcome, BackendError>> + Send {
        async move {
            match self.load_snapshot(snapshot.instance_id.as_ref()).await {
                Ok(existing) => Ok(CreateOutcome::Existing {
                    definition_hash: existing.definition_hash,
                    status: SnapshotStatus::from(&existing.state),
                }),
                Err(BackendError::NotFound(_)) => {
                    self.save_snapshot(snapshot).await?;
                    Ok(CreateOutcome::Created)
                }
                Err(e) => Err(e),
            }
        }
    }
}

// ---------------------------------------------------------------------------
// SignalStore — cancel + pause via SignalKind
// ---------------------------------------------------------------------------

/// Signal storage for cancel and pause workflows.
///
/// Backends implement the 3 primitives (`store_signal`, `get_signal`,
/// `clear_signal`). The 3 composite methods (`check_and_cancel`,
/// `check_and_pause`, `unpause`) have default implementations built from
/// the primitives + `SnapshotStore`. Backends may override them for atomicity.
pub trait SignalStore: SnapshotStore {
    // --- 3 primitives (backend must implement) ---

    /// Store a signal (cancel or pause) for a workflow instance.
    fn store_signal(
        &self,
        instance_id: &str,
        kind: SignalKind,
        request: SignalRequest,
    ) -> impl Future<Output = Result<(), BackendError>> + Send;

    /// Get the pending signal of the given kind, if any.
    fn get_signal(
        &self,
        instance_id: &str,
        kind: SignalKind,
    ) -> impl Future<Output = Result<Option<SignalRequest>, BackendError>> + Send;

    /// Clear the signal of the given kind.
    fn clear_signal(
        &self,
        instance_id: &str,
        kind: SignalKind,
    ) -> impl Future<Output = Result<(), BackendError>> + Send;

    /// Send an external event to a workflow instance.
    ///
    /// Events are buffered per `(instance_id, signal_name)` in FIFO order.
    /// Sending to a nonexistent or terminal instance silently stores the event.
    fn send_event(
        &self,
        instance_id: &str,
        signal_name: &str,
        payload: bytes::Bytes,
    ) -> impl Future<Output = Result<(), BackendError>> + Send;

    /// Consume the oldest buffered event for the given signal name, if any.
    ///
    /// Returns `Some(payload)` if an event was consumed, `None` otherwise.
    fn consume_event(
        &self,
        instance_id: &str,
        signal_name: &str,
    ) -> impl Future<Output = Result<Option<bytes::Bytes>, BackendError>> + Send;

    // --- 3 composites with default impls (overridable for atomicity) ---

    /// Atomically check for cancellation and transition to cancelled state.
    ///
    /// Returns `true` if the workflow was cancelled, `false` if no cancellation
    /// was pending.
    fn check_and_cancel(
        &self,
        instance_id: &str,
        interrupted_at_task: Option<glirulus_core::TaskId>,
    ) -> impl Future<Output = Result<bool, BackendError>> + Send {
        async move {
            let Some(request) = self.get_signal(instance_id, SignalKind::Cancel).await? else {
                return Ok(false);
            };
            let mut snapshot = self.load_snapshot(instance_id).await?;
            if !snapshot.state.is_in_progress() && !snapshot.state.is_paused() {
                self.clear_signal(instance_id, SignalKind::Cancel).await?;
                return Ok(false);
            }
            snapshot.mark_cancelled(request.reason, request.requested_by, interrupted_at_task);
            self.save_snapshot(&mut snapshot).await?;
            self.clear_signal(instance_id, SignalKind::Cancel).await?;
            self.clear_signal(instance_id, SignalKind::Pause).await?;
            Ok(true)
        }
    }

    /// Atomically check for a pause request and transition to paused state.
    ///
    /// Returns `true` if the workflow was paused, `false` if no pause was pending.
    fn check_and_pause(
        &self,
        instance_id: &str,
    ) -> impl Future<Output = Result<bool, BackendError>> + Send {
        async move {
            let Some(request) = self.get_signal(instance_id, SignalKind::Pause).await? else {
                return Ok(false);
            };
            let mut snapshot = self.load_snapshot(instance_id).await?;
            if !snapshot.state.is_in_progress() {
                return Ok(false);
            }
            let pause_request: PauseRequest = request.into();
            snapshot.mark_paused(&pause_request);
            self.save_snapshot(&mut snapshot).await?;
            self.clear_signal(instance_id, SignalKind::Pause).await?;
            Ok(true)
        }
    }

    /// Transition a paused workflow back to in-progress and return the updated snapshot.
    fn unpause(
        &self,
        instance_id: &str,
    ) -> impl Future<Output = Result<WorkflowSnapshot, BackendError>> + Send {
        async move {
            let mut snapshot = self.load_snapshot(instance_id).await?;
            if !snapshot.state.is_paused() {
                let state_name = match &snapshot.state {
                    WorkflowSnapshotState::InProgress { .. } => "InProgress",
                    WorkflowSnapshotState::Completed { .. } => "Completed",
                    WorkflowSnapshotState::Failed { .. } => "Failed",
                    WorkflowSnapshotState::Cancelled { .. } => "Cancelled",
                    WorkflowSnapshotState::Paused { .. } => "Paused",
                };
                return Err(BackendError::CannotPause(format!(
                    "Workflow is not paused (current state: {state_name:?})"
                )));
            }
            snapshot.mark_unpaused();
            self.save_snapshot(&mut snapshot).await?;
            Ok(snapshot)
        }
    }
}

// ---------------------------------------------------------------------------
// TaskClaimStore — only for distributed workers
// ---------------------------------------------------------------------------

/// Task claiming for distributed multi-worker execution.
///
/// Only needed when using [`PooledWorker`](crate). Single-process backends
/// (used with `CheckpointingRunner`) do not need to implement this.
pub trait TaskClaimStore: Send + Sync {
    /// Claim a task for execution by a worker node.
    ///
    /// Returns `Ok(Some(claim))` if successful, `Ok(None)` if already claimed.
    fn claim_task(
        &self,
        instance_id: &str,
        task_id: &glirulus_core::TaskId,
        worker_id: &str,
        ttl: Option<Duration>,
    ) -> impl Future<Output = Result<Option<TaskClaim>, BackendError>> + Send;

    /// Claim a task and return its monotonic fencing generation.
    ///
    /// Default wraps [`Self::claim_task`] with generation `1`.
    fn claim_task_fenced(
        &self,
        instance_id: &str,
        task_id: &glirulus_core::TaskId,
        worker_id: &str,
        ttl: Option<Duration>,
    ) -> impl Future<Output = Result<Option<FencedTaskClaim>, BackendError>> + Send {
        async move {
            Ok(self
                .claim_task(instance_id, task_id, worker_id, ttl)
                .await?
                .map(|claim| FencedTaskClaim {
                    claim,
                    generation: 1,
                }))
        }
    }

    /// Release a task claim.
    fn release_task_claim(
        &self,
        instance_id: &str,
        task_id: &glirulus_core::TaskId,
        worker_id: &str,
    ) -> impl Future<Output = Result<(), BackendError>> + Send;

    /// Extend a task claim's expiration time.
    fn extend_task_claim(
        &self,
        instance_id: &str,
        task_id: &glirulus_core::TaskId,
        worker_id: &str,
        additional_duration: Duration,
    ) -> impl Future<Output = Result<(), BackendError>> + Send;

    /// Find available tasks across all workflow instances.
    ///
    /// `aging_interval` controls starvation prevention: lower-priority tasks
    /// that have been waiting longer than this interval effectively gain one
    /// priority level per interval elapsed. Pass `Duration::MAX` to disable aging.
    ///
    /// # Constraints
    ///
    /// `aging_interval` **must be positive** (non-zero). Implementations may
    /// divide by this value; passing zero or a negative duration can cause
    /// division-by-zero or nonsensical ordering. Implementations should
    /// defensively clamp to a minimum of 1 second, but callers must not rely
    /// on this.
    fn find_available_tasks(
        &self,
        worker_id: &str,
        limit: usize,
        aging_interval: Duration,
        worker_tags: &[String],
    ) -> impl Future<Output = Result<Vec<AvailableTask>, BackendError>> + Send;

    /// Block until a wakeup arrives or `timeout` elapses. `Some(hint)`
    /// when a producer attached one; `None` for hint-less wakeups,
    /// timeout, or backends without a notification channel.
    ///
    /// Default returns a future that never resolves (`std::future::pending`)
    /// — the worker's `interval.tick()` arm provides the cadence, so
    /// non-overriding backends keep their fixed-interval poll. Keeps
    /// `glirulus-persistence` runtime-agnostic.
    fn wait_for_wakeup(
        &self,
        _timeout: std::time::Duration,
    ) -> impl Future<Output = Result<Option<TaskWakeupHint>, BackendError>> + Send {
        async move {
            std::future::pending::<Option<TaskWakeupHint>>().await;
            Ok(None)
        }
    }

    /// Resolve a wakeup hint into a claimable [`AvailableTask`], or
    /// `None` if the snapshot moved on / is claim-blocked / signal-blocked.
    /// Does NOT claim — the caller runs the normal claim+execute pipeline.
    /// Default returns `None`; backends opt in for the targeted lookup.
    fn find_hinted_task(
        &self,
        _hint: &TaskWakeupHint,
    ) -> impl Future<Output = Result<Option<AvailableTask>, BackendError>> + Send {
        async move { Ok(None) }
    }
}

// ---------------------------------------------------------------------------
// TaskResultStore — opt-in, like TaskClaimStore
// ---------------------------------------------------------------------------

/// Read-only access to individual task results from a workflow instance.
///
/// This trait allows retrieving completed task outputs (intermediate step
/// results) without loading the full snapshot. For in-progress, cancelled, or
/// paused workflows the results come straight from the current snapshot. For
/// completed or failed workflows the results are recovered from history (e.g.
/// the Postgres snapshot history table) or from an in-memory cache.
///
/// Implementations must also implement [`SnapshotStore`] because the current
/// snapshot is the primary source of truth for non-terminal states.
pub trait TaskResultStore: SnapshotStore {
    /// Load a single task result by task ID.
    ///
    /// Returns `Ok(Some(bytes))` if the task completed, `Ok(None)` if the task
    /// was never executed or is not found, and `Err` on I/O failure.
    fn load_task_result(
        &self,
        instance_id: &str,
        task_id: &glirulus_core::TaskId,
    ) -> impl Future<Output = Result<Option<bytes::Bytes>, BackendError>> + Send;
}

// ---------------------------------------------------------------------------
// PersistentBackend — supertrait + blanket impl
// ---------------------------------------------------------------------------

/// Supertrait combining [`SnapshotStore`] and [`SignalStore`].
///
/// This is the bound used by `CheckpointingRunner` and most of the runtime.
/// It is blanket-implemented for any type that implements both sub-traits,
/// so backends never need to implement it directly.
pub trait PersistentBackend: SnapshotStore + SignalStore {}

impl<T: SnapshotStore + SignalStore> PersistentBackend for T {}

// Re-export Future so the trait method return types resolve.
use std::future::Future;
