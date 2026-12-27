#![allow(clippy::unwrap_used, clippy::expect_used)]

use bytes::Bytes;
use chrono::Duration;
use glirulus_core::snapshot::{ExecutionPosition, SignalKind, SignalRequest, WorkflowSnapshot};
use glirulus_persistence::{
    BackendError, SignalStore, SnapshotStore, TaskClaimStore, TaskResultStore,
};
use glirulus_postgres::PostgresBackend;
use glirulus_runtime::serialization::JsonCodec;
use sqlx::{PgPool, Row};
use testcontainers::ImageExt;
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::postgres::Postgres;

/// Minimum supported PostgreSQL version.
///
/// The schema requires `ALTER TABLE … ADD COLUMN IF NOT EXISTS` (9.6+) and
/// `INSERT … ON CONFLICT DO UPDATE` (9.5+). We set the floor at PostgreSQL 13,
/// as the backend compatibility floor.
const MIN_PG_VERSION: &str = "13-alpine";

/// Default PostgreSQL version used by most tests.
const DEFAULT_PG_VERSION: &str = "18-alpine";

fn postgres_image(tag: &str) -> testcontainers::ContainerRequest<Postgres> {
    let image = Postgres::default().with_tag(tag);
    // The standalone check runner removes only its labeled containers on timeout.
    match std::env::var("GLIRULUS_TEST_RUN_ID") {
        Ok(run_id) if !run_id.is_empty() => image.with_label("org.glirulus.check-run", run_id),
        _ => image,
    }
}

async fn setup_with(
    tag: &str,
) -> (
    testcontainers::ContainerAsync<Postgres>,
    PostgresBackend<JsonCodec>,
) {
    let (container, backend, _pool) = setup_with_pool(tag).await;
    (container, backend)
}

async fn setup_with_pool(
    tag: &str,
) -> (
    testcontainers::ContainerAsync<Postgres>,
    PostgresBackend<JsonCodec>,
    PgPool,
) {
    let container = postgres_image(tag).start().await.unwrap();
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    let url = format!("postgresql://postgres:postgres@127.0.0.1:{port}/postgres");
    let pool = PgPool::connect(&url).await.unwrap();
    let backend = PostgresBackend::<JsonCodec>::connect_with(pool.clone())
        .await
        .unwrap();
    (container, backend, pool)
}

async fn setup() -> (
    testcontainers::ContainerAsync<Postgres>,
    PostgresBackend<JsonCodec>,
) {
    setup_with(DEFAULT_PG_VERSION).await
}

/// Seed an `InProgress` snapshot for `instance_id` parked at `task_id`
/// so claim/extend/release tests have a row for the UPDATE to match.
async fn seed_snapshot_at_task(
    backend: &PostgresBackend<JsonCodec>,
    instance_id: &str,
    task_id: &glirulus_core::TaskId,
) {
    let mut snapshot = WorkflowSnapshot::new(instance_id, "test-hash".into());
    snapshot.update_position(ExecutionPosition::AtTask { task_id: *task_id });
    backend.save_snapshot(&mut snapshot).await.unwrap();
}

// ─── SnapshotStore ───────────────────────────────────────────────────────────

#[tokio::test]
async fn save_and_load_snapshot() {
    let (_c, backend) = setup().await;
    let mut snapshot = WorkflowSnapshot::new("test-1", "hash-1".into());

    backend.save_snapshot(&mut snapshot).await.unwrap();
    let loaded = backend.load_snapshot("test-1").await.unwrap();

    assert_eq!(&*loaded.instance_id, "test-1");
    assert_eq!(
        loaded.definition_hash,
        glirulus_core::DefinitionHash::from("hash-1")
    );
    assert!(loaded.state.is_in_progress());
}

#[tokio::test]
async fn load_not_found() {
    let (_c, backend) = setup().await;
    let result = backend.load_snapshot("nonexistent").await;
    assert!(matches!(result, Err(BackendError::NotFound(_))));
}

#[tokio::test]
async fn save_snapshot_overwrites() {
    let (_c, backend) = setup().await;
    let mut snapshot = WorkflowSnapshot::new("test-1", "hash-1".into());
    backend.save_snapshot(&mut snapshot).await.unwrap();

    snapshot.update_position(ExecutionPosition::AtTask {
        task_id: glirulus_core::TaskId::from("step-2"),
    });
    backend.save_snapshot(&mut snapshot).await.unwrap();

    let loaded = backend.load_snapshot("test-1").await.unwrap();
    match &loaded.state {
        glirulus_core::snapshot::WorkflowSnapshotState::InProgress { position, .. } => {
            match position {
                ExecutionPosition::AtTask { task_id } => {
                    assert_eq!(*task_id, glirulus_core::TaskId::from("step-2"))
                }
                other => panic!("expected AtTask, got {other:?}"),
            }
        }
        other => panic!("expected InProgress, got {other:?}"),
    }
}

/// Terminal states are final: a stale `save_snapshot` carrying a non-terminal
/// state must NOT resurrect a Completed/Failed/Cancelled row back to InProgress.
///
/// This guards the lost-update race where two executors advance the same
/// instance (e.g. a worker and a manual `resume_workflow` poll loop). One
/// completes the workflow; the other, advancing from an out-of-date in-memory
/// base, then writes a position-only `InProgress` snapshot. Without the guard
/// that stale write overwrites the terminal row and `status()` reads
/// `in_progress` for a workflow that already finished.
#[tokio::test]
async fn save_snapshot_does_not_resurrect_terminal_state() {
    use glirulus_core::snapshot::WorkflowSnapshotState;

    let (_c, backend) = setup().await;

    // Reach Completed (as the winning executor would).
    let mut snapshot = WorkflowSnapshot::new("test-terminal", "hash-1".into());
    backend.save_snapshot(&mut snapshot).await.unwrap();
    snapshot.state = WorkflowSnapshotState::Completed {
        final_output: Bytes::from_static(b"42"),
    };
    backend.save_snapshot(&mut snapshot).await.unwrap();

    // A stale executor writes a non-terminal, position-only snapshot.
    let mut stale = WorkflowSnapshot::new("test-terminal", "hash-1".into());
    stale.update_position(ExecutionPosition::AtTask {
        task_id: glirulus_core::TaskId::from("step-2"),
    });
    let err = backend.save_snapshot(&mut stale).await.unwrap_err();
    assert!(
        err.to_string().contains("terminal"),
        "expected explicit rejection on terminal overwrite, got: {err}"
    );

    // The terminal state must survive.
    let loaded = backend.load_snapshot("test-terminal").await.unwrap();
    match &loaded.state {
        WorkflowSnapshotState::Completed { final_output } => {
            assert_eq!(final_output.as_ref(), b"42");
        }
        other => panic!("stale save resurrected terminal state: {other:?}"),
    }
}

#[tokio::test]
async fn delete_snapshot() {
    let (_c, backend) = setup().await;
    let mut snapshot = WorkflowSnapshot::new("test-1", "hash-1".into());
    backend.save_snapshot(&mut snapshot).await.unwrap();

    backend.delete_snapshot("test-1").await.unwrap();
    let result = backend.load_snapshot("test-1").await;
    assert!(matches!(result, Err(BackendError::NotFound(_))));
}

#[tokio::test]
async fn delete_not_found() {
    let (_c, backend) = setup().await;
    let result = backend.delete_snapshot("nonexistent").await;
    assert!(matches!(result, Err(BackendError::NotFound(_))));
}

#[tokio::test]
async fn list_snapshots() {
    let (_c, backend) = setup().await;

    backend
        .save_snapshot(&mut WorkflowSnapshot::new("wf-1", "h".into()))
        .await
        .unwrap();
    backend
        .save_snapshot(&mut WorkflowSnapshot::new("wf-2", "h".into()))
        .await
        .unwrap();

    let mut list = backend.list_snapshots().await.unwrap();
    list.sort();
    assert_eq!(list, vec!["wf-1".to_string(), "wf-2".to_string()]);
}

#[tokio::test]
async fn save_task_result() {
    let (_c, backend) = setup().await;
    let mut snapshot = WorkflowSnapshot::new("wf-1", "hash-1".into());
    snapshot.update_position(ExecutionPosition::AtTask {
        task_id: glirulus_core::TaskId::from("task-1"),
    });
    backend.save_snapshot(&mut snapshot).await.unwrap();

    backend
        .save_task_result(
            "wf-1",
            &glirulus_core::TaskId::from("task-1"),
            Bytes::from(r#""done"#),
        )
        .await
        .unwrap();

    let loaded = backend.load_snapshot("wf-1").await.unwrap();
    let result = loaded.get_task_result(&glirulus_core::TaskId::from("task-1"));
    assert!(result.is_some());
    assert_eq!(result.unwrap().output, Bytes::from(r#""done"#));
}

/// Canonical-history contract: new saves must leave `snapshots.data` NULL
/// while history accumulates one row per version, each carrying a
/// `data_hash` equal to SHA-256 of the encoded blob. Loads must still
/// round-trip the snapshot through the history JOIN.
#[tokio::test]
async fn history_is_canonical_data_column_stays_null() {
    use sha2::{Digest, Sha256};

    let (_c, backend, pool) = setup_with_pool(DEFAULT_PG_VERSION).await;

    // Save once (creates version 1), then complete a task (creates
    // version 2 via save_task_result). Both writes must land in history
    // and leave snapshots.data NULL.
    let task_id = glirulus_core::TaskId::from("task-can");
    let mut snapshot = WorkflowSnapshot::new("wf-can", "hash-can".into());
    snapshot.update_position(ExecutionPosition::AtTask { task_id });
    backend.save_snapshot(&mut snapshot).await.unwrap();
    backend
        .save_task_result("wf-can", &task_id, Bytes::from_static(b"first-result"))
        .await
        .unwrap();

    let snap: (Option<Vec<u8>>, i64, Option<Vec<u8>>) = sqlx::query_as(
        "SELECT data, history_version, data_hash
         FROM sayiir_workflow_snapshots WHERE instance_id = $1",
    )
    .bind("wf-can")
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(
        snap.0.is_none(),
        "snapshots.data must stay NULL on new saves; got {:?}",
        snap.0,
    );
    assert_eq!(snap.1, 2, "history_version should advance per save");
    let snap_hash = snap.2.expect("snapshots.data_hash must be populated");

    // Both history rows carry the encoded blob and matching SHA-256.
    let history: Vec<(i64, Vec<u8>, Vec<u8>)> = sqlx::query_as(
        "SELECT version, data, data_hash
         FROM sayiir_workflow_snapshot_history
         WHERE instance_id = $1
         ORDER BY version",
    )
    .bind("wf-can")
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(history.len(), 2);
    for (version, data, hash) in &history {
        let expected: [u8; 32] = Sha256::digest(data).into();
        assert_eq!(hash.as_slice(), expected.as_slice(), "version {version}");
    }

    // snapshots.data_hash mirrors the latest history row's hash.
    let (_, _, latest_hash) = history.last().unwrap();
    assert_eq!(snap_hash.as_slice(), latest_hash.as_slice());

    // Round-trip through the JOIN'd load path.
    let loaded = backend.load_snapshot("wf-can").await.unwrap();
    assert_eq!(
        loaded.get_task_result(&task_id).unwrap().output,
        Bytes::from_static(b"first-result"),
    );
}

/// End-to-end: persisted blobs carry the v1 durable envelope, and a load of a
/// de-framed (pre-1.0-shaped) blob is rejected with a clear error. This proves
/// the framing is applied through the real `save_snapshot` path, not just in
/// the unit tests.
#[tokio::test]
async fn stored_blob_carries_v1_envelope_and_legacy_is_rejected() {
    use glirulus_core::snapshot_format::{CodecId, SNAPSHOT_FORMAT_VERSION, SNAPSHOT_MAGIC};

    let (_c, backend, pool) = setup_with_pool(DEFAULT_PG_VERSION).await;

    let task_id = glirulus_core::TaskId::from("task-env");
    let mut snapshot = WorkflowSnapshot::new("wf-env", "hash-env".into());
    snapshot.update_position(ExecutionPosition::AtTask { task_id });
    backend.save_snapshot(&mut snapshot).await.unwrap();

    // The raw blob in the canonical history store begins with the 6-byte header.
    let (data,): (Vec<u8>,) = sqlx::query_as(
        "SELECT data FROM sayiir_workflow_snapshot_history
         WHERE instance_id = $1 ORDER BY version DESC LIMIT 1",
    )
    .bind("wf-env")
    .fetch_one(&pool)
    .await
    .unwrap();

    assert!(
        data.len() >= 6,
        "blob too short for the 6-byte envelope header: {} bytes",
        data.len()
    );
    assert_eq!(&data[0..4], &SNAPSHOT_MAGIC, "magic prefix");
    assert_eq!(data[4], SNAPSHOT_FORMAT_VERSION, "format version");
    assert_eq!(data[5], CodecId::Json.as_u8(), "codec id (json)");

    // Simulate a pre-1.0 blob by stripping the envelope, then confirm the
    // load path refuses it with the "missing magic" guidance.
    sqlx::query(
        "UPDATE sayiir_workflow_snapshot_history SET data = substring(data FROM 7)
         WHERE instance_id = $1",
    )
    .bind("wf-env")
    .execute(&pool)
    .await
    .unwrap();

    let err = backend.load_snapshot("wf-env").await.unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("pre-1.0") && msg.contains("drain"),
        "expected pre-1.0 drain guidance, got: {msg}"
    );
}

/// Dual-write: save_task_result must persist the output bytes into the
/// `sayiir_workflow_tasks.output` column in addition to the snapshot's
/// `completed_tasks` map. Once the cutover lands and the map is removed
/// from the blob, this column becomes the canonical source — this test
/// pins the contract that gets us there.
#[tokio::test]
async fn save_task_result_dual_writes_output_column() {
    let (_c, backend, pool) = setup_with_pool(DEFAULT_PG_VERSION).await;
    let task_id = glirulus_core::TaskId::from("task-dw");
    let mut snapshot = WorkflowSnapshot::new("wf-dw", "hash-dw".into());
    snapshot.update_position(ExecutionPosition::AtTask { task_id });
    backend.save_snapshot(&mut snapshot).await.unwrap();

    let payload = Bytes::from_static(b"\x00\x01\x02hello");
    backend
        .save_task_result("wf-dw", &task_id, payload.clone())
        .await
        .unwrap();

    let row: (Option<Vec<u8>>,) = sqlx::query_as(
        "SELECT output FROM sayiir_workflow_tasks WHERE instance_id = $1 AND task_id = $2",
    )
    .bind("wf-dw")
    .bind(task_id.as_bytes().as_slice())
    .fetch_one(&pool)
    .await
    .unwrap();
    let stored = row
        .0
        .expect("output column should be populated by dual-write");
    assert_eq!(stored.as_slice(), payload.as_ref());

    // The snapshot blob must still carry the result during the dual-write
    // phase — read paths haven't migrated yet.
    let loaded = backend.load_snapshot("wf-dw").await.unwrap();
    assert_eq!(loaded.get_task_result(&task_id).unwrap().output, payload,);
}

// ─── SignalStore ─────────────────────────────────────────────────────────────

#[tokio::test]
async fn store_and_get_cancel_signal() {
    let (_c, backend) = setup().await;
    let mut snapshot = WorkflowSnapshot::new("wf-1", "hash-1".into());
    backend.save_snapshot(&mut snapshot).await.unwrap();

    backend
        .store_signal(
            "wf-1",
            SignalKind::Cancel,
            SignalRequest::new(Some("timeout".into()), Some("system".into())),
        )
        .await
        .unwrap();

    let signal = backend
        .get_signal("wf-1", SignalKind::Cancel)
        .await
        .unwrap();
    assert!(signal.is_some());
    let signal = signal.unwrap();
    assert_eq!(signal.reason, Some("timeout".into()));
    assert_eq!(signal.requested_by, Some("system".into()));
}

#[tokio::test]
async fn store_signal_on_nonexistent_workflow() {
    let (_c, backend) = setup().await;
    let result = backend
        .store_signal(
            "nonexistent",
            SignalKind::Cancel,
            SignalRequest::new(None, None),
        )
        .await;
    assert!(matches!(result, Err(BackendError::NotFound(_))));
}

#[tokio::test]
async fn store_cancel_on_completed_workflow() {
    let (_c, backend) = setup().await;
    let mut snapshot = WorkflowSnapshot::new("wf-1", "hash-1".into());
    snapshot.mark_completed(Bytes::from("result"));
    backend.save_snapshot(&mut snapshot).await.unwrap();

    let result = backend
        .store_signal("wf-1", SignalKind::Cancel, SignalRequest::new(None, None))
        .await;
    assert!(matches!(result, Err(BackendError::CannotCancel(_))));
}

#[tokio::test]
async fn store_pause_on_completed_workflow() {
    let (_c, backend) = setup().await;
    let mut snapshot = WorkflowSnapshot::new("wf-1", "hash-1".into());
    snapshot.mark_completed(Bytes::from("result"));
    backend.save_snapshot(&mut snapshot).await.unwrap();

    let result = backend
        .store_signal("wf-1", SignalKind::Pause, SignalRequest::new(None, None))
        .await;
    assert!(matches!(result, Err(BackendError::CannotPause(_))));
}

#[tokio::test]
async fn clear_signal() {
    let (_c, backend) = setup().await;
    let mut snapshot = WorkflowSnapshot::new("wf-1", "hash-1".into());
    backend.save_snapshot(&mut snapshot).await.unwrap();

    backend
        .store_signal(
            "wf-1",
            SignalKind::Cancel,
            SignalRequest::new(Some("test".into()), None),
        )
        .await
        .unwrap();

    backend
        .clear_signal("wf-1", SignalKind::Cancel)
        .await
        .unwrap();

    let signal = backend
        .get_signal("wf-1", SignalKind::Cancel)
        .await
        .unwrap();
    assert!(signal.is_none());
}

#[tokio::test]
async fn get_signal_returns_none_when_absent() {
    let (_c, backend) = setup().await;
    let signal = backend
        .get_signal("wf-1", SignalKind::Cancel)
        .await
        .unwrap();
    assert!(signal.is_none());
}

// ─── Composite signal operations ─────────────────────────────────────────────

#[tokio::test]
async fn check_and_cancel_success() {
    let (_c, backend) = setup().await;
    let mut snapshot = WorkflowSnapshot::new("wf-1", "hash-1".into());
    backend.save_snapshot(&mut snapshot).await.unwrap();

    backend
        .store_signal(
            "wf-1",
            SignalKind::Cancel,
            SignalRequest::new(Some("timeout".into()), Some("system".into())),
        )
        .await
        .unwrap();

    let cancelled = backend
        .check_and_cancel("wf-1", Some(glirulus_core::TaskId::from("task-1")))
        .await
        .unwrap();
    assert!(cancelled);

    let loaded = backend.load_snapshot("wf-1").await.unwrap();
    assert!(loaded.state.is_cancelled());

    let (reason, by) = loaded.state.cancellation_details().unwrap();
    assert_eq!(reason, Some("timeout".into()));
    assert_eq!(by, Some("system".into()));

    // Signal should be cleared
    let signal = backend
        .get_signal("wf-1", SignalKind::Cancel)
        .await
        .unwrap();
    assert!(signal.is_none());
}

#[tokio::test]
async fn check_and_cancel_no_signal() {
    let (_c, backend) = setup().await;
    let mut snapshot = WorkflowSnapshot::new("wf-1", "hash-1".into());
    backend.save_snapshot(&mut snapshot).await.unwrap();

    let cancelled = backend.check_and_cancel("wf-1", None).await.unwrap();
    assert!(!cancelled);

    let loaded = backend.load_snapshot("wf-1").await.unwrap();
    assert!(loaded.state.is_in_progress());
}

#[tokio::test]
async fn check_and_pause_success() {
    let (_c, backend) = setup().await;
    let mut snapshot = WorkflowSnapshot::new("wf-1", "hash-1".into());
    backend.save_snapshot(&mut snapshot).await.unwrap();

    backend
        .store_signal(
            "wf-1",
            SignalKind::Pause,
            SignalRequest::new(Some("maintenance".into()), Some("ops".into())),
        )
        .await
        .unwrap();

    let paused = backend.check_and_pause("wf-1").await.unwrap();
    assert!(paused);

    let loaded = backend.load_snapshot("wf-1").await.unwrap();
    assert!(loaded.state.is_paused());

    let (reason, by) = loaded.state.pause_details().unwrap();
    assert_eq!(reason, Some("maintenance".into()));
    assert_eq!(by, Some("ops".into()));
}

#[tokio::test]
async fn unpause_success() {
    let (_c, backend) = setup().await;
    let mut snapshot = WorkflowSnapshot::new("wf-1", "hash-1".into());
    backend.save_snapshot(&mut snapshot).await.unwrap();

    // Pause it first
    backend
        .store_signal(
            "wf-1",
            SignalKind::Pause,
            SignalRequest::new(Some("maintenance".into()), None),
        )
        .await
        .unwrap();
    backend.check_and_pause("wf-1").await.unwrap();

    // Unpause
    let unpaused = backend.unpause("wf-1").await.unwrap();
    assert!(unpaused.state.is_in_progress());

    let loaded = backend.load_snapshot("wf-1").await.unwrap();
    assert!(loaded.state.is_in_progress());
}

// ─── TaskClaimStore ──────────────────────────────────────────────────────────

#[tokio::test]
async fn claim_task_success() {
    let (_c, backend) = setup().await;
    seed_snapshot_at_task(&backend, "wf-1", &glirulus_core::TaskId::from("task-1")).await;

    let claim = backend
        .claim_task(
            "wf-1",
            &glirulus_core::TaskId::from("task-1"),
            "worker-1",
            Some(Duration::seconds(300)),
        )
        .await
        .unwrap();

    assert!(claim.is_some());
    let claim = claim.unwrap();
    assert_eq!(&*claim.instance_id, "wf-1");
    assert_eq!(claim.task_id, glirulus_core::TaskId::from("task-1"));
    assert_eq!(claim.worker_id, "worker-1");
    assert!(claim.expires_at.is_some());
}

#[tokio::test]
async fn claim_task_already_claimed() {
    let (_c, backend) = setup().await;
    seed_snapshot_at_task(&backend, "wf-1", &glirulus_core::TaskId::from("task-1")).await;

    let claim1 = backend
        .claim_task(
            "wf-1",
            &glirulus_core::TaskId::from("task-1"),
            "worker-1",
            Some(Duration::seconds(300)),
        )
        .await
        .unwrap();
    assert!(claim1.is_some());

    // Second claim by different worker should fail
    let claim2 = backend
        .claim_task(
            "wf-1",
            &glirulus_core::TaskId::from("task-1"),
            "worker-2",
            Some(Duration::seconds(300)),
        )
        .await
        .unwrap();
    assert!(claim2.is_none());
}

#[tokio::test]
async fn claim_task_expired_claim_replaced() {
    let (_c, backend) = setup().await;
    seed_snapshot_at_task(&backend, "wf-1", &glirulus_core::TaskId::from("task-1")).await;

    // Claim with 1-second TTL then wait for it to expire
    backend
        .claim_task(
            "wf-1",
            &glirulus_core::TaskId::from("task-1"),
            "worker-1",
            Some(Duration::seconds(1)),
        )
        .await
        .unwrap();

    tokio::time::sleep(std::time::Duration::from_secs(2)).await;

    // Second claim should succeed because first is expired
    let claim2 = backend
        .claim_task(
            "wf-1",
            &glirulus_core::TaskId::from("task-1"),
            "worker-2",
            Some(Duration::seconds(300)),
        )
        .await
        .unwrap();
    assert!(claim2.is_some());
    assert_eq!(claim2.unwrap().worker_id, "worker-2");
}

#[tokio::test]
async fn claim_task_no_ttl() {
    let (_c, backend) = setup().await;
    seed_snapshot_at_task(&backend, "wf-1", &glirulus_core::TaskId::from("task-1")).await;

    let claim = backend
        .claim_task(
            "wf-1",
            &glirulus_core::TaskId::from("task-1"),
            "worker-1",
            None,
        )
        .await
        .unwrap();

    assert!(claim.is_some());
    let claim = claim.unwrap();
    assert!(claim.expires_at.is_none());
    assert!(!claim.is_expired());
}

#[tokio::test]
async fn release_task_claim() {
    let (_c, backend) = setup().await;
    seed_snapshot_at_task(&backend, "wf-1", &glirulus_core::TaskId::from("task-1")).await;

    backend
        .claim_task(
            "wf-1",
            &glirulus_core::TaskId::from("task-1"),
            "worker-1",
            Some(Duration::seconds(300)),
        )
        .await
        .unwrap();

    backend
        .release_task_claim("wf-1", &glirulus_core::TaskId::from("task-1"), "worker-1")
        .await
        .unwrap();

    // Can claim again after release
    let claim = backend
        .claim_task(
            "wf-1",
            &glirulus_core::TaskId::from("task-1"),
            "worker-2",
            Some(Duration::seconds(300)),
        )
        .await
        .unwrap();
    assert!(claim.is_some());
}

#[tokio::test]
async fn release_task_claim_wrong_worker() {
    let (_c, backend) = setup().await;
    seed_snapshot_at_task(&backend, "wf-1", &glirulus_core::TaskId::from("task-1")).await;

    backend
        .claim_task(
            "wf-1",
            &glirulus_core::TaskId::from("task-1"),
            "worker-1",
            Some(Duration::seconds(300)),
        )
        .await
        .unwrap();

    let result = backend
        .release_task_claim("wf-1", &glirulus_core::TaskId::from("task-1"), "worker-2")
        .await;
    assert!(matches!(result, Err(BackendError::Backend(_))));
}

#[tokio::test]
async fn extend_task_claim() {
    let (_c, backend, pool) = setup_with_pool(DEFAULT_PG_VERSION).await;
    seed_snapshot_at_task(&backend, "wf-1", &glirulus_core::TaskId::from("task-1")).await;

    let claim = backend
        .claim_task(
            "wf-1",
            &glirulus_core::TaskId::from("task-1"),
            "worker-1",
            Some(Duration::seconds(10)),
        )
        .await
        .unwrap()
        .unwrap();
    let original_expiry_secs = claim.expires_at.unwrap();

    backend
        .extend_task_claim(
            "wf-1",
            &glirulus_core::TaskId::from("task-1"),
            "worker-1",
            Duration::seconds(300),
        )
        .await
        .unwrap();

    // Read the column directly: a "still held" reclaim probe would
    // pass even if extend was a silent no-op (the original 10s TTL
    // hasn't elapsed yet), so check the actual expiration moved by
    // ~the additional duration.
    let (claim_owner, claim_expires_at): (Option<String>, Option<chrono::DateTime<chrono::Utc>>) =
        sqlx::query_as(
            "SELECT worker_id, expires_at
         FROM sayiir_workflow_claims WHERE instance_id = $1",
        )
        .bind("wf-1")
        .fetch_one(&pool)
        .await
        .unwrap();

    assert_eq!(claim_owner.as_deref(), Some("worker-1"));
    let now_secs = chrono::Utc::now().timestamp().cast_unsigned();
    let new_expiry_secs = claim_expires_at.unwrap().timestamp().cast_unsigned();
    assert!(
        new_expiry_secs > original_expiry_secs,
        "extend should move expires_at forward beyond initial 10s TTL"
    );
    assert!(
        new_expiry_secs <= now_secs + 302,
        "extend must set now() + ttl rather than additive expires_at + ttl"
    );
}

#[tokio::test]
async fn extend_task_claim_wrong_worker() {
    let (_c, backend) = setup().await;
    seed_snapshot_at_task(&backend, "wf-1", &glirulus_core::TaskId::from("task-1")).await;

    backend
        .claim_task(
            "wf-1",
            &glirulus_core::TaskId::from("task-1"),
            "worker-1",
            Some(Duration::seconds(300)),
        )
        .await
        .unwrap();

    let result = backend
        .extend_task_claim(
            "wf-1",
            &glirulus_core::TaskId::from("task-1"),
            "worker-2",
            Duration::seconds(300),
        )
        .await;
    assert!(matches!(result, Err(BackendError::ClaimLost(_))));
}

#[tokio::test]
async fn find_available_tasks_basic() {
    let (_c, backend) = setup().await;

    let mut snapshot =
        WorkflowSnapshot::with_initial_input("wf-1", "hash-1".into(), Bytes::from(r#""input"#));
    snapshot.update_position(ExecutionPosition::AtTask {
        task_id: glirulus_core::TaskId::from("task-1"),
    });
    backend.save_snapshot(&mut snapshot).await.unwrap();

    let tasks = backend
        .find_available_tasks("worker-1", 10, chrono::Duration::seconds(300), &[])
        .await
        .unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(&*tasks[0].instance_id, "wf-1");
    assert_eq!(tasks[0].task_id, glirulus_core::TaskId::from("task-1"));
}

#[tokio::test]
async fn find_available_tasks_skips_cancelled() {
    let (_c, backend) = setup().await;

    // Workflow 1: in-progress with pending cancel signal
    let mut snapshot1 =
        WorkflowSnapshot::with_initial_input("wf-1", "hash-1".into(), Bytes::from(r#""input"#));
    snapshot1.update_position(ExecutionPosition::AtTask {
        task_id: glirulus_core::TaskId::from("task-1"),
    });
    backend.save_snapshot(&mut snapshot1).await.unwrap();
    backend
        .store_signal("wf-1", SignalKind::Cancel, SignalRequest::new(None, None))
        .await
        .unwrap();

    // Workflow 2: in-progress, no signals
    let mut snapshot2 =
        WorkflowSnapshot::with_initial_input("wf-2", "hash-1".into(), Bytes::from(r#""input"#));
    snapshot2.update_position(ExecutionPosition::AtTask {
        task_id: glirulus_core::TaskId::from("task-2"),
    });
    backend.save_snapshot(&mut snapshot2).await.unwrap();

    let tasks = backend
        .find_available_tasks("worker-1", 10, chrono::Duration::seconds(300), &[])
        .await
        .unwrap();
    assert!(!tasks.iter().any(|t| &*t.instance_id == "wf-1"));
    assert!(tasks.iter().any(|t| &*t.instance_id == "wf-2"));
}

#[tokio::test]
async fn find_available_tasks_skips_completed() {
    let (_c, backend) = setup().await;

    let mut snapshot = WorkflowSnapshot::new("wf-1", "hash-1".into());
    snapshot.mark_completed(Bytes::from("done"));
    backend.save_snapshot(&mut snapshot).await.unwrap();

    let tasks = backend
        .find_available_tasks("worker-1", 10, chrono::Duration::seconds(300), &[])
        .await
        .unwrap();
    assert!(tasks.is_empty());
}

// ─── Worker affinity (task tags) ─────────────────────────────────────────────

#[tokio::test]
async fn find_available_tasks_filters_by_worker_tags() {
    let (_c, backend) = setup().await;

    // Task tagged ["gpu"]
    let mut snap1 =
        WorkflowSnapshot::with_initial_input("wf-gpu", "h1".into(), Bytes::from(r#""1"#));
    snap1.update_position(ExecutionPosition::AtTask {
        task_id: glirulus_core::TaskId::from("t1"),
    });
    snap1.task_tags = vec!["gpu".into()];
    backend.save_snapshot(&mut snap1).await.unwrap();

    // Task tagged ["cpu"]
    let mut snap2 =
        WorkflowSnapshot::with_initial_input("wf-cpu", "h1".into(), Bytes::from(r#""2"#));
    snap2.update_position(ExecutionPosition::AtTask {
        task_id: glirulus_core::TaskId::from("t2"),
    });
    snap2.task_tags = vec!["cpu".into()];
    backend.save_snapshot(&mut snap2).await.unwrap();

    // Worker with ["gpu"] should only see the gpu task
    let tasks = backend
        .find_available_tasks("w1", 10, Duration::seconds(300), &["gpu".into()])
        .await
        .unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(&*tasks[0].instance_id, "wf-gpu");
}

#[tokio::test]
async fn find_available_tasks_untagged_worker_accepts_all() {
    let (_c, backend) = setup().await;

    let mut snap1 =
        WorkflowSnapshot::with_initial_input("wf-tagged", "h1".into(), Bytes::from(r#""1"#));
    snap1.update_position(ExecutionPosition::AtTask {
        task_id: glirulus_core::TaskId::from("t1"),
    });
    snap1.task_tags = vec!["gpu".into()];
    backend.save_snapshot(&mut snap1).await.unwrap();

    let mut snap2 =
        WorkflowSnapshot::with_initial_input("wf-plain", "h1".into(), Bytes::from(r#""2"#));
    snap2.update_position(ExecutionPosition::AtTask {
        task_id: glirulus_core::TaskId::from("t2"),
    });
    backend.save_snapshot(&mut snap2).await.unwrap();

    // Untagged worker should see both
    let tasks = backend
        .find_available_tasks("w1", 10, Duration::seconds(300), &[])
        .await
        .unwrap();
    assert_eq!(tasks.len(), 2);
}

#[tokio::test]
async fn find_available_tasks_untagged_tasks_accepted_by_tagged_worker() {
    let (_c, backend) = setup().await;

    // Untagged task
    let mut snap =
        WorkflowSnapshot::with_initial_input("wf-plain", "h1".into(), Bytes::from(r#""1"#));
    snap.update_position(ExecutionPosition::AtTask {
        task_id: glirulus_core::TaskId::from("t1"),
    });
    backend.save_snapshot(&mut snap).await.unwrap();

    // Tagged worker should still pick up untagged tasks
    let tasks = backend
        .find_available_tasks("w1", 10, Duration::seconds(300), &["gpu".into()])
        .await
        .unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(&*tasks[0].instance_id, "wf-plain");
}

#[tokio::test]
async fn find_available_tasks_multi_tag_subset() {
    let (_c, backend) = setup().await;

    // Task requiring ["gpu", "cuda"]
    let mut snap1 =
        WorkflowSnapshot::with_initial_input("wf-multi", "h1".into(), Bytes::from(r#""1"#));
    snap1.update_position(ExecutionPosition::AtTask {
        task_id: glirulus_core::TaskId::from("t1"),
    });
    snap1.task_tags = vec!["gpu".into(), "cuda".into()];
    backend.save_snapshot(&mut snap1).await.unwrap();

    // Task requiring only ["gpu"]
    let mut snap2 =
        WorkflowSnapshot::with_initial_input("wf-single", "h1".into(), Bytes::from(r#""2"#));
    snap2.update_position(ExecutionPosition::AtTask {
        task_id: glirulus_core::TaskId::from("t2"),
    });
    snap2.task_tags = vec!["gpu".into()];
    backend.save_snapshot(&mut snap2).await.unwrap();

    // Worker with ["gpu"] cannot run ["gpu","cuda"] (not a superset), but can run ["gpu"]
    let tasks = backend
        .find_available_tasks("w1", 10, Duration::seconds(300), &["gpu".into()])
        .await
        .unwrap();
    assert_eq!(tasks.len(), 1);
    assert_eq!(&*tasks[0].instance_id, "wf-single");

    // Worker with ["gpu","cuda","fast"] can run both (superset of both)
    let tasks = backend
        .find_available_tasks(
            "w2",
            10,
            Duration::seconds(300),
            &["gpu".into(), "cuda".into(), "fast".into()],
        )
        .await
        .unwrap();
    assert_eq!(tasks.len(), 2);
}

#[tokio::test]
async fn find_available_tasks_tags_persist_through_save_load() {
    let (_c, backend) = setup().await;

    let mut snap =
        WorkflowSnapshot::with_initial_input("wf-persist", "h1".into(), Bytes::from(r#""1"#));
    snap.update_position(ExecutionPosition::AtTask {
        task_id: glirulus_core::TaskId::from("t1"),
    });
    snap.task_tags = vec!["gpu".into(), "cuda".into()];
    backend.save_snapshot(&mut snap).await.unwrap();

    // Load and verify tags survived the roundtrip
    let loaded = backend.load_snapshot("wf-persist").await.unwrap();
    assert_eq!(
        loaded.task_tags,
        vec!["gpu".to_string(), "cuda".to_string()]
    );
}

#[tokio::test]
async fn find_available_tasks_disjoint_tags_no_match() {
    let (_c, backend) = setup().await;

    // Task tagged ["cpu"]
    let mut snap =
        WorkflowSnapshot::with_initial_input("wf-cpu", "h1".into(), Bytes::from(r#""1"#));
    snap.update_position(ExecutionPosition::AtTask {
        task_id: glirulus_core::TaskId::from("t1"),
    });
    snap.task_tags = vec!["cpu".into()];
    backend.save_snapshot(&mut snap).await.unwrap();

    // Worker with ["gpu"] should not see cpu tasks
    let tasks = backend
        .find_available_tasks("w1", 10, Duration::seconds(300), &["gpu".into()])
        .await
        .unwrap();
    assert!(tasks.is_empty());
}

// ─── TaskResultStore ─────────────────────────────────────────────────────────

#[tokio::test]
async fn load_task_result_in_progress() {
    let (_c, backend) = setup().await;
    let mut snapshot = WorkflowSnapshot::new("wf-1", "hash-1".into());
    snapshot.mark_task_completed(
        glirulus_core::TaskId::from("task-1"),
        Bytes::from(r#""out1"#),
    );
    backend.save_snapshot(&mut snapshot).await.unwrap();

    let result = backend
        .load_task_result("wf-1", &glirulus_core::TaskId::from("task-1"))
        .await
        .unwrap();
    assert_eq!(result, Some(Bytes::from(r#""out1"#)));
}

#[tokio::test]
async fn load_task_result_not_found() {
    let (_c, backend) = setup().await;
    let mut snapshot = WorkflowSnapshot::new("wf-1", "hash-1".into());
    backend.save_snapshot(&mut snapshot).await.unwrap();

    let result = backend
        .load_task_result("wf-1", &glirulus_core::TaskId::from("no-such-task"))
        .await
        .unwrap();
    assert!(result.is_none());
}

#[tokio::test]
async fn load_task_result_nonexistent_instance() {
    let (_c, backend) = setup().await;
    let result = backend
        .load_task_result("no-such-wf", &glirulus_core::TaskId::from("task-1"))
        .await;
    assert!(matches!(result, Err(BackendError::NotFound(_))));
}

#[tokio::test]
async fn load_task_result_after_completion() {
    let (_c, backend) = setup().await;

    // Create workflow with a completed task
    let mut snapshot = WorkflowSnapshot::new("wf-1", "hash-1".into());
    snapshot.mark_task_completed(
        glirulus_core::TaskId::from("task-1"),
        Bytes::from(r#""out1"#),
    );
    backend.save_snapshot(&mut snapshot).await.unwrap();

    // Complete the workflow
    snapshot.mark_completed(Bytes::from(r#""final"#));
    backend.save_snapshot(&mut snapshot).await.unwrap();

    // Task result should still be accessible from history
    let result = backend
        .load_task_result("wf-1", &glirulus_core::TaskId::from("task-1"))
        .await
        .unwrap();
    assert_eq!(result, Some(Bytes::from(r#""out1"#)));
}

// ─── Minimum Postgres version ────────────────────────────────────────────────

/// Verify that migrations and core operations work on the minimum supported
/// PostgreSQL version (currently 13).
#[tokio::test]
async fn works_on_minimum_pg_version() {
    let (_c, backend) = setup_with(MIN_PG_VERSION).await;

    // Snapshot CRUD
    let mut snapshot = WorkflowSnapshot::new("min-pg-1", "hash".into());
    backend.save_snapshot(&mut snapshot).await.unwrap();
    let loaded = backend.load_snapshot("min-pg-1").await.unwrap();
    assert_eq!(&*loaded.instance_id, "min-pg-1");
    backend.delete_snapshot("min-pg-1").await.unwrap();

    // Signals
    let mut snapshot = WorkflowSnapshot::new("min-pg-2", "hash".into());
    backend.save_snapshot(&mut snapshot).await.unwrap();
    backend
        .store_signal(
            "min-pg-2",
            SignalKind::Cancel,
            SignalRequest::new(Some("test".into()), None),
        )
        .await
        .unwrap();
    let cancelled = backend
        .check_and_cancel("min-pg-2", Some(glirulus_core::TaskId::from("task-1")))
        .await
        .unwrap();
    assert!(cancelled);

    // Task claims (seed snapshot at the target task first).
    seed_snapshot_at_task(&backend, "min-pg-3", &glirulus_core::TaskId::from("task-1")).await;
    let claim = backend
        .claim_task(
            "min-pg-3",
            &glirulus_core::TaskId::from("task-1"),
            "worker-1",
            Some(Duration::seconds(60)),
        )
        .await
        .unwrap();
    assert!(claim.is_some());
}

// ─── LISTEN/NOTIFY ──────────────────────────────────────────────────────────

/// `save_snapshot` must wake listening workers iff the new state is
/// `InProgress AtTask` — the only position `find_hinted_task` can
/// target. Terminal, paused, not-yet-started, or any non-AtTask
/// in-progress position must not fire (those rely on the worker's
/// timer-tick fallback poll).
#[tokio::test]
async fn save_snapshot_emits_notify_only_when_poll_eligible() {
    use sqlx::postgres::PgListener;
    use std::time::Duration;

    let container = postgres_image(DEFAULT_PG_VERSION).start().await.unwrap();
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    let url = format!("postgresql://postgres:postgres@127.0.0.1:{port}/postgres");
    let pool = PgPool::connect(&url).await.unwrap();
    let backend = PostgresBackend::<JsonCodec>::connect_with(pool)
        .await
        .unwrap();

    let mut listener = PgListener::connect(&url).await.unwrap();
    listener.listen("sayiir_task_ready").await.unwrap();

    // 1) Fresh NotStarted snapshot — must not notify.
    let mut snapshot = WorkflowSnapshot::new("wf-notify", "h".into());
    backend.save_snapshot(&mut snapshot).await.unwrap();
    let no_notify = tokio::time::timeout(Duration::from_millis(150), listener.recv()).await;
    assert!(
        no_notify.is_err(),
        "NotStarted save should not emit a NOTIFY; got {:?}",
        no_notify.ok()
    );

    // 2) Transition to AtTask — must notify with a base64-wrapped
    //    nanoserde-encoded TaskWakeupHint carrying instance_id + task_id +
    //    definition_hash.
    let mut snapshot = backend.load_snapshot("wf-notify").await.unwrap();
    snapshot.update_position(ExecutionPosition::AtTask {
        task_id: glirulus_core::TaskId::from("step-1"),
    });
    backend.save_snapshot(&mut snapshot).await.unwrap();
    let notif = tokio::time::timeout(Duration::from_secs(1), listener.recv())
        .await
        .expect("AtTask save should emit a NOTIFY within 1s")
        .expect("listener recv failed");
    assert_eq!(notif.channel(), "sayiir_task_ready");
    let hint = glirulus_persistence::TaskWakeupHint::decode(notif.payload())
        .expect("payload must decode to a TaskWakeupHint");
    assert_eq!(&*hint.instance_id, "wf-notify");
    assert_eq!(
        hint.task_id,
        *glirulus_core::TaskId::from("step-1").as_bytes()
    );
    assert_eq!(
        hint.definition_hash,
        *glirulus_core::DefinitionHash::from("h").as_bytes()
    );

    // 3) Terminal completion — must not notify.
    let mut snapshot = backend.load_snapshot("wf-notify").await.unwrap();
    snapshot.mark_completed(Bytes::from("done"));
    backend.save_snapshot(&mut snapshot).await.unwrap();
    let no_notify = tokio::time::timeout(Duration::from_millis(150), listener.recv()).await;
    assert!(
        no_notify.is_err(),
        "Completed save should not emit a NOTIFY; got {:?}",
        no_notify.ok()
    );
}

/// `wait_for_wakeup` must return promptly once a `NOTIFY` is emitted by a
/// concurrent `save_snapshot`. The timeout is a ceiling; under normal
/// operation the listener delivers in <100 ms.
#[tokio::test]
async fn wait_for_wakeup_returns_on_notify() {
    use std::time::{Duration, Instant};
    use tokio::time::sleep;

    let (_c, backend) = setup().await;
    let backend2 = backend.clone();

    // Give the LISTEN task a brief moment to actually subscribe before we
    // race a NOTIFY against it. The listener spawns in `init` but the
    // socket-level LISTEN registration is racy without this nudge.
    sleep(Duration::from_millis(100)).await;

    let producer = tokio::spawn(async move {
        sleep(Duration::from_millis(150)).await;
        let mut snapshot = WorkflowSnapshot::new("wf-wake", "h".into());
        snapshot.update_position(ExecutionPosition::AtTask {
            task_id: glirulus_core::TaskId::from("step-1"),
        });
        backend2.save_snapshot(&mut snapshot).await.unwrap();
    });

    let started = Instant::now();
    backend
        .wait_for_wakeup(Duration::from_secs(5))
        .await
        .unwrap();
    let elapsed = started.elapsed();

    producer.await.unwrap();

    assert!(
        elapsed < Duration::from_secs(2),
        "expected NOTIFY-driven wakeup within 2s, took {elapsed:?}",
    );
}

/// With no NOTIFY traffic, `wait_for_wakeup` must respect its timeout and
/// return at the deadline — this is the fallback poll guarantee.
#[tokio::test]
async fn wait_for_wakeup_respects_timeout() {
    use std::time::{Duration, Instant};

    let (_c, backend) = setup().await;
    // Let the listener subscribe so a real Notify is in place — the
    // timeout path must hold even when the channel is actively listened.
    tokio::time::sleep(Duration::from_millis(100)).await;

    let started = Instant::now();
    backend
        .wait_for_wakeup(Duration::from_millis(300))
        .await
        .unwrap();
    let elapsed = started.elapsed();

    assert!(
        elapsed >= Duration::from_millis(280),
        "expected ~300ms timeout, returned in {elapsed:?}",
    );
    assert!(
        elapsed < Duration::from_secs(1),
        "expected timeout near 300ms, got {elapsed:?}",
    );
}

/// `wait_for_wakeup` must return the parsed `TaskWakeupHint` when a
/// NOTIFY arrives, not just signal that something happened.
#[tokio::test]
async fn wait_for_wakeup_delivers_parsed_hint() {
    use std::time::Duration;
    use tokio::time::sleep;

    let (_c, backend) = setup().await;
    let backend2 = backend.clone();
    sleep(Duration::from_millis(100)).await;

    let producer = tokio::spawn(async move {
        sleep(Duration::from_millis(100)).await;
        let mut snapshot = WorkflowSnapshot::new("wf-hinted", "h-xyz".into());
        snapshot.update_position(ExecutionPosition::AtTask {
            task_id: glirulus_core::TaskId::from("task-a"),
        });
        backend2.save_snapshot(&mut snapshot).await.unwrap();
    });

    let hint = backend
        .wait_for_wakeup(Duration::from_secs(2))
        .await
        .unwrap()
        .expect("expected a hint from the NOTIFY");
    producer.await.unwrap();

    assert_eq!(&*hint.instance_id, "wf-hinted");
    assert_eq!(
        hint.task_id,
        *glirulus_core::TaskId::from("task-a").as_bytes()
    );
    assert_eq!(
        hint.definition_hash,
        *glirulus_core::DefinitionHash::from("h-xyz").as_bytes()
    );
}

/// `find_hinted_task` must return an `AvailableTask` when the snapshot
/// is still at the hinted task with no claim or signal block.
#[tokio::test]
async fn find_hinted_task_returns_available_task() {
    use glirulus_persistence::TaskWakeupHint;

    let (_c, backend) = setup().await;
    let mut snapshot = WorkflowSnapshot::with_initial_input(
        "wf-hint-found",
        "h".into(),
        Bytes::from_static(b"\"input\""),
    );
    snapshot.update_position(ExecutionPosition::AtTask {
        task_id: glirulus_core::TaskId::from("first"),
    });
    backend.save_snapshot(&mut snapshot).await.unwrap();

    let hint = TaskWakeupHint {
        instance_id: "wf-hint-found".into(),
        task_id: *glirulus_core::TaskId::from("first").as_bytes(),
        definition_hash: *glirulus_core::DefinitionHash::from("h").as_bytes(),
        tags: vec![],
    };
    let task = backend
        .find_hinted_task(&hint)
        .await
        .unwrap()
        .expect("hinted task should still be eligible");
    assert_eq!(&*task.instance_id, "wf-hint-found");
    assert_eq!(task.task_id, glirulus_core::TaskId::from("first"));
    assert_eq!(
        task.workflow_definition_hash,
        glirulus_core::DefinitionHash::from("h")
    );
}

/// `find_hinted_task` must return `None` when the snapshot already
/// moved past the hinted task (stale hint) — caller falls back to
/// the full poll, no claim happens.
#[tokio::test]
async fn find_hinted_task_returns_none_when_stale() {
    use glirulus_persistence::TaskWakeupHint;

    let (_c, backend) = setup().await;
    let mut snapshot = WorkflowSnapshot::new("wf-stale", "h".into());
    snapshot.update_position(ExecutionPosition::AtTask {
        task_id: glirulus_core::TaskId::from("second"),
    });
    backend.save_snapshot(&mut snapshot).await.unwrap();

    // Hint targets a task the workflow is no longer at — should be skipped.
    let hint = TaskWakeupHint {
        instance_id: "wf-stale".into(),
        task_id: *glirulus_core::TaskId::from("first").as_bytes(),
        definition_hash: *glirulus_core::DefinitionHash::from("h").as_bytes(),
        tags: vec![],
    };
    assert!(backend.find_hinted_task(&hint).await.unwrap().is_none());
}

/// `find_hinted_task` must return `None` when an active claim already
/// holds the task — preserving the find_available_tasks invariant that
/// claimed work is never re-handed-out.
#[tokio::test]
async fn find_hinted_task_returns_none_when_claimed() {
    use glirulus_persistence::TaskWakeupHint;

    let (_c, backend) = setup().await;
    let mut snapshot = WorkflowSnapshot::new("wf-claimed", "h".into());
    snapshot.update_position(ExecutionPosition::AtTask {
        task_id: glirulus_core::TaskId::from("first"),
    });
    backend.save_snapshot(&mut snapshot).await.unwrap();

    backend
        .claim_task(
            "wf-claimed",
            &glirulus_core::TaskId::from("first"),
            "other-worker",
            None,
        )
        .await
        .unwrap()
        .expect("first claim should succeed");

    let hint = TaskWakeupHint {
        instance_id: "wf-claimed".into(),
        task_id: *glirulus_core::TaskId::from("first").as_bytes(),
        definition_hash: *glirulus_core::DefinitionHash::from("h").as_bytes(),
        tags: vec![],
    };
    assert!(backend.find_hinted_task(&hint).await.unwrap().is_none());
}

// ─── send_event auto-resume ──────────────────────────────────────────────────

/// Build an `InProgress` snapshot parked at `AtSignal { signal_name }`
/// and save it.
async fn seed_snapshot_at_signal(
    backend: &PostgresBackend<JsonCodec>,
    instance_id: &str,
    signal_id: glirulus_core::TaskId,
    signal_name: &str,
    next_task_id: Option<glirulus_core::TaskId>,
) {
    let mut snapshot = WorkflowSnapshot::new(instance_id, "test-hash".into());
    snapshot.update_position(ExecutionPosition::AtSignal {
        signal_id,
        signal_name: signal_name.to_string(),
        wake_at: None,
        next_task_id,
    });
    backend.save_snapshot(&mut snapshot).await.unwrap();
}

/// Park at AtSignal, send the matching signal, assert the workflow
/// auto-resumes at the next task — the headline path PooledWorker
/// dispatch depends on (no AwaitSignal advance logic in PooledWorker).
#[tokio::test]
async fn send_event_auto_resumes_at_signal() {
    let (_c, backend) = setup().await;
    let signal_id = glirulus_core::TaskId::from("sig-1");
    let next_task = glirulus_core::TaskId::from("after-signal");

    seed_snapshot_at_signal(&backend, "wf-resume", signal_id, "go", Some(next_task)).await;

    backend
        .send_event("wf-resume", "go", Bytes::from("payload"))
        .await
        .unwrap();

    let snap = backend.load_snapshot("wf-resume").await.unwrap();
    match &snap.state {
        glirulus_core::snapshot::WorkflowSnapshotState::InProgress {
            position: ExecutionPosition::AtTask { task_id },
            completed_tasks,
            ..
        } => {
            assert_eq!(*task_id, next_task, "position must advance to next_task_id");
            assert!(
                completed_tasks.contains_key(&signal_id),
                "signal_id must appear in completed_tasks"
            );
        }
        other => panic!("expected InProgress AtTask after auto-resume, got {other:?}"),
    }

    // workflow_tasks must carry the signal payload so dispatch can hand
    // it to the next task as input (without this row a later
    // build_join_input / load_task_result returns TaskNotFound).
    let stored = backend
        .load_task_result("wf-resume", &signal_id)
        .await
        .unwrap();
    assert_eq!(stored.as_deref(), Some(b"payload".as_ref()));
}

/// Park at AtSignal whose `next_task_id = None` — the signal IS the
/// terminal node. send_event must flip the workflow to Completed AND
/// stamp `completed_at` on the snapshot row, otherwise retention sweeps
/// / dashboards filtering on completed_at silently miss this instance.
#[tokio::test]
async fn send_event_terminal_signal_sets_completed_at() {
    let (_c, backend, pool) = setup_with_pool(DEFAULT_PG_VERSION).await;
    let signal_id = glirulus_core::TaskId::from("sig-terminal");

    seed_snapshot_at_signal(&backend, "wf-term", signal_id, "done", None).await;

    backend
        .send_event("wf-term", "done", Bytes::from("final"))
        .await
        .unwrap();

    let snap = backend.load_snapshot("wf-term").await.unwrap();
    match &snap.state {
        glirulus_core::snapshot::WorkflowSnapshotState::Completed { final_output } => {
            // The signal payload must survive mark_completed — the
            // pre-fix code re-read it from completed_tasks AFTER
            // mark_completed (which drops the InProgress variant and
            // with it the completed_tasks map), persisting empty bytes.
            assert_eq!(
                final_output.as_ref(),
                b"final",
                "terminal-signal auto-resume must use the signal payload as the final output"
            );
        }
        other => panic!("expected Completed after terminal-signal auto-resume, got {other:?}"),
    }

    // workflow_tasks must also carry the signal payload — `mark_completed`
    // clears completed_tasks so a fresh `get_task_result_bytes` after the
    // transition would return None and the task_output CTE would persist
    // an empty payload (the bug fixed alongside this test). Read the row
    // directly because `load_task_result`'s terminal-state fallback
    // hydrates from the LAST `InProgress` history snapshot whose
    // `completed_tasks` here is empty (the seed was at AtSignal); the
    // sidecar row is the authoritative source for that case.
    let stored: Option<Vec<u8>> = sqlx::query_scalar(
        "SELECT output FROM sayiir_workflow_tasks
         WHERE instance_id = $1 AND task_id = $2 AND status = 'completed'",
    )
    .bind("wf-term")
    .bind(signal_id.as_bytes().as_slice())
    .fetch_optional(&pool)
    .await
    .unwrap()
    .flatten();
    assert_eq!(
        stored.as_deref(),
        Some(b"final".as_ref()),
        "signal payload must reach sayiir_workflow_tasks even on the terminal path"
    );

    // completed_at must be populated on the snapshot row.
    let row =
        sqlx::query("SELECT completed_at FROM sayiir_workflow_snapshots WHERE instance_id = $1")
            .bind("wf-term")
            .fetch_one(&pool)
            .await
            .unwrap();
    let completed_at: Option<chrono::DateTime<chrono::Utc>> = row.get("completed_at");
    assert!(
        completed_at.is_some(),
        "terminal-signal auto-resume must set completed_at; got NULL"
    );
}

/// Signal arrives BEFORE the workflow reaches AtSignal (or with a name
/// that doesn't match the current AtSignal). The probe-first path must
/// buffer the event and leave the snapshot untouched.
#[tokio::test]
async fn send_event_buffers_when_not_parked_at_signal() {
    let (_c, backend) = setup().await;

    // (a) Snapshot parked at AtTask — signal arrives early, must buffer.
    let task_id = glirulus_core::TaskId::from("t1");
    seed_snapshot_at_task(&backend, "wf-buffer", &task_id).await;
    let before = backend.load_snapshot("wf-buffer").await.unwrap();

    backend
        .send_event("wf-buffer", "go", Bytes::from("early"))
        .await
        .unwrap();

    let after = backend.load_snapshot("wf-buffer").await.unwrap();
    // Snapshot must be unchanged on the probe-first short-circuit path.
    match (&before.state, &after.state) {
        (
            glirulus_core::snapshot::WorkflowSnapshotState::InProgress {
                position: ExecutionPosition::AtTask { task_id: a },
                ..
            },
            glirulus_core::snapshot::WorkflowSnapshotState::InProgress {
                position: ExecutionPosition::AtTask { task_id: b },
                ..
            },
        ) => assert_eq!(a, b),
        _ => panic!("snapshot state must not change when event is buffered"),
    }

    // Event must be retrievable via consume_event (FIFO buffered store).
    let consumed = backend.consume_event("wf-buffer", "go").await.unwrap();
    assert_eq!(consumed.as_deref(), Some(b"early".as_ref()));

    // (b) Snapshot parked at AtSignal but for a DIFFERENT signal_name —
    // must also buffer (signal_resume_target returns None).
    let signal_id = glirulus_core::TaskId::from("sig-x");
    seed_snapshot_at_signal(&backend, "wf-mismatch", signal_id, "expected", None).await;
    backend
        .send_event("wf-mismatch", "other", Bytes::from("payload"))
        .await
        .unwrap();
    let snap = backend.load_snapshot("wf-mismatch").await.unwrap();
    match &snap.state {
        glirulus_core::snapshot::WorkflowSnapshotState::InProgress {
            position: ExecutionPosition::AtSignal { signal_name, .. },
            ..
        } => assert_eq!(signal_name, "expected"),
        _ => panic!("snapshot must remain parked at AtSignal on signal_name mismatch"),
    }
    let consumed = backend.consume_event("wf-mismatch", "other").await.unwrap();
    assert_eq!(consumed.as_deref(), Some(b"payload".as_ref()));
}

/// After auto-resume, the snapshot must be runnable by `find_hinted_task`
/// (the NOTIFY hot path) — the end-to-end guarantee the auto-resume
/// CTE exists to provide.
#[tokio::test]
async fn send_event_resumed_workflow_is_dispatchable() {
    use glirulus_persistence::TaskWakeupHint;

    let (_c, backend) = setup().await;
    let signal_id = glirulus_core::TaskId::from("sig-dispatch");
    let next_task = glirulus_core::TaskId::from("downstream");

    seed_snapshot_at_signal(&backend, "wf-dispatch", signal_id, "go", Some(next_task)).await;

    backend
        .send_event("wf-dispatch", "go", Bytes::from("payload"))
        .await
        .unwrap();

    let hint = TaskWakeupHint {
        instance_id: "wf-dispatch".into(),
        task_id: *next_task.as_bytes(),
        definition_hash: *glirulus_core::DefinitionHash::from("test-hash").as_bytes(),
        tags: vec![],
    };
    let available = backend
        .find_hinted_task(&hint)
        .await
        .unwrap()
        .expect("resumed workflow must be dispatchable via find_hinted_task");
    assert_eq!(available.task_id, next_task);
    // The signal payload must hydrate as the input to the downstream task.
    assert_eq!(available.input.as_ref(), b"payload");
}

/// `connect_with` must reject PostgreSQL versions below the minimum (13).
#[tokio::test]
async fn rejects_unsupported_pg_version() {
    let container = postgres_image("12-alpine").start().await.unwrap();
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    let url = format!("postgresql://postgres:postgres@127.0.0.1:{port}/postgres");
    let pool = PgPool::connect(&url).await.unwrap();

    let result = PostgresBackend::<JsonCodec>::connect_with(pool).await;
    match result {
        Ok(_) => panic!("expected version rejection, but connect succeeded"),
        Err(err) => {
            let msg = err.to_string();
            assert!(
                msg.contains("not supported"),
                "expected version rejection, got: {msg}"
            );
        }
    }
}

#[tokio::test]
async fn oversized_tags_commit_cleanly_without_pg_notify_error() {
    let (_c, backend) = setup().await;
    let mut snap = WorkflowSnapshot::new("wf-big-tags", "test-hash".into());
    snap.update_position(ExecutionPosition::AtTask {
        task_id: glirulus_core::TaskId::from("t1"),
    });
    // 64 tags * 120 bytes -> valid per validate_task_tags, but > 8000B base64 NOTIFY cap.
    snap.task_tags = (0..64)
        .map(|i| format!("tag-{i:02}-{}", "a".repeat(110)))
        .collect();
    let before = glirulus_postgres::wakeup_drops_total();
    backend.save_snapshot(&mut snap).await.unwrap();
    assert!(glirulus_postgres::wakeup_drops_total() > before);
    let loaded = backend.load_snapshot("wf-big-tags").await.unwrap();
    assert_eq!(loaded.task_tags.len(), 64);
}

#[tokio::test]
async fn poison_pill_arbitrator_does_not_halt_healthy_signal_waits_and_updates_deadline() {
    use glirulus_postgres::{WaitArbitrator, WaitFuture, WaitResolution};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct MixedArbitrator {
        pending_calls: Arc<AtomicUsize>,
    }

    impl WaitArbitrator for MixedArbitrator {
        fn resolve<'a>(
            &'a self,
            _connection: &'a mut sqlx::PgConnection,
            instance_id: &'a str,
            _signal_name: &'a str,
            _observed_deadline: Option<chrono::DateTime<chrono::Utc>>,
        ) -> WaitFuture<'a> {
            let id = instance_id.to_string();
            let pending_calls = Arc::clone(&self.pending_calls);
            Box::pin(async move {
                match id.as_str() {
                    "wf-poison" => Err(BackendError::Backend("simulated arbitrator boom".into())),
                    "wf-reschedule" => {
                        pending_calls.fetch_add(1, Ordering::SeqCst);
                        Ok(WaitResolution::Pending {
                            deadline_at: Some(chrono::Utc::now() + chrono::Duration::hours(1)),
                        })
                    }
                    _ => Ok(WaitResolution::Expired),
                }
            })
        }
    }

    let (_c, backend, pool) = setup_with_pool(DEFAULT_PG_VERSION).await;
    let pending_calls = Arc::new(AtomicUsize::new(0));

    let past = Some(chrono::Utc::now() - chrono::Duration::seconds(60));
    seed_snapshot_at_signal(&backend, "wf-poison", "sig-1".into(), "go", None).await;
    seed_snapshot_at_signal(&backend, "wf-reschedule", "sig-2".into(), "go", None).await;
    seed_snapshot_at_signal(&backend, "wf-healthy", "sig-3".into(), "go", None).await;

    backend.set_wait_arbitrator(Arc::new(MixedArbitrator {
        pending_calls: Arc::clone(&pending_calls),
    }));

    // Force all three due in the past.
    for id in ["wf-poison", "wf-reschedule", "wf-healthy"] {
        let mut snap = backend.load_snapshot(id).await.unwrap();
        if let glirulus_core::snapshot::WorkflowSnapshotState::InProgress {
            position: ExecutionPosition::AtSignal { wake_at, .. },
            ..
        } = &mut snap.state
        {
            *wake_at = past;
        }
        // Save directly with past deadline without invoking arbitrator again:
        sqlx::query("UPDATE sayiir_workflow_snapshots SET delay_wake_at = now() - interval '60 seconds' WHERE instance_id = $1")
            .bind(id)
            .execute(&pool)
            .await
            .unwrap();
    }

    // find_available_tasks must NOT fail despite wf-poison throwing inside arbitrator.
    let _ = backend
        .find_available_tasks("w1", 10, Duration::seconds(60), &[])
        .await
        .unwrap();

    // Healthy expired workflow progressed to Failed.
    let healthy = backend.load_snapshot("wf-healthy").await.unwrap();
    assert!(
        healthy.state.is_failed(),
        "expected wf-healthy to expire, got {healthy:?}"
    );

    // Rescheduled workflow persisted its future delay_wake_at and is not polled again immediately.
    assert_eq!(pending_calls.load(Ordering::SeqCst), 1);
    let _ = backend
        .find_available_tasks("w1", 10, Duration::seconds(60), &[])
        .await
        .unwrap();
    assert_eq!(
        pending_calls.load(Ordering::SeqCst),
        1,
        "rescheduled wait should not starve subsequent polls"
    );
}

#[tokio::test]
async fn correlated_event_replay_handles_nullable_accepted_at_without_panic() {
    let (_c, backend, pool) = setup_with_pool(DEFAULT_PG_VERSION).await;
    let event_id = "11111111-1111-4111-8111-111111111111";
    // Insert a legacy/corrupt row with NULL accepted_at and same event_id.
    sqlx::query(
        "INSERT INTO sayiir_workflow_events (instance_id, signal_name, event_id, accepted_at, payload)
         VALUES ($1, $2, $3::text::uuid, NULL, $4)",
    )
    .bind("wf-null-accepted")
    .bind("sig")
    .bind(event_id)
    .bind(b"hello".as_slice())
    .execute(&pool)
    .await
    .unwrap();

    let mut tx = pool.begin().await.unwrap();
    let res = backend
        .send_correlated_event_in(
            &mut tx,
            "wf-null-accepted",
            "sig",
            event_id,
            chrono::Utc::now(),
            Bytes::from_static(b"hello"),
        )
        .await;
    assert!(
        res.is_err(),
        "NULL accepted_at must return a clean conflict error rather than panicking"
    );
}

#[tokio::test]
async fn migration_011_and_fenced_claim_rejects_stalled_worker() {
    let (_c, backend, pool) = setup_with_pool(DEFAULT_PG_VERSION).await;
    let task_id = glirulus_core::TaskId::from("step1");
    seed_snapshot_at_task(&backend, "wf-fence", &task_id).await;

    // Verify migration 011 column types (BIGINT) & generation column.
    let history_type: String = sqlx::query_scalar(
        "SELECT data_type FROM information_schema.columns
         WHERE table_name = 'sayiir_workflow_snapshots' AND column_name = 'history_version'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(history_type, "bigint");

    let version_type: String = sqlx::query_scalar(
        "SELECT data_type FROM information_schema.columns
         WHERE table_name = 'sayiir_workflow_snapshot_history' AND column_name = 'version'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(version_type, "bigint");

    // Worker 1 claims with short TTL, generation = 1.
    let claim1 = backend
        .claim_task_fenced(
            "wf-fence",
            &task_id,
            "worker-1",
            Some(Duration::milliseconds(50)),
        )
        .await
        .unwrap()
        .expect("worker-1 should claim");
    assert_eq!(claim1.generation, 1);

    // Wait for lease to expire.
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;

    // Worker 1 trying to extend an expired claim must get ClaimLost.
    let ext_err = backend
        .extend_task_claim("wf-fence", &task_id, "worker-1", Duration::seconds(60))
        .await
        .unwrap_err();
    assert!(
        ext_err.is_claim_lost(),
        "expected ClaimLost, got {ext_err:?}"
    );

    // Worker 2 steals the expired claim -> generation increments to 2.
    let claim2 = backend
        .claim_task_fenced(
            "wf-fence",
            &task_id,
            "worker-2",
            Some(Duration::seconds(60)),
        )
        .await
        .unwrap()
        .expect("worker-2 should steal expired claim");
    assert_eq!(claim2.generation, 2);

    // Stalled worker 1 fails save_snapshot_fenced & save_task_result_fenced with ClaimLost.
    let mut stale_snap = backend.load_snapshot("wf-fence").await.unwrap();
    stale_snap.mark_completed(Bytes::from_static(br#"stale"#));
    let snap_err = backend
        .save_snapshot_fenced(&mut stale_snap, &claim1)
        .await
        .unwrap_err();
    assert!(
        snap_err.is_claim_lost(),
        "expected ClaimLost, got {snap_err:?}"
    );

    let res_err = backend
        .save_task_result_fenced(
            "wf-fence",
            &task_id,
            Bytes::from_static(br#"stale"#),
            &claim1,
        )
        .await
        .unwrap_err();
    assert!(
        res_err.is_claim_lost(),
        "expected ClaimLost, got {res_err:?}"
    );

    // Worker 2 succeeds with claim2.
    let mut fresh_snap = backend.load_snapshot("wf-fence").await.unwrap();
    fresh_snap.mark_completed(Bytes::from_static(br#"winner"#));
    backend
        .save_snapshot_fenced(&mut fresh_snap, &claim2)
        .await
        .unwrap();

    let final_snap = backend.load_snapshot("wf-fence").await.unwrap();
    assert_eq!(
        final_snap.final_output_bytes().as_deref(),
        Some(br#"winner"#.as_slice())
    );
}

#[tokio::test]
async fn glir04_unpause_preserves_outputs_and_restores_columns() {
    let (_c, backend, pool) = setup_with_pool(DEFAULT_PG_VERSION).await;
    let t1 = glirulus_core::TaskId::from("step1");
    let t2 = glirulus_core::TaskId::from("step2");
    let mut snap = WorkflowSnapshot::with_initial_input(
        "wf-unpause",
        "hash-u".into(),
        Bytes::from_static(b"1"),
    );
    snap.mark_task_completed(t1, Bytes::from_static(br#"out1"#));
    snap.update_position(ExecutionPosition::AtTask { task_id: t2 });
    snap.task_priority = Some(1);
    snap.task_tags = vec!["gpu".into()];
    backend.save_snapshot(&mut snap).await.unwrap();

    backend
        .store_signal(
            "wf-unpause",
            SignalKind::Pause,
            SignalRequest::new(Some("hold".into()), None),
        )
        .await
        .unwrap();
    assert!(backend.check_and_pause("wf-unpause").await.unwrap());

    // Stale columns cleared while paused
    let (paused_tid, paused_tags): (Option<Vec<u8>>, Vec<String>) = sqlx::query_as(
        "SELECT current_task_id, task_tags FROM sayiir_workflow_snapshots WHERE instance_id = $1",
    )
    .bind("wf-unpause")
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(paused_tid.is_none());
    assert_eq!(paused_tags, Vec::<String>::new());

    // Unpause must preserve completed task output in the returned snapshot AND restore priority/tags.
    let unpaused = backend.unpause("wf-unpause").await.unwrap();
    assert_eq!(
        unpaused.get_task_result_bytes(&t1).as_deref(),
        Some(br#"out1"#.as_slice())
    );
    let (restored_prio, restored_tags): (i16, Vec<String>) = sqlx::query_as(
        "SELECT task_priority, task_tags FROM sayiir_workflow_snapshots WHERE instance_id = $1",
    )
    .bind("wf-unpause")
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(restored_prio, 1);
    assert_eq!(restored_tags, vec!["gpu".to_string()]);
}

#[tokio::test]
async fn glir04_cancel_idle_delay_signal_and_paused_workflows_settles_on_poll() {
    let (_c, backend) = setup().await;
    let hash = glirulus_core::DefinitionHash::from("hash-cancel-settle");

    // 1. Queued AtTask
    let mut s_task =
        WorkflowSnapshot::with_initial_input("wf-c-task", hash, Bytes::from_static(b"1"));
    s_task.update_position(ExecutionPosition::AtTask {
        task_id: "t1".into(),
    });
    backend.save_snapshot(&mut s_task).await.unwrap();

    // 2. Parked AtDelay
    let mut s_delay =
        WorkflowSnapshot::with_initial_input("wf-c-delay", hash, Bytes::from_static(b"1"));
    s_delay.update_position(ExecutionPosition::AtDelay {
        delay_id: "d1".into(),
        entered_at: chrono::Utc::now(),
        wake_at: chrono::Utc::now() + Duration::hours(1),
        next_task_id: Some("t2".into()),
    });
    backend.save_snapshot(&mut s_delay).await.unwrap();

    // 3. Parked AtSignal
    seed_snapshot_at_signal(&backend, "wf-c-sig", "sig1".into(), "go", None).await;

    // 4. Paused workflow (with completed task output preserved!)
    let mut s_paused =
        WorkflowSnapshot::with_initial_input("wf-c-paused", hash, Bytes::from_static(b"1"));
    s_paused.mark_task_completed("done1".into(), Bytes::from_static(b"42"));
    s_paused.update_position(ExecutionPosition::AtTask {
        task_id: "t2".into(),
    });
    backend.save_snapshot(&mut s_paused).await.unwrap();
    backend
        .store_signal(
            "wf-c-paused",
            SignalKind::Pause,
            SignalRequest::new(None, None),
        )
        .await
        .unwrap();
    assert!(backend.check_and_pause("wf-c-paused").await.unwrap());

    for id in ["wf-c-task", "wf-c-delay", "wf-c-sig", "wf-c-paused"] {
        backend
            .store_signal(
                id,
                SignalKind::Cancel,
                SignalRequest::new(Some("stop".into()), None),
            )
            .await
            .unwrap();
    }

    // One worker poll cycle settles all 4 unclaimed control signals!
    let _ = backend
        .find_available_tasks("worker-1", 10, Duration::seconds(60), &[])
        .await
        .unwrap();

    for id in ["wf-c-task", "wf-c-delay", "wf-c-sig", "wf-c-paused"] {
        let snap = backend.load_snapshot(id).await.unwrap();
        assert!(
            snap.state.is_cancelled(),
            "expected {id} to be Cancelled, got {snap:?}"
        );
    }
    let paused_cancelled = backend.load_snapshot("wf-c-paused").await.unwrap();
    assert_eq!(
        paused_cancelled
            .get_task_result_bytes(&"done1".into())
            .as_deref(),
        Some(b"42".as_slice())
    );
}

#[tokio::test]
async fn glir04_concurrent_conflict_policy_fail_admits_exactly_one() {
    use glirulus_core::snapshot::TaskHint;
    use glirulus_core::workflow::ConflictPolicy;
    use glirulus_persistence::{PrepareRunOutcome, RunConflict, prepare_run};
    use std::sync::Arc;

    let (_c, backend) = setup().await;
    let backend = Arc::new(backend);
    let hash = glirulus_core::DefinitionHash::from("hash-atomic");

    let mut handles = Vec::new();
    for _ in 0..8 {
        let b = Arc::clone(&backend);
        handles.push(tokio::spawn(async move {
            prepare_run(
                "wf-race-atomic",
                hash,
                Bytes::from_static(b"1"),
                TaskHint::new("t1", None, &[]),
                b.as_ref(),
                ConflictPolicy::Fail,
            )
            .await
        }));
    }

    let mut created = 0usize;
    let mut rejected = 0usize;
    for h in handles {
        match h.await.unwrap() {
            Ok(PrepareRunOutcome::Fresh(_)) => created += 1,
            Err(RunConflict::AlreadyExists(_)) => rejected += 1,
            other => panic!("unexpected outcome: {other:?}"),
        }
    }
    assert_eq!(created, 1);
    assert_eq!(rejected, 7);
}

#[tokio::test]
async fn glir04_correlated_event_id_beats_uncorrelated_and_expired_leaves_no_orphan() {
    use glirulus_postgres::{WaitArbitrator, WaitFuture, WaitResolution};
    use std::sync::Arc;

    let fixed_accepted_at = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap();
    struct ExactEventArbitrator {
        mode: String,
        accepted_at: chrono::DateTime<chrono::Utc>,
    }
    impl WaitArbitrator for ExactEventArbitrator {
        fn resolve<'a>(
            &'a self,
            _connection: &'a mut sqlx::PgConnection,
            _instance_id: &'a str,
            _signal_name: &'a str,
            _observed_deadline: Option<chrono::DateTime<chrono::Utc>>,
        ) -> WaitFuture<'a> {
            let mode = self.mode.clone();
            let accepted_at = self.accepted_at;
            Box::pin(async move {
                if mode == "accept" {
                    Ok(WaitResolution::Accepted {
                        event_id: "22222222-2222-4222-8222-222222222222".into(),
                        accepted_at,
                        payload: Bytes::from_static(br#"correlated"#),
                    })
                } else {
                    Ok(WaitResolution::Expired)
                }
            })
        }
    }

    let (_c, backend, pool) = setup_with_pool(DEFAULT_PG_VERSION).await;
    let sig_id = glirulus_core::TaskId::from("sig-corr");
    let next_id = glirulus_core::TaskId::from("after-corr");

    seed_snapshot_at_signal(&backend, "wf-corr-prec", sig_id, "go", Some(next_id)).await;
    seed_snapshot_at_signal(&backend, "wf-corr-exp", sig_id, "go", Some(next_id)).await;

    // 1. Earlier uncorrelated event buffered while parked before correlated acceptance
    sqlx::query(
        "INSERT INTO sayiir_workflow_events (instance_id, signal_name, payload) VALUES ($1, $2, $3)",
    )
    .bind("wf-corr-prec")
    .bind("go")
    .bind(br#"earlier_uncorrelated"#.as_slice())
    .execute(&pool)
    .await
    .unwrap();

    backend.set_wait_arbitrator(Arc::new(ExactEventArbitrator {
        mode: "accept".into(),
        accepted_at: fixed_accepted_at,
    }));

    let mut tx = pool.begin().await.unwrap();
    let _ = backend
        .send_correlated_event_in(
            &mut tx,
            "wf-corr-prec",
            "go",
            "22222222-2222-4222-8222-222222222222",
            fixed_accepted_at,
            Bytes::from_static(br#"correlated"#),
        )
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let snap = backend.load_snapshot("wf-corr-prec").await.unwrap();
    assert_eq!(
        snap.get_task_result_bytes(&sig_id).as_deref(),
        Some(br#"correlated"#.as_slice()),
        "correlated event_id must take precedence over earlier uncorrelated FIFO row"
    );

    // 2. Expired resolution must NOT insert an orphan event row
    backend.set_wait_arbitrator(Arc::new(ExactEventArbitrator {
        mode: "expire".into(),
        accepted_at: fixed_accepted_at,
    }));
    let mut tx = pool.begin().await.unwrap();
    let inserted = backend
        .send_correlated_event_in(
            &mut tx,
            "wf-corr-exp",
            "go",
            "33333333-3333-4333-8333-333333333333",
            chrono::Utc::now(),
            Bytes::from_static(br#"orphan"#),
        )
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert!(!inserted);
    let count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM sayiir_workflow_events WHERE instance_id = $1")
            .bind("wf-corr-exp")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(count, 0, "Expired resolution must not leave orphan events");
    assert!(
        backend
            .load_snapshot("wf-corr-exp")
            .await
            .unwrap()
            .state
            .is_failed()
    );
}

#[tokio::test]
async fn glir04_find_hinted_task_respects_eligible_definitions() {
    use glirulus_persistence::TaskWakeupHint;

    let (_c, backend) = setup().await;
    let tid = glirulus_core::TaskId::from("t1");
    let def_a = glirulus_core::DefinitionHash::from("def-a");
    let def_b = glirulus_core::DefinitionHash::from("def-b");

    let mut snap =
        WorkflowSnapshot::with_initial_input("wf-elig-hint", def_a, Bytes::from_static(b"1"));
    snap.update_position(ExecutionPosition::AtTask { task_id: tid });
    backend.save_snapshot(&mut snap).await.unwrap();

    backend.set_eligible_definitions(vec![def_b]);
    let hint = TaskWakeupHint {
        instance_id: "wf-elig-hint".into(),
        task_id: *tid.as_bytes(),
        definition_hash: *def_a.as_bytes(),
        tags: vec![],
    };
    assert!(backend.find_hinted_task(&hint).await.unwrap().is_none());

    backend.set_eligible_definitions(vec![def_a]);
    assert!(backend.find_hinted_task(&hint).await.unwrap().is_some());
}

#[tokio::test]
async fn glir05_pruning_compaction_pagination_load_in_and_verify_schema() {
    use chrono::Duration;
    use glirulus_core::snapshot::SnapshotStatus;
    use glirulus_persistence::{TaskResultStore, WorkflowFilter};

    let (_c, backend, pool) = setup_with_pool(DEFAULT_PG_VERSION).await;
    backend.verify_schema().await.unwrap();

    let h1 = glirulus_core::DefinitionHash::from("hash-glir05-a");
    let h2 = glirulus_core::DefinitionHash::from("hash-glir05-b");

    // 1. Create a completed workflow with 4 history versions + a completed task output,
    //    an active InProgress workflow, and a Paused workflow.
    let mut s_done =
        WorkflowSnapshot::with_initial_input("wf-05-done", h1, Bytes::from_static(b"1"));
    s_done.update_position(ExecutionPosition::AtTask {
        task_id: "t1".into(),
    });
    backend.save_snapshot(&mut s_done).await.unwrap();
    s_done.mark_task_completed("t1".into(), Bytes::from_static(b"out-t1"));
    s_done.update_position(ExecutionPosition::AtTask {
        task_id: "t2".into(),
    });
    backend.save_snapshot(&mut s_done).await.unwrap();
    s_done.mark_task_completed("t2".into(), Bytes::from_static(b"out-t2"));
    backend.save_snapshot(&mut s_done).await.unwrap();
    s_done.mark_completed(Bytes::from_static(b"final"));
    backend.save_snapshot(&mut s_done).await.unwrap();

    // Compact history keeping latest 1: must delete older rows while preserving
    // BOTH current version AND latest InProgress row so TaskResultStore fallback works!
    let compacted = backend.compact_snapshot_history(1, 100).await.unwrap();
    assert!(
        compacted >= 2,
        "expected at least 2 old history rows compacted, got {compacted}"
    );
    assert_eq!(
        backend
            .load_task_result("wf-05-done", &"t1".into())
            .await
            .unwrap()
            .as_deref(),
        Some(b"out-t1".as_slice()),
        "TaskResultStore fallback must survive compact_snapshot_history"
    );

    // 2. Seed additional workflows for cursor pagination & pruning
    let mut s_active =
        WorkflowSnapshot::with_initial_input("wf-05-active", h2, Bytes::from_static(b"1"));
    s_active.update_position(ExecutionPosition::AtTask {
        task_id: "t1".into(),
    });
    backend.save_snapshot(&mut s_active).await.unwrap();

    let mut s_fail =
        WorkflowSnapshot::with_initial_input("wf-05-fail", h1, Bytes::from_static(b"1"));
    s_fail.mark_failed("boom".into());
    backend.save_snapshot(&mut s_fail).await.unwrap();

    // Cursor pagination (limit = 2) covers all 3 workflows stably with zero duplicates
    let mut seen = Vec::new();
    let mut cursor = None;
    loop {
        let page = backend
            .list_workflows(WorkflowFilter {
                limit: 2,
                cursor: cursor.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        seen.extend(page.items.into_iter().map(|i| i.instance_id));
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(seen.len(), 3);
    assert!(seen.contains(&"wf-05-done".to_string()));
    assert!(seen.contains(&"wf-05-active".to_string()));
    assert!(seen.contains(&"wf-05-fail".to_string()));

    let only_h1_failed = backend
        .list_workflows(WorkflowFilter {
            status: Some(SnapshotStatus::Failed),
            definition_hash: Some(h1),
            limit: 10,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(only_h1_failed.items.len(), 1);
    assert_eq!(only_h1_failed.items[0].instance_id, "wf-05-fail");

    // 3. Transactional load_snapshot_in sees uncommitted writes inside the same tx
    let mut tx = pool.begin().await.unwrap();
    let mut s_tx = WorkflowSnapshot::with_initial_input("wf-05-tx", h2, Bytes::from_static(b"9"));
    s_tx.update_position(ExecutionPosition::AtTask {
        task_id: "t1".into(),
    });
    backend
        .create_snapshot_if_absent_outcome_in(&mut s_tx, &mut tx)
        .await
        .unwrap();
    let loaded_in = backend.load_snapshot_in(&mut tx, "wf-05-tx").await.unwrap();
    assert_eq!(loaded_in.instance_id.as_ref(), "wf-05-tx");
    tx.rollback().await.unwrap();
    assert!(backend.load_snapshot("wf-05-tx").await.is_err());

    // 4. Prune consumed events only (keep unconsumed events intact)
    sqlx::query(
        "INSERT INTO sayiir_workflow_events (instance_id, signal_name, payload, consumed_at)
         VALUES ('wf-05-active', 'ev', $1, now() - interval '2 hours'),
                ('wf-05-active', 'ev', $2, NULL)",
    )
    .bind(b"old-consumed".as_slice())
    .bind(b"still-pending".as_slice())
    .execute(&pool)
    .await
    .unwrap();
    let pruned_events = backend
        .prune_consumed_events(chrono::Utc::now() - Duration::hours(1), 10)
        .await
        .unwrap();
    assert_eq!(pruned_events, 1);
    let remaining_events: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sayiir_workflow_events WHERE instance_id = 'wf-05-active'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(remaining_events, 1, "unconsumed event must not be pruned");

    // 5. Prune terminal workflows in bounded batches without touching active workflow
    sqlx::query(
        "UPDATE sayiir_workflow_snapshots
         SET completed_at = now() - interval '2 days', updated_at = now() - interval '2 days'
         WHERE instance_id IN ('wf-05-done', 'wf-05-fail')",
    )
    .execute(&pool)
    .await
    .unwrap();
    let pruned_1 = backend
        .prune_terminal_workflows(chrono::Utc::now() - Duration::days(1), 1)
        .await
        .unwrap();
    assert_eq!(pruned_1, 1);
    let pruned_2 = backend
        .prune_terminal_workflows(chrono::Utc::now() - Duration::days(1), 10)
        .await
        .unwrap();
    assert_eq!(pruned_2, 1);
    assert!(backend.load_snapshot("wf-05-active").await.is_ok());

    // 6. verify_schema / from_pool_without_migrations rejects schemas missing migration 010 or 011
    sqlx::query("CREATE SCHEMA missing_011")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("CREATE TABLE missing_011.sayiir_workflow_snapshots (LIKE public.sayiir_workflow_snapshots)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("CREATE TABLE missing_011.sayiir_workflow_snapshot_history (LIKE public.sayiir_workflow_snapshot_history)")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "CREATE TABLE missing_011.sayiir_workflow_tasks (LIKE public.sayiir_workflow_tasks)",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "CREATE TABLE missing_011.sayiir_workflow_events (LIKE public.sayiir_workflow_events)",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "CREATE TABLE missing_011.sayiir_workflow_signals (LIKE public.sayiir_workflow_signals)",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "CREATE TABLE missing_011.sayiir_workflow_claims (LIKE public.sayiir_workflow_claims)",
    )
    .execute(&pool)
    .await
    .unwrap();
    // Drop migration 011 column `generation`
    sqlx::query("ALTER TABLE missing_011.sayiir_workflow_claims DROP COLUMN generation")
        .execute(&pool)
        .await
        .unwrap();

    let url = format!(
        "postgresql://postgres:postgres@127.0.0.1:{}/postgres",
        _c.get_host_port_ipv4(5432).await.unwrap()
    );
    let pool_missing_011 = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .after_connect(|conn, _| {
            Box::pin(async move {
                sqlx::query("SET search_path TO missing_011")
                    .execute(conn)
                    .await?;
                Ok(())
            })
        })
        .connect(&url)
        .await
        .unwrap();
    let err_011 =
        PostgresBackend::<JsonCodec>::from_pool_without_migrations(pool_missing_011.clone())
            .await
            .err()
            .expect("schema missing migration 011 generation column must fail verify_schema");
    assert!(
        err_011.to_string().contains("generation"),
        "expected error mentioning missing generation column, got: {err_011}"
    );
    pool_missing_011.close().await;

    // Also test missing migration 010 column `event_id`
    sqlx::query("ALTER TABLE missing_011.sayiir_workflow_claims ADD COLUMN generation BIGINT NOT NULL DEFAULT 1")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("ALTER TABLE missing_011.sayiir_workflow_events DROP COLUMN event_id")
        .execute(&pool)
        .await
        .unwrap();
    let pool_missing_010 = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .after_connect(|conn, _| {
            Box::pin(async move {
                sqlx::query("SET search_path TO missing_011")
                    .execute(conn)
                    .await?;
                Ok(())
            })
        })
        .connect(&url)
        .await
        .unwrap();
    let err_010 =
        PostgresBackend::<JsonCodec>::from_pool_without_migrations(pool_missing_010.clone())
            .await
            .err()
            .expect("schema missing migration 010 event_id column must fail verify_schema");
    assert!(
        err_010.to_string().contains("event_id"),
        "expected error mentioning missing event_id column, got: {err_010}"
    );
    pool_missing_010.close().await;
}

#[tokio::test]
async fn glir06_lazy_wakeup_zero_listen_connections_and_pg_worker_concurrency_observer() {
    use glirulus_core::context::WorkflowContext;
    use glirulus_core::registry::TaskRegistry;
    use glirulus_core::snapshot::SnapshotStatus;
    use glirulus_core::workflow::WorkflowBuilder;
    use glirulus_runtime::{PooledWorker, WorkerObserver};
    use std::num::NonZeroUsize;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    let (_c, backend, pool) = setup_with_pool(DEFAULT_PG_VERSION).await;
    // Client-only PostgresBackend must NOT spawn a LISTEN connection!
    assert!(!backend.is_wakeup_listener_active());
    let listen_conns_before: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM pg_stat_activity
         WHERE datname = current_database()
           AND pid <> pg_backend_pid()
           AND query ILIKE '%LISTEN%sayiir_task_ready%'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        listen_conns_before, 0,
        "client-only PostgresBackend must hold zero LISTEN connections"
    );

    // Attach via from_pool_without_migrations with custom wakeup channel capacity
    let client_backend = PostgresBackend::<JsonCodec>::from_pool_without_migrations(pool.clone())
        .await
        .unwrap()
        .with_wakeup_channel_capacity(256);
    assert!(!client_backend.is_wakeup_listener_active());

    let active = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let active_c = Arc::clone(&active);
    let peak_c = Arc::clone(&peak);

    let ctx = WorkflowContext::new("pg-conc", Arc::new(JsonCodec), Arc::new(()));
    let wf = WorkflowBuilder::new(ctx)
        .then("work", move |x: u32| {
            let active = Arc::clone(&active_c);
            let peak = Arc::clone(&peak_c);
            async move {
                let cur = active.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(cur, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(80)).await;
                active.fetch_sub(1, Ordering::SeqCst);
                Ok(x + 10)
            }
        })
        .build()
        .unwrap();
    let def_hash = *wf.definition_hash();

    for i in 0..4u32 {
        let mut snap = WorkflowSnapshot::with_initial_input(
            &format!("wf-pg-conc-{i}"),
            def_hash,
            Bytes::from(serde_json::to_vec(&i).unwrap()),
        );
        snap.update_position(ExecutionPosition::AtTask {
            task_id: glirulus_core::TaskId::from("work"),
        });
        client_backend.save_snapshot(&mut snap).await.unwrap();
    }

    #[derive(Default)]
    struct PgObs {
        completed: Mutex<Vec<String>>,
        terminal: Mutex<Vec<(String, SnapshotStatus)>>,
    }
    impl WorkerObserver for PgObs {
        fn on_task_completed(
            &self,
            _worker_id: &str,
            instance_id: &str,
            _task_id: glirulus_core::TaskId,
            _duration: Duration,
        ) {
            self.completed.lock().unwrap().push(instance_id.to_string());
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
    }

    let obs = Arc::new(PgObs::default());
    let worker = PooledWorker::builder(backend.clone(), TaskRegistry::new())
        .worker_id("pg-conc-worker")
        .batch_size(NonZeroUsize::new(4).unwrap())
        .max_concurrent_tasks(2)
        .observer(Arc::clone(&obs) as Arc<dyn WorkerObserver>)
        .build();
    let handle = worker.spawn(Duration::from_millis(25), vec![(def_hash, Arc::new(wf))]);

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        if obs.terminal.lock().unwrap().len() >= 4 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for pg worker"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        backend.is_wakeup_listener_active(),
        "worker poll must lazily activate listener"
    );
    handle
        .shutdown_graceful(Duration::from_secs(5))
        .await
        .unwrap();

    assert_eq!(obs.completed.lock().unwrap().len(), 4);
    assert_eq!(obs.terminal.lock().unwrap().len(), 4);
    assert!(
        peak.load(Ordering::SeqCst) <= 2 && peak.load(Ordering::SeqCst) >= 1,
        "peak concurrency must be bounded to <= 2, got {}",
        peak.load(Ordering::SeqCst)
    );
}

#[tokio::test]
async fn glir07_pooled_worker_loop_branch_fork_and_child_workflow_parity() {
    use glirulus_core::branch_key::BranchKey;
    use glirulus_core::context::WorkflowContext;
    use glirulus_core::loop_result::LoopResult;
    use glirulus_core::registry::TaskRegistry;
    use glirulus_core::task::{BranchEnvelope, BranchOutputs};
    use glirulus_core::workflow::{MaxIterationsPolicy, WorkflowBuilder};
    use glirulus_runtime::{PooledWorker, WorkflowClient};
    use std::sync::Arc;
    use std::time::Duration;

    #[derive(Clone, Copy)]
    enum Tier {
        High,
        Low,
    }
    impl BranchKey for Tier {
        fn as_key(&self) -> &'static str {
            match self {
                Self::High => "high",
                Self::Low => "low",
            }
        }
        fn all_keys() -> &'static [&'static str] {
            &["high", "low"]
        }
    }

    let (_c, backend) = setup().await;
    let client = WorkflowClient::new(backend.clone());

    // 1. Multi-iteration Loop -> downstream task
    let ctx_loop = WorkflowContext::new("pg-loop-wf", Arc::new(JsonCodec), Arc::new(()));
    let wf_loop = WorkflowBuilder::new(ctx_loop)
        .loop_task(
            "inc",
            |n: u32| async move {
                if n < 3 {
                    Ok(LoopResult::Again(n + 1))
                } else {
                    Ok(LoopResult::Done(n * 10))
                }
            },
            10,
        )
        .then("after_loop", |v: u32| async move { Ok(v + 5) })
        .build()
        .unwrap();
    let loop_hash = *wf_loop.definition_hash();

    // 2. Typed Branch -> downstream task
    let ctx_br = WorkflowContext::new("pg-branch-wf", Arc::new(JsonCodec), Arc::new(()));
    let wf_br = WorkflowBuilder::new(ctx_br)
        .then("prep_br", |x: u32| async move { Ok(x + 1) })
        .route::<u32, Tier, _, _>(
            |x: u32| async move { Ok(if x > 5 { Tier::High } else { Tier::Low }) },
        )
        .branch(Tier::High, |b| {
            b.then("mul10", |x: u32| async move { Ok(x * 10) })
        })
        .branch(Tier::Low, |b| {
            b.then("add100", |x: u32| async move { Ok(x + 100) })
        })
        .done()
        .then("after_br", |env: BranchEnvelope<u32>| async move {
            Ok(format!("{}:{}", env.branch, env.result))
        })
        .build()
        .unwrap();
    let br_hash = *wf_br.definition_hash();

    // 3. Predecessor -> Multi-branch Fork (verifying pre-fork input preserved for BOTH branches!) -> Join
    let ctx_fork = WorkflowContext::new("pg-fork-wf", Arc::new(JsonCodec), Arc::new(()));
    let wf_fork = WorkflowBuilder::new(ctx_fork)
        .then("seed", |x: u32| async move { Ok(x + 2) })
        .branches(|b| {
            b.add("fa", |x: u32| async move { Ok(x * 3) });
            b.add("fb", |x: u32| async move { Ok(x + 50) });
        })
        .join("combine", |res: BranchOutputs<JsonCodec>| async move {
            let a: u32 = res.get_by_id("fa")?;
            let b: u32 = res.get_by_id("fb")?;
            Ok(a + b)
        })
        .build()
        .unwrap();
    let fork_hash = *wf_fork.definition_hash();

    // 4. ChildWorkflow -> downstream task
    let child_ctx = WorkflowContext::new("pg-child-sub", Arc::new(JsonCodec), Arc::new(()));
    let child_wf = WorkflowBuilder::new(child_ctx)
        .then("c1", |x: u32| async move { Ok(x * 2) })
        .then("c2", |x: u32| async move { Ok(x + 7) })
        .build()
        .unwrap();
    let parent_ctx = WorkflowContext::new("pg-parent-wf", Arc::new(JsonCodec), Arc::new(()));
    let wf_child = WorkflowBuilder::new(parent_ctx)
        .then_flow(child_wf)
        .then("after_child", |x: u32| async move { Ok(x + 1) })
        .build()
        .unwrap();
    let child_hash = *wf_child.definition_hash();

    // 5. Loop hitting MaxIterationsPolicy::Fail settles as Failed cleanly
    let ctx_lfail = WorkflowContext::new("pg-loop-fail", Arc::new(JsonCodec), Arc::new(()));
    let wf_lfail = WorkflowBuilder::new(ctx_lfail)
        .loop_task_with_policy(
            "never_done",
            |n: u32| async move { Ok(LoopResult::Again(n + 1)) },
            2,
            MaxIterationsPolicy::Fail,
        )
        .build()
        .unwrap();
    let lfail_hash = *wf_lfail.definition_hash();

    client.submit(&wf_loop, "wf-07-loop", 0u32).await.unwrap();
    client.submit(&wf_br, "wf-07-br-hi", 10u32).await.unwrap();
    client.submit(&wf_br, "wf-07-br-lo", 2u32).await.unwrap();
    client.submit(&wf_fork, "wf-07-fork", 5u32).await.unwrap();
    client.submit(&wf_child, "wf-07-child", 4u32).await.unwrap();
    client.submit(&wf_lfail, "wf-07-lfail", 0u32).await.unwrap();

    let worker = PooledWorker::new("pg-parity-worker", backend.clone(), TaskRegistry::new());
    let handle = worker.spawn(
        Duration::from_millis(20),
        vec![
            (loop_hash, Arc::new(wf_loop)),
            (br_hash, Arc::new(wf_br)),
            (fork_hash, Arc::new(wf_fork)),
            (child_hash, Arc::new(wf_child)),
            (lfail_hash, Arc::new(wf_lfail)),
        ],
    );

    let ids = [
        "wf-07-loop",
        "wf-07-br-hi",
        "wf-07-br-lo",
        "wf-07-fork",
        "wf-07-child",
        "wf-07-lfail",
    ];
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let mut all_done = true;
        for id in ids {
            if !backend.load_snapshot(id).await.unwrap().state.is_terminal() {
                all_done = false;
                break;
            }
        }
        if all_done {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for GLIR-07 workflows"
        );
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    handle
        .shutdown_graceful(Duration::from_secs(5))
        .await
        .unwrap();

    // Verify Loop: 0 -> 1 -> 2 -> 3 -> Done(30) -> after_loop(35)
    let snap_loop = backend.load_snapshot("wf-07-loop").await.unwrap();
    assert!(snap_loop.state.is_completed(), "loop snap: {snap_loop:?}");
    let loop_val: u32 = serde_json::from_slice(&snap_loop.final_output_bytes().unwrap()).unwrap();
    assert_eq!(loop_val, 35);

    // Verify Typed Branch high: 10 + 1 = 11 -> "high" -> 11 * 10 = 110 -> "high:110"
    let snap_hi = backend.load_snapshot("wf-07-br-hi").await.unwrap();
    assert!(snap_hi.state.is_completed(), "br-hi snap: {snap_hi:?}");
    let hi_val: String = serde_json::from_slice(&snap_hi.final_output_bytes().unwrap()).unwrap();
    assert_eq!(hi_val, "high:110");

    // Verify Typed Branch low: 2 + 1 = 3 -> "low" -> 3 + 100 = 103 -> "low:103"
    let snap_lo = backend.load_snapshot("wf-07-br-lo").await.unwrap();
    assert!(snap_lo.state.is_completed(), "br-lo snap: {snap_lo:?}");
    let lo_val: String = serde_json::from_slice(&snap_lo.final_output_bytes().unwrap()).unwrap();
    assert_eq!(lo_val, "low:103");

    // Verify Fork: seed(5) = 7 -> fa(7) = 21 AND fb(7) = 57 (NOT fb(21) = 71!) -> join = 78
    let snap_fork = backend.load_snapshot("wf-07-fork").await.unwrap();
    assert!(snap_fork.state.is_completed(), "fork snap: {snap_fork:?}");
    let fork_val: u32 = serde_json::from_slice(&snap_fork.final_output_bytes().unwrap()).unwrap();
    assert_eq!(
        fork_val, 78,
        "both fork branches must receive pre-fork input 7"
    );

    // Verify ChildWorkflow: (4 * 2 + 7) + 1 = 16
    let snap_child = backend.load_snapshot("wf-07-child").await.unwrap();
    assert!(
        snap_child.state.is_completed(),
        "child snap: {snap_child:?}"
    );
    let child_val: u32 = serde_json::from_slice(&snap_child.final_output_bytes().unwrap()).unwrap();
    assert_eq!(child_val, 16);

    // Verify Loop MaxIterationsPolicy::Fail transitions to Failed
    let snap_lfail = backend.load_snapshot("wf-07-lfail").await.unwrap();
    assert!(
        snap_lfail.state.is_failed(),
        "expected Failed, got {snap_lfail:?}"
    );
}

#[tokio::test]
async fn glir07_checkpointing_runner_parallel_fork_nested_controls_no_sibling_clobber_and_decode_limits()
 {
    use glirulus_core::branch_key::BranchKey;
    use glirulus_core::branch_results::NamedBranchResults;
    use glirulus_core::context::WorkflowContext;
    use glirulus_core::loop_result::LoopResult;
    use glirulus_core::task::BranchEnvelope;
    use glirulus_core::workflow::{
        Workflow, WorkflowBuilder, WorkflowContinuation, WorkflowStatus,
    };
    use glirulus_postgres::DecodeLimits;
    use glirulus_runtime::CheckpointingRunner;
    use std::sync::Arc;

    #[derive(Clone, Copy)]
    enum Sign {
        Pos,
        Zero,
    }
    impl BranchKey for Sign {
        fn as_key(&self) -> &'static str {
            match self {
                Self::Pos => "pos",
                Self::Zero => "zero",
            }
        }
        fn all_keys() -> &'static [&'static str] {
            &["pos", "zero"]
        }
    }

    let (_c, backend) = setup().await;

    // Build 3 parallel fork branches containing Loop, Branch, and ChildWorkflow respectively!
    let loop_branch = WorkflowBuilder::new(WorkflowContext::new(
        "b-loop-sub",
        Arc::new(JsonCodec),
        Arc::new(()),
    ))
    .loop_task(
        "bl_step",
        |n: u32| async move {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            if n < 3 {
                Ok(LoopResult::Again(n + 1))
            } else {
                Ok(LoopResult::Done(n * 100))
            }
        },
        10,
    )
    .build()
    .unwrap();

    let route_branch = WorkflowBuilder::new(WorkflowContext::new(
        "b-route-sub",
        Arc::new(JsonCodec),
        Arc::new(()),
    ))
    .route::<u32, Sign, _, _>(
        |x: u32| async move { Ok(if x > 0 { Sign::Pos } else { Sign::Zero }) },
    )
    .branch(Sign::Pos, |bb| {
        bb.then("bb_pos", |x: u32| async move {
            tokio::time::sleep(std::time::Duration::from_millis(15)).await;
            Ok(x + 20)
        })
    })
    .branch(Sign::Zero, |bb| {
        bb.then("bb_zero", |x: u32| async move { Ok(x) })
    })
    .done()
    .build()
    .unwrap();

    let inner_child = WorkflowBuilder::new(WorkflowContext::new(
        "nested-child",
        Arc::new(JsonCodec),
        Arc::new(()),
    ))
    .then("nc1", |x: u32| async move {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        Ok(x + 10)
    })
    .build()
    .unwrap();

    let child_branch: Workflow<JsonCodec, u32, ()> = WorkflowBuilder::new(WorkflowContext::new(
        "b-child-sub",
        Arc::new(JsonCodec),
        Arc::new(()),
    ))
    .then_flow(inner_child)
    .build()
    .unwrap();

    let loop_key = loop_branch.continuation().id().to_string();
    let route_key = route_branch.continuation().id().to_string();
    let child_key = child_branch.continuation().id().to_string();

    let join_wf = WorkflowBuilder::new(WorkflowContext::new(
        "join-sub",
        Arc::new(JsonCodec),
        Arc::new(()),
    ))
    .then("join_all", {
        let loop_key = loop_key.clone();
        let route_key = route_key.clone();
        let child_key = child_key.clone();
        move |res: NamedBranchResults| {
            let loop_key = loop_key.clone();
            let route_key = route_key.clone();
            let child_key = child_key.clone();
            async move {
                let map = res.into_map();
                let l: u32 = serde_json::from_slice(&map[&loop_key])?;
                let br: BranchEnvelope<u32> = serde_json::from_slice(&map[&route_key])?;
                let ch: u32 = serde_json::from_slice(&map[&child_key])?;
                Ok(l + br.result + ch)
            }
        }
    })
    .build()
    .unwrap();

    let fork_cont = WorkflowContinuation::Fork {
        id: "par_fork".into(),
        branches: vec![
            Arc::new(loop_branch.into_continuation()),
            Arc::new(route_branch.into_continuation()),
            Arc::new(child_branch.into_continuation()),
        ]
        .into_boxed_slice(),
        join: Some(Box::new(join_wf.into_continuation())),
    };

    let wf: Workflow<JsonCodec, u32, ()> = Workflow::from_continuation(
        WorkflowContext::new("par-fork-nested", Arc::new(JsonCodec), Arc::new(())),
        fork_cont,
    );

    let runner = CheckpointingRunner::new(backend.clone());
    let status = runner.run(&wf, "wf-07-par-nested", 1u32).await.unwrap();
    assert!(matches!(status, WorkflowStatus::Completed));

    let snap = backend.load_snapshot("wf-07-par-nested").await.unwrap();
    let total: u32 = serde_json::from_slice(&snap.final_output_bytes().unwrap()).unwrap();
    // loop: 1->2->3->300, branch: 1+20=21, child: 1+10=11 => 332
    assert_eq!(total, 332);

    // Also verify all 3 nested branch checkpoint results survived without sibling clobbering
    use glirulus_persistence::TaskResultStore;
    assert!(
        backend
            .load_task_result(
                "wf-07-par-nested",
                &glirulus_core::TaskId::from(loop_key.as_str())
            )
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        backend
            .load_task_result(
                "wf-07-par-nested",
                &glirulus_core::TaskId::from(route_key.as_str())
            )
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        backend
            .load_task_result(
                "wf-07-par-nested",
                &glirulus_core::TaskId::from(child_key.as_str())
            )
            .await
            .unwrap()
            .is_some()
    );

    // Verify PostgresBackend::with_decode_limits rejects oversized snapshots before codec decode
    let strict_backend = backend.clone().with_decode_limits(DecodeLimits {
        max_snapshot_bytes: 16,
        max_payload_bytes: 16,
    });
    let err = strict_backend
        .load_snapshot("wf-07-par-nested")
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("exceeds maximum allowed"),
        "expected PayloadTooLargeError, got: {err}"
    );
}
