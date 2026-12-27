//! [`SnapshotStore`] implementation for Postgres.

use glirulus_core::codec;
use glirulus_core::snapshot::{SnapshotStatus, WorkflowSnapshot};
use glirulus_persistence::{
    BackendError, CreateOutcome, SnapshotStore, WorkflowFilter, WorkflowPage, WorkflowSummary,
    decode_workflow_cursor, encode_workflow_cursor,
};
use sqlx::Row;

use crate::backend::PostgresBackend;
use crate::error::{PgError, is_transient_pg_error};
use crate::history::next_history_version;
use crate::wakeup::{TASK_READY_CHANNEL, build_task_ready_payload};
use glirulus_core::task_claim::FencedTaskClaim;

impl<C> SnapshotStore for PostgresBackend<C>
where
    C: codec::SnapshotCodec,
{
    #[tracing::instrument(
        name = "db.save_snapshot",
        skip(self, snapshot),
        fields(
            db.system = "postgresql",
            instance_id = %snapshot.instance_id,
            status = %snapshot.state.as_ref(),
        ),
        err(level = tracing::Level::ERROR),
    )]
    #[allow(clippy::too_many_lines)]
    async fn save_snapshot(&self, snapshot: &mut WorkflowSnapshot) -> Result<(), BackendError> {
        self.save_snapshot_with_wait(snapshot).await
    }

    #[tracing::instrument(
        name = "db.save_task_result",
        skip(self, output),
        fields(db.system = "postgresql"),
        err(level = tracing::Level::ERROR),
    )]
    async fn save_task_result(
        &self,
        instance_id: &str,
        task_id: &glirulus_core::TaskId,
        output: bytes::Bytes,
    ) -> Result<(), BackendError> {
        self.save_task_result_with_retry(instance_id, task_id, output, None)
            .await
    }

    async fn save_snapshot_fenced(
        &self,
        snapshot: &mut WorkflowSnapshot,
        claim: &FencedTaskClaim,
    ) -> Result<(), BackendError> {
        self.save_snapshot_with_wait_fenced(snapshot, Some(claim))
            .await
    }

    async fn save_task_result_fenced(
        &self,
        instance_id: &str,
        task_id: &glirulus_core::TaskId,
        output: bytes::Bytes,
        claim: &FencedTaskClaim,
    ) -> Result<(), BackendError> {
        self.save_task_result_with_retry(instance_id, task_id, output, Some(claim))
            .await
    }

    async fn create_snapshot_if_absent_outcome(
        &self,
        snapshot: &mut WorkflowSnapshot,
    ) -> Result<CreateOutcome, BackendError> {
        self.create_snapshot_if_absent_outcome_inner(snapshot, None)
            .await
    }

    #[tracing::instrument(
        name = "db.load_snapshot",
        skip(self),
        fields(db.system = "postgresql"),
        err(level = tracing::Level::ERROR),
    )]
    async fn load_snapshot(&self, instance_id: &str) -> Result<WorkflowSnapshot, BackendError> {
        tracing::debug!("loading snapshot");
        let row = sqlx::query(
            "SELECT history_version, trace_parent
             FROM sayiir_workflow_snapshots
             WHERE instance_id = $1",
        )
        .bind(instance_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(PgError)?
        .ok_or_else(|| BackendError::NotFound(instance_id.to_string()))?;

        let history_version: i64 = row.try_get("history_version").map_err(PgError)?;
        let data = self
            .fetch_blob(&self.pool, instance_id, history_version)
            .await?;
        let mut snapshot = self.decode(&data)?;
        snapshot.trace_parent = row.try_get("trace_parent").map_err(PgError)?;
        let outputs = crate::history::fetch_task_outputs(&self.pool, instance_id).await?;
        snapshot.hydrate_task_outputs(outputs);
        Ok(snapshot)
    }

    #[tracing::instrument(
        name = "db.delete_snapshot",
        skip(self),
        fields(db.system = "postgresql"),
        err(level = tracing::Level::ERROR),
    )]
    async fn delete_snapshot(&self, instance_id: &str) -> Result<(), BackendError> {
        tracing::debug!("deleting snapshot");

        let mut tx = self.pool.begin().await.map_err(PgError)?;

        for table in crate::WORKFLOW_CHILD_TABLES {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "DELETE FROM {table} WHERE instance_id = $1"
            )))
            .bind(instance_id)
            .execute(&mut *tx)
            .await
            .map_err(PgError)?;
        }

        let result = sqlx::query("DELETE FROM sayiir_workflow_snapshots WHERE instance_id = $1")
            .bind(instance_id)
            .execute(&mut *tx)
            .await
            .map_err(PgError)?;

        tx.commit().await.map_err(PgError)?;

        if result.rows_affected() == 0 {
            return Err(BackendError::NotFound(instance_id.to_string()));
        }
        Ok(())
    }

    #[tracing::instrument(
        name = "db.list_snapshots",
        skip(self),
        fields(db.system = "postgresql"),
        err(level = tracing::Level::ERROR),
    )]
    async fn list_snapshots(&self) -> Result<Vec<String>, BackendError> {
        tracing::debug!("listing snapshots");
        let rows = sqlx::query("SELECT instance_id FROM sayiir_workflow_snapshots")
            .fetch_all(&self.pool)
            .await
            .map_err(PgError)?;

        rows.iter()
            .map(|r| {
                r.try_get("instance_id")
                    .map_err(PgError)
                    .map_err(BackendError::from)
            })
            .collect()
    }

    #[tracing::instrument(
        name = "db.list_workflows",
        skip(self, filter),
        fields(db.system = "postgresql"),
        err(level = tracing::Level::ERROR),
    )]
    async fn list_workflows(&self, filter: WorkflowFilter) -> Result<WorkflowPage, BackendError> {
        let limit = filter.effective_limit();
        let fetch_limit = i64::try_from(limit.saturating_add(1)).unwrap_or(i64::MAX);
        let cursor = match filter.cursor.as_deref() {
            Some(c) => Some(decode_workflow_cursor(c)?),
            None => None,
        };
        let status_str = filter.status.map(|st| st.as_ref().to_string());
        let def_hash_bytes = filter.definition_hash.map(|h| h.as_bytes().to_vec());
        let cursor_ts = cursor.as_ref().map(|(ts, _)| *ts);
        let cursor_id = cursor.as_ref().map(|(_, id)| id.as_str());

        let rows = sqlx::query(
            "SELECT instance_id, definition_hash, status, started_at, updated_at,
                    completed_task_count, error
             FROM sayiir_workflow_snapshots
             WHERE ($1::text IS NULL OR status = $1)
               AND ($2::bytea IS NULL OR definition_hash = $2)
               AND ($3::timestamptz IS NULL OR updated_at >= $3)
               AND ($4::timestamptz IS NULL OR updated_at <= $4)
               AND ($5::timestamptz IS NULL OR (updated_at, instance_id) < ($5, $6))
             ORDER BY updated_at DESC, instance_id DESC
             LIMIT $7",
        )
        .bind(status_str.as_deref())
        .bind(def_hash_bytes.as_deref())
        .bind(filter.updated_after)
        .bind(filter.updated_before)
        .bind(cursor_ts)
        .bind(cursor_id)
        .bind(fetch_limit)
        .fetch_all(&self.pool)
        .await
        .map_err(PgError)?;

        let mut items = Vec::with_capacity(rows.len().min(limit));
        let has_more = rows.len() > limit;
        for row in rows.into_iter().take(limit) {
            let instance_id: String = row.try_get("instance_id").map_err(PgError)?;
            let def_bytes: Vec<u8> = row.try_get("definition_hash").map_err(PgError)?;
            let definition_hash =
                glirulus_core::DefinitionHash::from_slice(&def_bytes).map_err(|_| {
                    BackendError::Backend(format!(
                        "invalid definition_hash length {} for instance {instance_id}",
                        def_bytes.len()
                    ))
                })?;
            let status_raw: String = row.try_get("status").map_err(PgError)?;
            let status: SnapshotStatus = status_raw.parse().map_err(|_| {
                BackendError::Backend(format!(
                    "unknown workflow status '{status_raw}' for instance {instance_id}"
                ))
            })?;
            let created_at: chrono::DateTime<chrono::Utc> =
                row.try_get("started_at").map_err(PgError)?;
            let updated_at: chrono::DateTime<chrono::Utc> =
                row.try_get("updated_at").map_err(PgError)?;
            let completed_raw: i32 = row.try_get("completed_task_count").map_err(PgError)?;
            let completed_task_count = u32::try_from(completed_raw).unwrap_or(0);
            let error: Option<String> = row.try_get("error").map_err(PgError)?;

            items.push(WorkflowSummary {
                instance_id,
                definition_hash,
                status,
                created_at,
                updated_at,
                completed_task_count,
                error,
            });
        }

        let next_cursor = if has_more {
            items
                .last()
                .map(|last| encode_workflow_cursor(last.updated_at, &last.instance_id))
        } else {
            None
        };

        Ok(WorkflowPage { items, next_cursor })
    }
}

// Explicit retry appends a checkpoint, retaining all prior history/results.
impl<C: codec::SnapshotCodec> PostgresBackend<C> {
    /// Load and hydrate a workflow snapshot inside a caller's open PostgreSQL transaction.
    ///
    /// # Errors
    ///
    /// Returns [`BackendError::NotFound`] if the instance does not exist, or a
    /// database/serialization error on failure.
    pub async fn load_snapshot_in(
        &self,
        connection: &mut sqlx::PgConnection,
        instance_id: &str,
    ) -> Result<WorkflowSnapshot, BackendError> {
        let row = sqlx::query(
            "SELECT history_version, trace_parent
             FROM sayiir_workflow_snapshots
             WHERE instance_id = $1",
        )
        .bind(instance_id)
        .fetch_optional(&mut *connection)
        .await
        .map_err(PgError)?
        .ok_or_else(|| BackendError::NotFound(instance_id.to_string()))?;

        let history_version: i64 = row.try_get("history_version").map_err(PgError)?;
        let data = self
            .fetch_blob(&mut *connection, instance_id, history_version)
            .await?;
        let mut snapshot = self.decode(&data)?;
        snapshot.trace_parent = row.try_get("trace_parent").map_err(PgError)?;
        let outputs = crate::history::fetch_task_outputs(&mut *connection, instance_id).await?;
        snapshot.hydrate_task_outputs(outputs);
        Ok(snapshot)
    }

    /// Delete up to `batch_limit` terminal (`Completed`, `Failed`, `Cancelled`)
    /// workflow instances older than `older_than`, along with all associated
    /// history, task output, event, signal, and claim rows.
    ///
    /// Active (`InProgress`, `Paused`) workflows are never modified.
    ///
    /// # Errors
    ///
    /// Returns an error if the PostgreSQL transaction or delete statements fail.
    #[tracing::instrument(
        name = "db.prune_terminal_workflows",
        skip(self),
        fields(db.system = "postgresql", batch_limit),
        err(level = tracing::Level::ERROR),
    )]
    pub async fn prune_terminal_workflows(
        &self,
        older_than: chrono::DateTime<chrono::Utc>,
        batch_limit: usize,
    ) -> Result<u64, BackendError> {
        if batch_limit == 0 {
            return Ok(0);
        }
        let mut tx = self.pool.begin().await.map_err(PgError)?;
        let rows = sqlx::query(
            "SELECT instance_id
             FROM sayiir_workflow_snapshots
             WHERE status IN ('Completed', 'Failed', 'Cancelled')
               AND COALESCE(completed_at, updated_at) < $1
             ORDER BY COALESCE(completed_at, updated_at) ASC, instance_id ASC
             LIMIT $2
             FOR UPDATE SKIP LOCKED",
        )
        .bind(older_than)
        .bind(i64::try_from(batch_limit).unwrap_or(i64::MAX))
        .fetch_all(&mut *tx)
        .await
        .map_err(PgError)?;

        if rows.is_empty() {
            tx.commit().await.map_err(PgError)?;
            return Ok(0);
        }

        let mut victims = Vec::with_capacity(rows.len());
        for row in rows {
            victims.push(row.try_get::<String, _>("instance_id").map_err(PgError)?);
        }

        for table in crate::WORKFLOW_CHILD_TABLES {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "DELETE FROM {table} WHERE instance_id = ANY($1)"
            )))
            .bind(&victims)
            .execute(&mut *tx)
            .await
            .map_err(PgError)?;
        }

        let result =
            sqlx::query("DELETE FROM sayiir_workflow_snapshots WHERE instance_id = ANY($1)")
                .bind(&victims)
                .execute(&mut *tx)
                .await
                .map_err(PgError)?;

        tx.commit().await.map_err(PgError)?;
        Ok(result.rows_affected())
    }

    /// Delete up to `batch_limit` superseded `sayiir_workflow_snapshot_history`
    /// rows while retaining:
    /// 1. the current `history_version` referenced by each snapshot,
    /// 2. the latest `keep_latest_n.max(1)` history rows per instance, and
    /// 3. the most recent `InProgress` history row per instance (required by
    ///    `TaskResultStore::load_task_result` fallback on terminal workflows).
    ///
    /// # Errors
    ///
    /// Returns an error if the PostgreSQL delete query fails.
    #[tracing::instrument(
        name = "db.compact_snapshot_history",
        skip(self),
        fields(db.system = "postgresql", keep_latest_n, batch_limit),
        err(level = tracing::Level::ERROR),
    )]
    pub async fn compact_snapshot_history(
        &self,
        keep_latest_n: usize,
        batch_limit: usize,
    ) -> Result<u64, BackendError> {
        if batch_limit == 0 {
            return Ok(0);
        }
        let keep = i64::try_from(keep_latest_n.max(1)).unwrap_or(i64::MAX);
        let limit = i64::try_from(batch_limit).unwrap_or(i64::MAX);

        let result = sqlx::query(
            "WITH latest_in_progress AS (
                 SELECT instance_id, MAX(version) AS max_ip_version
                 FROM sayiir_workflow_snapshot_history
                 WHERE status = 'InProgress'
                 GROUP BY instance_id
             ),
             ranked AS (
                 SELECT h.instance_id,
                        h.version,
                        s.history_version AS current_version,
                        lip.max_ip_version,
                        ROW_NUMBER() OVER (
                            PARTITION BY h.instance_id ORDER BY h.version DESC
                        ) AS rn
                 FROM sayiir_workflow_snapshot_history h
                 JOIN sayiir_workflow_snapshots s ON s.instance_id = h.instance_id
                 LEFT JOIN latest_in_progress lip ON lip.instance_id = h.instance_id
             ),
             victims AS (
                 SELECT instance_id, version
                 FROM ranked
                 WHERE rn > $1
                   AND version < current_version
                   AND (max_ip_version IS NULL OR version <> max_ip_version)
                 ORDER BY instance_id ASC, version ASC
                 LIMIT $2
             )
             DELETE FROM sayiir_workflow_snapshot_history h
             USING victims v
             WHERE h.instance_id = v.instance_id
               AND h.version = v.version",
        )
        .bind(keep)
        .bind(limit)
        .execute(&self.pool)
        .await
        .map_err(PgError)?;

        Ok(result.rows_affected())
    }

    /// Delete up to `batch_limit` already-consumed `sayiir_workflow_events` rows
    /// whose `consumed_at` timestamp is strictly older than `older_than`.
    ///
    /// Unconsumed events (`consumed_at IS NULL`) are never touched.
    ///
    /// # Errors
    ///
    /// Returns an error if the PostgreSQL delete query fails.
    #[tracing::instrument(
        name = "db.prune_consumed_events",
        skip(self),
        fields(db.system = "postgresql", batch_limit),
        err(level = tracing::Level::ERROR),
    )]
    pub async fn prune_consumed_events(
        &self,
        older_than: chrono::DateTime<chrono::Utc>,
        batch_limit: usize,
    ) -> Result<u64, BackendError> {
        if batch_limit == 0 {
            return Ok(0);
        }
        let limit = i64::try_from(batch_limit).unwrap_or(i64::MAX);

        let result = sqlx::query(
            "WITH victims AS (
                 SELECT id
                 FROM sayiir_workflow_events
                 WHERE consumed_at IS NOT NULL
                   AND consumed_at < $1
                 ORDER BY consumed_at ASC, id ASC
                 LIMIT $2
                 FOR UPDATE SKIP LOCKED
             )
             DELETE FROM sayiir_workflow_events e
             USING victims v
             WHERE e.id = v.id",
        )
        .bind(older_than)
        .bind(limit)
        .execute(&self.pool)
        .await
        .map_err(PgError)?;

        Ok(result.rows_affected())
    }
    /// Atomically admit a snapshot inside a caller's open PostgreSQL transaction,
    /// returning whether it was newly created or already existed (with its
    /// existing definition hash and status).
    ///
    /// # Errors
    ///
    /// Returns an error if snapshot validation, serialization, or the PostgreSQL query fails.
    pub async fn create_snapshot_if_absent_outcome_in(
        &self,
        snapshot: &mut WorkflowSnapshot,
        connection: &mut sqlx::PgConnection,
    ) -> Result<CreateOutcome, BackendError> {
        self.create_snapshot_if_absent_outcome_inner(snapshot, Some(connection))
            .await
    }

    #[allow(clippy::too_many_lines)]
    async fn create_snapshot_if_absent_outcome_inner(
        &self,
        snapshot: &mut WorkflowSnapshot,
        connection: Option<&mut sqlx::PgConnection>,
    ) -> Result<CreateOutcome, BackendError> {
        glirulus_core::validate_instance_id(snapshot.instance_id.as_ref())
            .map_err(|e| BackendError::Backend(e.to_string()))?;
        glirulus_core::validation::validate_task_tags(&snapshot.task_tags)
            .map_err(BackendError::Backend)?;
        let (data, data_hash) = self.encode_blob_preserving(snapshot)?;
        let status = snapshot.state.as_ref();
        let task_id_bytes: Option<[u8; 32]> = snapshot.current_task_id().map(|t| *t.as_bytes());
        let task_id: Option<&[u8]> = task_id_bytes.as_ref().map(<[u8; 32]>::as_slice);
        let task_count = snapshot.completed_task_count();
        let error = snapshot.error_message().map(ToString::to_string);
        let terminal = snapshot.state.is_terminal();
        let pos_kind = snapshot.position_kind();
        let wake_at = match &snapshot.state {
            glirulus_core::snapshot::WorkflowSnapshotState::InProgress {
                position: glirulus_core::snapshot::ExecutionPosition::AtSignal { wake_at, .. },
                ..
            } => *wake_at,
            _ => snapshot.delay_wake_at(),
        };
        let signal_name = match &snapshot.state {
            glirulus_core::snapshot::WorkflowSnapshotState::InProgress {
                position: glirulus_core::snapshot::ExecutionPosition::AtSignal { signal_name, .. },
                ..
            } => Some(signal_name.as_str()),
            _ => None,
        };
        let task_priority = i16::from(snapshot.current_task_priority());
        let task_tags = snapshot.current_task_tags();
        let notify_payload = build_task_ready_payload(snapshot);

        let query = "
            WITH snap AS (
                INSERT INTO sayiir_workflow_snapshots
                    (instance_id, status, definition_hash, current_task_id,
                     completed_task_count, error, position_kind, delay_wake_at,
                     trace_parent, task_priority, task_tags, signal_name, data_hash,
                     completed_at, updated_at)
                VALUES ($1, $2, $3, $4, $5, $6, $8, $9, $10, $11, $12, $17, $13,
                        CASE WHEN $7 THEN now() ELSE NULL END, now())
                ON CONFLICT (instance_id) DO NOTHING
                RETURNING history_version
            ),
            hist AS (
                INSERT INTO sayiir_workflow_snapshot_history
                    (instance_id, version, status, current_task_id, data, data_hash)
                SELECT $1, snap.history_version, $2, $4, $14, $13
                FROM snap
                RETURNING 1
            ),
            task_active AS (
                INSERT INTO sayiir_workflow_tasks (instance_id, task_id, status, started_at)
                SELECT $1, $4, 'active', now()
                WHERE $4 IS NOT NULL AND NOT $7 AND EXISTS (SELECT 1 FROM snap)
                ON CONFLICT (instance_id, task_id) DO NOTHING
                RETURNING 1
            ),
            existing AS (
                SELECT definition_hash, status
                FROM sayiir_workflow_snapshots
                WHERE instance_id = $1 AND NOT EXISTS (SELECT 1 FROM snap)
            )
            SELECT
                EXISTS (SELECT 1 FROM snap) AS created,
                (SELECT definition_hash FROM existing) AS existing_hash,
                (SELECT status FROM existing) AS existing_status,
                CASE
                    WHEN EXISTS (SELECT 1 FROM snap) AND $16 IS NOT NULL
                    THEN pg_notify($15, $16)
                END
        ";

        let q = sqlx::query(query)
            .bind(&*snapshot.instance_id) // $1
            .bind(status) // $2
            .bind(snapshot.definition_hash.as_bytes().as_slice()) // $3
            .bind(task_id) // $4
            .bind(task_count) // $5
            .bind(&error) // $6
            .bind(terminal) // $7
            .bind(pos_kind) // $8
            .bind(wake_at) // $9
            .bind(snapshot.trace_parent.as_deref()) // $10
            .bind(task_priority) // $11
            .bind(task_tags) // $12
            .bind(data_hash.as_slice()) // $13
            .bind(&data) // $14
            .bind(TASK_READY_CHANNEL) // $15
            .bind(notify_payload.as_deref()) // $16
            .bind(signal_name); // $17
        let row = match connection {
            Some(conn) => q.fetch_one(conn).await,
            None => q.fetch_one(&self.pool).await,
        }
        .map_err(PgError)?;

        let created: bool = row.try_get("created").map_err(PgError)?;
        if created {
            snapshot.output_unflushed = false;
            return Ok(CreateOutcome::Created);
        }
        let hash_bytes: Option<Vec<u8>> = row.try_get("existing_hash").map_err(PgError)?;
        let existing_status_str: Option<String> =
            row.try_get("existing_status").map_err(PgError)?;
        let definition_hash = match hash_bytes {
            Some(bytes) => glirulus_core::DefinitionHash::from_slice(&bytes).map_err(|_| {
                BackendError::Backend(format!(
                    "existing definition_hash for {} has invalid length {}",
                    snapshot.instance_id,
                    bytes.len()
                ))
            })?,
            None => snapshot.definition_hash,
        };
        let existing_status = match existing_status_str.as_deref() {
            Some("Completed") => SnapshotStatus::Completed,
            Some("Failed") => SnapshotStatus::Failed,
            Some("Cancelled") => SnapshotStatus::Cancelled,
            Some("Paused") => SnapshotStatus::Paused,
            _ => SnapshotStatus::InProgress,
        };
        Ok(CreateOutcome::Existing {
            definition_hash,
            status: existing_status,
        })
    }

    /// Admission never rewinds a snapshot created concurrently by another caller.
    /// # Errors
    ///
    /// Returns an error if snapshot validation, serialization, or the PostgreSQL write fails.
    pub async fn create_snapshot_if_absent(
        &self,
        snapshot: &mut WorkflowSnapshot,
    ) -> Result<(), BackendError> {
        self.save_snapshot_mode(snapshot, false, true, None).await
    }

    /// Create without rewinding a concurrent admission, inside the caller's transaction.
    /// # Errors
    ///
    /// Returns an error if snapshot validation, serialization, or the PostgreSQL write fails.
    pub async fn create_snapshot_if_absent_in(
        &self,
        snapshot: &mut WorkflowSnapshot,
        connection: &mut sqlx::PgConnection,
    ) -> Result<(), BackendError> {
        self.save_snapshot_mode(snapshot, false, true, Some(connection))
            .await
    }

    /// Participate in the caller's existing transaction without owning its commit.
    /// # Errors
    ///
    /// Returns an error if snapshot validation, serialization, or the PostgreSQL write fails.
    pub async fn restart_failed_snapshot_in(
        &self,
        snapshot: &mut WorkflowSnapshot,
        connection: &mut sqlx::PgConnection,
    ) -> Result<(), BackendError> {
        self.save_snapshot_mode(snapshot, true, false, Some(connection))
            .await
    }

    /// Restart a failed snapshot while retaining its prior history and task results.
    /// # Errors
    ///
    /// Returns an error if snapshot validation, serialization, or the PostgreSQL write fails.
    pub async fn restart_failed_snapshot(
        &self,
        snapshot: &mut WorkflowSnapshot,
    ) -> Result<(), BackendError> {
        self.save_snapshot_mode(snapshot, true, false, None).await
    }
    async fn save_task_result_with_retry(
        &self,
        instance_id: &str,
        task_id: &glirulus_core::TaskId,
        output: bytes::Bytes,
        claim: Option<&FencedTaskClaim>,
    ) -> Result<(), BackendError> {
        const MAX_ATTEMPTS: usize = 4;
        let mut backoff_ms: u64 = 25;
        for attempt in 1..=MAX_ATTEMPTS {
            match self
                .save_task_result_once(instance_id, task_id, output.clone(), claim)
                .await
            {
                Ok(()) => return Ok(()),
                Err(SaveTaskErr::Transient(err)) if attempt < MAX_ATTEMPTS => {
                    tracing::warn!(
                        instance_id = %instance_id,
                        task_id = %task_id,
                        attempt,
                        error = %err,
                        "transient Postgres error on save_task_result; retrying",
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(backoff_ms)).await;
                    backoff_ms = backoff_ms.saturating_mul(2).min(500);
                }
                Err(SaveTaskErr::Transient(err)) => return Err(PgError(err).into()),
                Err(SaveTaskErr::Fatal(err)) => return Err(err),
            }
        }
        unreachable!("retry loop always returns on attempt == MAX_ATTEMPTS")
    }

    async fn save_task_result_once(
        &self,
        instance_id: &str,
        task_id: &glirulus_core::TaskId,
        output: bytes::Bytes,
        claim: Option<&FencedTaskClaim>,
    ) -> Result<(), SaveTaskErr> {
        tracing::debug!("saving task result");
        let mut tx = self.pool.begin().await.map_err(SaveTaskErr::from_sqlx)?;

        if let Some(fenced) = claim {
            let live: bool = sqlx::query_scalar(
                "SELECT EXISTS (
                     SELECT 1 FROM sayiir_workflow_claims
                     WHERE instance_id = $1
                       AND worker_id = $2
                       AND task_id = $3
                       AND generation = $4
                       AND (expires_at IS NULL OR expires_at > now())
                 )",
            )
            .bind(instance_id)
            .bind(&fenced.claim.worker_id)
            .bind(fenced.claim.task_id.as_bytes().as_slice())
            .bind(fenced.generation)
            .fetch_one(&mut *tx)
            .await
            .map_err(SaveTaskErr::from_sqlx)?;
            if !live {
                return Err(SaveTaskErr::Fatal(BackendError::ClaimLost(format!(
                    "claim lost for {instance_id}:{}",
                    fenced.claim.task_id
                ))));
            }
        }

        let (mut snapshot, prev_history_version) = self
            .lock_snapshot_for_mutation(&mut tx, instance_id)
            .await
            .map_err(SaveTaskErr::Fatal)?
            .ok_or_else(|| SaveTaskErr::Fatal(BackendError::NotFound(instance_id.to_string())))?;

        if snapshot.state.is_terminal() {
            return Err(SaveTaskErr::Fatal(BackendError::Backend(format!(
                "cannot save task result on terminal workflow {instance_id}"
            ))));
        }

        let output_bytes = output.clone();
        snapshot.mark_task_completed(*task_id, output);

        let (data, data_hash) = self
            .encode_blob(&mut snapshot)
            .map_err(SaveTaskErr::Fatal)?;
        let status = snapshot.state.as_ref();
        let current_bytes: Option<[u8; 32]> = snapshot.current_task_id().map(|t| *t.as_bytes());
        let current: Option<&[u8]> = current_bytes.as_ref().map(<[u8; 32]>::as_slice);
        let task_count = snapshot.completed_task_count();
        let next_history_version =
            next_history_version(prev_history_version).map_err(SaveTaskErr::Fatal)?;

        sqlx::query(
            "WITH upd AS (
                 UPDATE sayiir_workflow_snapshots
                 SET status = $1, current_task_id = $2,
                     completed_task_count = $3, history_version = $4,
                     data_hash = $5, updated_at = now()
                 WHERE instance_id = $6
                   AND status NOT IN ('Completed', 'Failed', 'Cancelled')
                 RETURNING 1
             ),
             hist AS (
                 INSERT INTO sayiir_workflow_snapshot_history
                     (instance_id, version, status, current_task_id, data, data_hash)
                 SELECT $6, $4, $1, $2, $7, $5 FROM upd
                 RETURNING 1
             ),
             task AS (
                 INSERT INTO sayiir_workflow_tasks
                     (instance_id, task_id, status, completed_at, output)
                 SELECT $6, $8, 'completed', now(), $9 FROM upd
                 ON CONFLICT (instance_id, task_id) DO UPDATE SET
                     status = 'completed', completed_at = now(), error = NULL,
                     output = EXCLUDED.output
                 RETURNING 1
             )
             SELECT 1 FROM upd",
        )
        .bind(status)
        .bind(current)
        .bind(task_count)
        .bind(next_history_version)
        .bind(data_hash.as_slice())
        .bind(instance_id)
        .bind(&data)
        .bind(task_id.as_bytes().as_slice())
        .bind(output_bytes.as_ref())
        .execute(&mut *tx)
        .await
        .map_err(SaveTaskErr::from_sqlx)?;

        tx.commit().await.map_err(SaveTaskErr::from_sqlx)?;
        Ok(())
    }

    pub(crate) async fn save_snapshot_mode(
        &self,
        snapshot: &mut WorkflowSnapshot,
        restart_failed: bool,
        create_only: bool,
        connection: Option<&mut sqlx::PgConnection>,
    ) -> Result<(), BackendError> {
        self.save_snapshot_mode_fenced(snapshot, restart_failed, create_only, connection, None)
            .await
    }

    #[allow(clippy::too_many_lines)]
    pub(crate) async fn save_snapshot_mode_fenced(
        &self,
        snapshot: &mut WorkflowSnapshot,
        restart_failed: bool,
        create_only: bool,
        connection: Option<&mut sqlx::PgConnection>,
        fenced_claim: Option<&FencedTaskClaim>,
    ) -> Result<(), BackendError> {
        glirulus_core::validate_instance_id(snapshot.instance_id.as_ref())
            .map_err(|e| BackendError::Backend(e.to_string()))?;
        glirulus_core::validation::validate_task_tags(&snapshot.task_tags)
            .map_err(BackendError::Backend)?;
        tracing::debug!("saving snapshot");
        let (data, data_hash) = self.encode_blob_preserving(snapshot)?;
        let status = snapshot.state.as_ref();
        let task_id_bytes: Option<[u8; 32]> = snapshot.current_task_id().map(|t| *t.as_bytes());
        let task_id: Option<&[u8]> = task_id_bytes.as_ref().map(<[u8; 32]>::as_slice);
        let task_count = snapshot.completed_task_count();
        let error = snapshot.error_message().map(ToString::to_string);
        let terminal = snapshot.state.is_terminal();
        let pos_kind = snapshot.position_kind();
        let wake_at = match &snapshot.state {
            glirulus_core::snapshot::WorkflowSnapshotState::InProgress {
                position: glirulus_core::snapshot::ExecutionPosition::AtSignal { wake_at, .. },
                ..
            } => *wake_at,
            _ => snapshot.delay_wake_at(),
        };
        let signal_name = match &snapshot.state {
            glirulus_core::snapshot::WorkflowSnapshotState::InProgress {
                position: glirulus_core::snapshot::ExecutionPosition::AtSignal { signal_name, .. },
                ..
            } => Some(signal_name.as_str()),
            _ => None,
        };
        let task_priority = i16::from(snapshot.current_task_priority());
        // Bind the `&[String]` slice directly — sqlx encodes it as `text[]`,
        // so the intermediate `Vec<&str>` collect (one alloc per save) is
        // unnecessary.
        let task_tags = snapshot.current_task_tags();
        let terminal_status = match SnapshotStatus::from(&snapshot.state) {
            SnapshotStatus::Failed => "failed",
            SnapshotStatus::Cancelled => "cancelled",
            _ => "completed",
        };
        let notify_payload = build_task_ready_payload(snapshot);

        // Ship the just-completed output to the sidecar ONLY when flagged
        // unflushed (set by `mark_task_completed`, cleared post-write). On
        // position-only saves (pause/cancel/delay/signal parking) the flag is
        // false, so both binds are NULL and the `task_output` CTE no-ops via
        // `WHERE $18 IS NOT NULL` — no re-shipping. Safe: an unflagged output
        // is already in `workflow_tasks`.
        let output_unflushed = snapshot.output_unflushed;
        let last_completed_task_id: Option<[u8; 32]> = output_unflushed
            .then(|| snapshot.last_completed_task_id().map(|t| *t.as_bytes()))
            .flatten();
        let last_completed_slice: Option<&[u8]> =
            last_completed_task_id.as_ref().map(<[u8; 32]>::as_slice);
        let last_completed_output: Option<bytes::Bytes> = output_unflushed
            .then(|| {
                snapshot
                    .last_completed_task_id()
                    .and_then(|id| snapshot.get_task_result(&id).map(|r| r.output.clone()))
            })
            .flatten();
        let last_completed_output_slice: Option<&[u8]> = last_completed_output.as_deref();

        // One round-trip via a CTE chain: bump the snapshot version,
        // append the history row at that version, refresh the
        // workflow_tasks lifecycle, and queue the wakeup NOTIFY — all
        // in one statement. Sibling DML CTEs in PG always run; the
        // gates (`WHERE $task_id IS NOT NULL`, `WHERE $terminal`,
        // `WHERE $notify IS NOT NULL`) make zero-row branches cheap
        // no-ops without conditional Rust string building.
        //
        // The trailing `SELECT history_version FROM snap` is needed for
        // the CTE chain to be a valid statement, but the value is not
        // read on the caller side. `.execute()` skips PgRow allocation
        // on the Rust side while still driving the full CTE on PG.
        let fence_worker: Option<&str> = fenced_claim.map(|c| c.claim.worker_id.as_str());
        let fence_task_bytes: Option<[u8; 32]> = fenced_claim.map(|c| *c.claim.task_id.as_bytes());
        let fence_task: Option<&[u8]> = fence_task_bytes.as_ref().map(<[u8; 32]>::as_slice);
        let fence_gen: Option<i64> = fenced_claim.map(|c| c.generation);

        let query = "
            WITH claim_gate AS (
                SELECT (
                    $23::text IS NULL
                    OR EXISTS (
                        SELECT 1 FROM sayiir_workflow_claims c
                        WHERE c.instance_id = $1
                          AND c.worker_id = $23
                          AND c.task_id = $24
                          AND c.generation = $25
                          AND (c.expires_at IS NULL OR c.expires_at > now())
                    )
                ) AS ok
            ),
            snap AS (
                INSERT INTO sayiir_workflow_snapshots
                    (instance_id, status, definition_hash, current_task_id,
                     completed_task_count, error, position_kind, delay_wake_at,
                     trace_parent, task_priority, task_tags, signal_name, data_hash,
                     completed_at, updated_at)
                SELECT $1, $2, $3, $4, $5, $6, $8, $9, $10, $11, $12, $22, $13,
                       CASE WHEN $7 THEN now() ELSE NULL END, now()
                FROM claim_gate
                WHERE claim_gate.ok
                ON CONFLICT (instance_id) DO UPDATE SET
                    status = $2,
                    definition_hash = $3,
                    current_task_id = $4,
                    completed_task_count = $5,
                    error = $6,
                    position_kind = $8,
                    delay_wake_at = $9,
                    trace_parent = $10,
                    task_priority = $11,
                    task_tags = $12,
                    signal_name = $22,
                    data_hash = $13,
                    history_version = sayiir_workflow_snapshots.history_version + 1,
                    completed_at = CASE WHEN $7 THEN now() ELSE sayiir_workflow_snapshots.completed_at END,
                    updated_at = now()
                WHERE NOT $21 AND (sayiir_workflow_snapshots.status NOT IN ('Completed', 'Failed', 'Cancelled')
                    OR ($20 AND sayiir_workflow_snapshots.status = 'Failed' AND sayiir_workflow_snapshots.definition_hash = $3))
                RETURNING history_version
            ),
            hist AS (
                INSERT INTO sayiir_workflow_snapshot_history
                    (instance_id, version, status, current_task_id, data, data_hash)
                SELECT $1, snap.history_version, $2, $4, $14, $13
                FROM snap
                RETURNING 1
            ),
            task_active AS (
                INSERT INTO sayiir_workflow_tasks (instance_id, task_id, status, started_at)
                SELECT $1, $4, 'active', now()
                WHERE $4 IS NOT NULL AND NOT $7 AND EXISTS (SELECT 1 FROM snap)
                  -- Skip when the just-completed task IS the current task
                  -- (final task in a chain has next=None, so position stays
                  -- on it and current_task_id == last_completed_task_id).
                  -- The task_output CTE below already UPSERTs that row;
                  -- this CTE doing it too trips PG`s rule that ON CONFLICT
                  -- DO UPDATE cannot affect a row twice in one statement.
                  AND $4 IS DISTINCT FROM $18
                ON CONFLICT (instance_id, task_id) DO UPDATE SET
                    status = CASE
                        WHEN sayiir_workflow_tasks.status = 'completed' THEN sayiir_workflow_tasks.status
                        ELSE 'active'
                    END,
                    started_at = COALESCE(sayiir_workflow_tasks.started_at, now())
                RETURNING 1
            ),
            task_terminal AS (
                UPDATE sayiir_workflow_tasks
                SET status = $15, completed_at = now(), error = $6
                WHERE instance_id = $1 AND status = 'active' AND $7 AND EXISTS (SELECT 1 FROM snap)
                RETURNING 1
            ),
            task_output AS (
                INSERT INTO sayiir_workflow_tasks
                    (instance_id, task_id, status, completed_at, output)
                SELECT $1, $18, 'completed', now(), $19
                WHERE $18 IS NOT NULL AND EXISTS (SELECT 1 FROM snap)
                ON CONFLICT (instance_id, task_id) DO UPDATE SET
                    status = 'completed',
                    completed_at = now(),
                    error = NULL,
                    output = EXCLUDED.output
                WHERE sayiir_workflow_tasks.output IS NULL
                   OR sayiir_workflow_tasks.output IS DISTINCT FROM EXCLUDED.output
                RETURNING 1
            )
            -- pg_notify lives in the outer SELECT (not a sibling CTE)
            -- because PG's optimizer prunes unreferenced non-DML CTEs.
            -- `WITH notify AS (SELECT pg_notify(...) WHERE ...)` without
            -- a reference from the outer query is silently dropped and
            -- the wake never fires; the `wait_for_wakeup_*` integration
            -- tests catch that regression. CASE keeps the conditional
            -- behaviour — `pg_notify` is only evaluated when the
            -- payload is non-NULL because CASE short-circuits its arms.
            SELECT
                (SELECT ok FROM claim_gate) AS claim_ok,
                (SELECT history_version FROM snap) AS history_version,
                CASE
                    WHEN EXISTS (SELECT 1 FROM snap) AND $17 IS NOT NULL
                    THEN pg_notify($16, $17)
                END
        ";

        let write = sqlx::query(query)
            .bind(&*snapshot.instance_id) // $1
            .bind(status) // $2
            .bind(snapshot.definition_hash.as_bytes().as_slice()) // $3
            .bind(task_id) // $4
            .bind(task_count) // $5
            .bind(&error) // $6
            .bind(terminal) // $7
            .bind(pos_kind) // $8
            .bind(wake_at) // $9
            .bind(snapshot.trace_parent.as_deref()) // $10
            .bind(task_priority) // $11
            .bind(task_tags) // $12
            .bind(data_hash.as_slice()) // $13
            .bind(&data) // $14
            .bind(terminal_status) // $15
            .bind(TASK_READY_CHANNEL) // $16
            .bind(notify_payload.as_deref()) // $17
            .bind(last_completed_slice) // $18
            .bind(last_completed_output_slice) // $19
            .bind(restart_failed) // $20
            .bind(create_only) // $21
            .bind(signal_name) // $22
            .bind(fence_worker) // $23
            .bind(fence_task) // $24
            .bind(fence_gen); // $25
        let row = match connection {
            Some(connection) => write.fetch_one(connection).await,
            None => write.fetch_one(&self.pool).await,
        }
        .map_err(PgError)?;
        let claim_ok: bool = row.try_get("claim_ok").map_err(PgError)?;
        let written_version: Option<i64> = row.try_get("history_version").map_err(PgError)?;
        if !claim_ok {
            return Err(BackendError::ClaimLost(format!(
                "claim lost for {}",
                snapshot.instance_id
            )));
        }
        if written_version.is_none() {
            if restart_failed {
                return Err(BackendError::Backend(
                    "failed snapshot cannot be restarted".into(),
                ));
            }
            if !create_only {
                return Err(BackendError::Backend(format!(
                    "cannot overwrite terminal snapshot for {}",
                    snapshot.instance_id
                )));
            }
        }
        // The last completed output (if any) is now durable in
        // `workflow_tasks`; clear the marker so a later save of this same
        // in-memory snapshot binds NULL instead of re-shipping the bytes.
        snapshot.output_unflushed = false;
        Ok(())
    }
}

enum SaveTaskErr {
    Transient(sqlx::Error),
    Fatal(BackendError),
}

impl SaveTaskErr {
    fn from_sqlx(err: sqlx::Error) -> Self {
        if is_transient_pg_error(&err) {
            Self::Transient(err)
        } else {
            Self::Fatal(PgError(err).into())
        }
    }
}
