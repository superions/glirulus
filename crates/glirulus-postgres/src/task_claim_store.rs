//! [`TaskClaimStore`] implementation for Postgres.
//!
//! Claim ownership lives in `sayiir_workflow_claims` — one row per
//! in-flight workflow, PK on `instance_id`. Off the snapshot row so
//! `find_available_tasks`' `FOR UPDATE OF s SKIP LOCKED` doesn't
//! lock-fight with claim/release. Acquisition is gated by a
//! fast-fail `pg_try_advisory_xact_lock(hashtextextended(instance_id, 0x474c4952))`
//! so racing workers short-circuit without blocking on a row lock.

use chrono::{Duration, Utc};
use glirulus_core::codec;
use glirulus_core::snapshot::{ExecutionPosition, WorkflowSnapshot, WorkflowSnapshotState};
use glirulus_core::task_claim::{AvailableTask, FencedTaskClaim, TaskClaim};
use glirulus_persistence::{BackendError, TaskClaimStore};
use sqlx::Row;

use crate::backend::PostgresBackend;
use crate::error::PgError;

/// SQL fragment that gates a snapshot row to "claimable right now":
/// no active claim on the instance and no pending signal. Shared
/// between `find_available_tasks` (polling scan) and `find_hinted_task`
/// (single-row lookup) so a future change to the eligibility rules
/// can't silently desynchronise the two paths.
///
/// `c.expires_at IS NULL` is treated as "live forever" — matches the
/// in-memory backend's never-expires semantic. Operationally this means
/// a crashed worker that held a no-TTL claim pins the workflow
/// undispatchable until the row is released manually. Runtime callers
/// (PooledWorker) always set a TTL; only out-of-band ad-hoc callers
/// should pass `ttl=None`, and only when they're certain a manual
/// release path exists.
const ELIGIBILITY_PREDICATE: &str = "NOT EXISTS (
            SELECT 1 FROM sayiir_workflow_claims c
            WHERE c.instance_id = s.instance_id
              AND (c.expires_at IS NULL OR c.expires_at > now())
        )
        AND NOT EXISTS (
            SELECT 1 FROM sayiir_workflow_signals sig
            WHERE sig.instance_id = s.instance_id
        )";

impl<C> TaskClaimStore for PostgresBackend<C>
where
    C: codec::SnapshotCodec,
{
    #[tracing::instrument(
        name = "db.claim_task",
        skip(self),
        fields(db.system = "postgresql"),
        err(level = tracing::Level::ERROR),
    )]
    async fn claim_task(
        &self,
        instance_id: &str,
        task_id: &glirulus_core::TaskId,
        worker_id: &str,
        ttl: Option<Duration>,
    ) -> Result<Option<TaskClaim>, BackendError> {
        Ok(self
            .claim_task_fenced(instance_id, task_id, worker_id, ttl)
            .await?
            .map(|f| f.claim))
    }

    #[tracing::instrument(
        name = "db.claim_task_fenced",
        skip(self),
        fields(db.system = "postgresql"),
        err(level = tracing::Level::ERROR),
    )]
    async fn claim_task_fenced(
        &self,
        instance_id: &str,
        task_id: &glirulus_core::TaskId,
        worker_id: &str,
        ttl: Option<Duration>,
    ) -> Result<Option<FencedTaskClaim>, BackendError> {
        glirulus_core::validate_instance_id(instance_id)
            .map_err(|e| BackendError::Backend(e.to_string()))?;
        glirulus_core::validation::validate_worker_id(worker_id).map_err(BackendError::Backend)?;
        let expires_at = ttl.and_then(|d| Utc::now().checked_add_signed(d));

        let query = "
            WITH probe AS (
                SELECT instance_id, current_task_id, status
                FROM sayiir_workflow_snapshots
                WHERE instance_id = $1
                FOR SHARE
            ),
            lock AS (
                SELECT pg_try_advisory_xact_lock(hashtextextended($1::text, 1196181842)) AS got
            ),
            upsert AS (
                INSERT INTO sayiir_workflow_claims
                    (instance_id, task_id, worker_id, expires_at, generation)
                SELECT probe.instance_id, probe.current_task_id, $3, $4, 1
                FROM probe, lock
                WHERE lock.got
                  AND probe.status = 'InProgress'
                  AND probe.current_task_id = $2
                  AND NOT EXISTS (
                      SELECT 1 FROM sayiir_workflow_claims c
                      WHERE c.instance_id = probe.instance_id
                        AND (c.expires_at IS NULL OR c.expires_at > now())
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM sayiir_workflow_signals sig
                      WHERE sig.instance_id = probe.instance_id
                        AND sig.kind IN ('Cancel', 'Pause')
                  )
                ON CONFLICT (instance_id) DO UPDATE
                    SET task_id    = EXCLUDED.task_id,
                        worker_id  = EXCLUDED.worker_id,
                        claimed_at = now(),
                        expires_at = EXCLUDED.expires_at,
                        generation = sayiir_workflow_claims.generation + 1
                    WHERE sayiir_workflow_claims.expires_at IS NOT NULL
                      AND sayiir_workflow_claims.expires_at <= now()
                RETURNING
                    FLOOR(EXTRACT(EPOCH FROM claimed_at))::BIGINT AS claimed_epoch,
                    FLOOR(EXTRACT(EPOCH FROM expires_at))::BIGINT AS expires_epoch,
                    generation
            )
            SELECT claimed_epoch, expires_epoch, generation, TRUE AS snapshot_exists
            FROM upsert
            UNION ALL
            SELECT
                NULL::bigint, NULL::bigint, NULL::bigint,
                EXISTS (SELECT 1 FROM probe)
            WHERE NOT EXISTS (SELECT 1 FROM upsert)
        ";
        let row = sqlx::query(query)
            .bind(instance_id)
            .bind(task_id.as_bytes().as_slice())
            .bind(worker_id)
            .bind(expires_at)
            .fetch_one(&self.pool)
            .await
            .map_err(PgError)?;

        if let Some(claimed_epoch) = row
            .try_get::<Option<i64>, _>("claimed_epoch")
            .map_err(PgError)?
        {
            let generation: i64 = row
                .try_get::<Option<i64>, _>("generation")
                .map_err(PgError)?
                .unwrap_or(1);
            return Ok(Some(FencedTaskClaim {
                claim: TaskClaim {
                    instance_id: std::sync::Arc::from(instance_id),
                    task_id: *task_id,
                    worker_id: worker_id.to_string(),
                    claimed_at: claimed_epoch.max(0).cast_unsigned(),
                    expires_at: row
                        .try_get::<Option<i64>, _>("expires_epoch")
                        .map_err(PgError)?
                        .map(|e| e.max(0).cast_unsigned()),
                },
                generation,
            }));
        }

        if !row.try_get::<bool, _>("snapshot_exists").map_err(PgError)? {
            return Err(BackendError::NotFound(format!("{instance_id}:{task_id}")));
        }
        Ok(None)
    }

    #[tracing::instrument(
        name = "db.release_task_claim",
        skip(self),
        fields(db.system = "postgresql"),
        err(level = tracing::Level::ERROR),
    )]
    async fn release_task_claim(
        &self,
        instance_id: &str,
        task_id: &glirulus_core::TaskId,
        worker_id: &str,
    ) -> Result<(), BackendError> {
        // DELETE + owner disambiguation in one statement closes the
        // inter-statement window where a concurrent release/re-claim
        // could otherwise make the error path misreport the owner.
        // The owner subselect is gated on `NOT EXISTS (del)` so the
        // hot success path skips it.
        //
        // Match on `task_id` too — the API is task-scoped and the
        // in-memory backend keys claims by task_id, so a stale caller
        // (e.g. a worker whose claim was taken over by an expired-
        // claim steal and replaced with a different (worker, task))
        // must not be allowed to delete the new owner's claim just
        // because the worker_id happens to coincide.
        //
        // The probe returns the live row's worker_id AND task_id (no
        // filtering on either column). `disambiguate_writeback` then
        // verifies BOTH match in Rust before treating self-ownership as
        // success — keeping the contract check out of the SQL where a
        // future query refactor could silently drop it.
        let row = sqlx::query(
            "WITH del AS (
                 DELETE FROM sayiir_workflow_claims
                 WHERE instance_id = $1 AND worker_id = $2 AND task_id = $3
                 RETURNING 1
             ),
             probe AS (
                 SELECT worker_id, task_id
                 FROM sayiir_workflow_claims
                 WHERE instance_id = $1 AND NOT EXISTS (SELECT 1 FROM del)
             )
             SELECT
                 EXISTS (SELECT 1 FROM del) AS done,
                 (SELECT worker_id FROM probe) AS owner,
                 (SELECT task_id   FROM probe) AS current_task_id",
        )
        .bind(instance_id)
        .bind(worker_id)
        .bind(task_id.as_bytes().as_slice())
        .fetch_one(&self.pool)
        .await
        .map_err(PgError)?;

        disambiguate_writeback(&row, instance_id, task_id, worker_id)
    }

    #[tracing::instrument(
        name = "db.extend_task_claim",
        skip(self),
        fields(db.system = "postgresql"),
        err(level = tracing::Level::ERROR),
    )]
    async fn extend_task_claim(
        &self,
        instance_id: &str,
        task_id: &glirulus_core::TaskId,
        worker_id: &str,
        additional_duration: Duration,
    ) -> Result<(), BackendError> {
        // Set absolute deadline `now() + ttl` (never additive `expires_at + ttl`)
        // and require `expires_at > now()` so an already-expired lease cannot be
        // silently revived after another worker may have observed it expired.
        let row = sqlx::query(
            "WITH upd AS (
                 UPDATE sayiir_workflow_claims
                 SET expires_at = now() + $3
                 WHERE instance_id = $1
                   AND worker_id = $2
                   AND task_id = $4
                   AND expires_at IS NOT NULL
                   AND expires_at > now()
                 RETURNING 1
             ),
             probe AS (
                 SELECT worker_id, task_id, expires_at IS NULL AS no_ttl
                 FROM sayiir_workflow_claims
                 WHERE instance_id = $1 AND NOT EXISTS (SELECT 1 FROM upd)
             )
             SELECT
                 EXISTS (SELECT 1 FROM upd) AS done,
                 (SELECT worker_id FROM probe) AS owner,
                 (SELECT task_id   FROM probe) AS current_task_id,
                 (SELECT no_ttl    FROM probe) AS no_ttl",
        )
        .bind(instance_id)
        .bind(worker_id)
        .bind(additional_duration)
        .bind(task_id.as_bytes().as_slice())
        .fetch_one(&self.pool)
        .await
        .map_err(PgError)?;

        if row.try_get::<bool, _>("done").map_err(PgError)? {
            return Ok(());
        }
        let owner: Option<String> = row.try_get("owner").map_err(PgError)?;
        let current: Option<Vec<u8>> = row.try_get("current_task_id").map_err(PgError)?;
        let no_ttl: Option<bool> = row.try_get("no_ttl").map_err(PgError)?;
        if owner.as_deref() == Some(worker_id)
            && current.as_deref() == Some(task_id.as_bytes().as_slice())
            && no_ttl == Some(true)
        {
            return Ok(());
        }
        Err(BackendError::ClaimLost(format!(
            "claim expired or owned by another worker for {instance_id}:{task_id} (owner: {owner:?})"
        )))
    }

    #[tracing::instrument(
        name = "db.find_available_tasks",
        skip(self),
        fields(db.system = "postgresql"),
        err(level = tracing::Level::ERROR),
    )]
    #[allow(clippy::cast_precision_loss, clippy::too_many_lines)]
    async fn find_available_tasks(
        &self,
        worker_id: &str,
        limit: usize,
        aging_interval: Duration,
        worker_tags: &[String],
    ) -> Result<Vec<AvailableTask>, BackendError> {
        self.settle_pending_control_signals(limit).await?;
        self.advance_ready_signal_waits(limit).await?;
        if limit == 0 {
            return Ok(Vec::new());
        }

        let aging_secs = (aging_interval.num_milliseconds() as f64 / 1000.0).max(1.0);
        let candidate_limit = i64::try_from(limit.saturating_mul(4).max(16)).unwrap_or(i64::MAX);
        let worker_tags_vec: Vec<&str> = worker_tags.iter().map(String::as_str).collect();
        let tag_filter = if worker_tags.is_empty() {
            ""
        } else {
            "AND s.task_tags <@ $3"
        };

        // Sayiir #152 two-arm index-ordered candidate selection:
        // - Arm 1 scans `idx_snapshots_inprogress (task_priority, updated_at)`
        //   for highest-priority ready work.
        // - Arm 2 scans `idx_snapshots_dispatch_oldest (updated_at, instance_id)`
        //   so aging prevents starvation without a full-table expression sort.
        // The bounded union is then locked with `FOR UPDATE OF s SKIP LOCKED`
        // and scored with exact priority+aging in Rust.
        let query = format!(
            "WITH candidates AS (
                 (
                     SELECT s.instance_id
                     FROM sayiir_workflow_snapshots s
                     WHERE s.status = 'InProgress'
                       AND ($2::bytea[] IS NULL OR s.definition_hash = ANY($2))
                       AND (
                           s.position_kind = 'AtTask'
                           OR (s.position_kind = 'AtDelay'
                               AND s.delay_wake_at IS NOT NULL
                               AND s.delay_wake_at <= now())
                       )
                       AND {ELIGIBILITY_PREDICATE}
                       {tag_filter}
                     ORDER BY s.task_priority ASC, s.updated_at ASC
                     LIMIT $1
                 )
                 UNION
                 (
                     SELECT s.instance_id
                     FROM sayiir_workflow_snapshots s
                     WHERE s.status = 'InProgress'
                       AND ($2::bytea[] IS NULL OR s.definition_hash = ANY($2))
                       AND (
                           s.position_kind = 'AtTask'
                           OR (s.position_kind = 'AtDelay'
                               AND s.delay_wake_at IS NOT NULL
                               AND s.delay_wake_at <= now())
                       )
                       AND {ELIGIBILITY_PREDICATE}
                       {tag_filter}
                     ORDER BY s.updated_at ASC, s.instance_id ASC
                     LIMIT $1
                 )
             ),
             locked AS (
                 SELECT s.instance_id, s.history_version, s.trace_parent, s.task_priority, s.updated_at
                 FROM sayiir_workflow_snapshots s
                 JOIN candidates c ON c.instance_id = s.instance_id
                 WHERE s.status = 'InProgress'
                 FOR UPDATE OF s SKIP LOCKED
             )
             SELECT l.instance_id, l.history_version, h.data, l.trace_parent, l.task_priority, l.updated_at
             FROM locked l
             JOIN sayiir_workflow_snapshot_history h
               ON h.instance_id = l.instance_id AND h.version = l.history_version"
        );

        let mut q = sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(candidate_limit)
            .bind(
                self.eligible_definitions
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .clone(),
            );
        if !worker_tags.is_empty() {
            q = q.bind(&worker_tags_vec);
        }
        let rows = q.fetch_all(&self.pool).await.map_err(PgError)?;

        let mut decoded: Vec<(WorkflowSnapshot, i64, i16, chrono::DateTime<Utc>)> =
            Vec::with_capacity(rows.len());
        for row in &rows {
            let raw: &[u8] = row.try_get("data").map_err(PgError)?;
            let mut snapshot = self.decode(raw)?;
            snapshot.trace_parent = row.try_get("trace_parent").map_err(PgError)?;
            let history_version: i64 = row.try_get("history_version").map_err(PgError)?;
            let priority: i16 = row.try_get("task_priority").map_err(PgError)?;
            let updated_at: chrono::DateTime<Utc> = row.try_get("updated_at").map_err(PgError)?;
            decoded.push((snapshot, history_version, priority, updated_at));
        }
        let instance_id_strs: Vec<&str> = decoded
            .iter()
            .map(|(s, _, _, _)| s.instance_id.as_ref())
            .collect();
        let mut outputs_by_instance =
            crate::history::fetch_task_outputs_batched(&self.pool, &instance_id_strs).await?;
        for (snapshot, _, _, _) in &mut decoded {
            if let Some(outputs) = outputs_by_instance.remove(snapshot.instance_id.as_ref()) {
                snapshot.hydrate_task_outputs(outputs);
            }
        }

        let now = Utc::now();
        let mut available: Vec<(bool, f64, chrono::DateTime<Utc>, AvailableTask)> =
            Vec::with_capacity(decoded.len());
        for (mut snapshot, observed_version, priority, updated_at) in decoded {
            let task_id_to_dispatch: glirulus_core::TaskId = match &snapshot.state {
                WorkflowSnapshotState::InProgress {
                    position: ExecutionPosition::AtDelay { wake_at, .. },
                    ..
                } if now >= *wake_at => {
                    match self
                        .advance_expired_delay_tx(snapshot.instance_id.as_ref(), observed_version)
                        .await
                    {
                        Ok(Some((advanced_snapshot, next_id))) => {
                            snapshot = advanced_snapshot;
                            next_id
                        }
                        Ok(None) => continue,
                        Err(err) => {
                            tracing::warn!(
                                instance_id = %snapshot.instance_id,
                                error = %err,
                                "skipping expired delay advancement after error",
                            );
                            continue;
                        }
                    }
                }
                WorkflowSnapshotState::InProgress {
                    position: ExecutionPosition::AtTask { task_id },
                    completed_tasks,
                    ..
                } => {
                    let task_id_copy = *task_id;
                    if !completed_tasks.contains_key(task_id)
                        && let Some(rs) = snapshot.task_retries.get(&task_id_copy)
                        && now < rs.next_retry_at
                    {
                        continue;
                    }
                    task_id_copy
                }
                _ => continue,
            };

            let bias = snapshot.has_failed_on_worker(&task_id_to_dispatch, worker_id);
            let age_secs = (now - updated_at).num_milliseconds().max(0) as f64 / 1000.0;
            let effective_priority = f64::from(priority) - age_secs / aging_secs;
            if let Some(task) = build_available_task(snapshot, task_id_to_dispatch) {
                available.push((bias, effective_priority, updated_at, task));
            }
        }

        available.sort_by(|a, b| {
            a.0.cmp(&b.0)
                .then_with(|| a.1.total_cmp(&b.1))
                .then_with(|| a.2.cmp(&b.2))
        });
        available.truncate(limit);
        tracing::debug!(count = available.len(), "available tasks found");
        Ok(available.into_iter().map(|(_, _, _, task)| task).collect())
    }

    async fn wait_for_wakeup(
        &self,
        timeout: std::time::Duration,
    ) -> Result<Option<glirulus_persistence::TaskWakeupHint>, BackendError> {
        Ok(self.wakeup.wait(timeout).await)
    }

    #[tracing::instrument(
        name = "db.find_hinted_task",
        skip(self, hint),
        fields(
            db.system = "postgresql",
            instance_id = %hint.instance_id,
            task_id = %glirulus_core::TaskId::from_bytes(hint.task_id),
        ),
        err(level = tracing::Level::ERROR),
    )]
    async fn find_hinted_task(
        &self,
        hint: &glirulus_persistence::TaskWakeupHint,
    ) -> Result<Option<AvailableTask>, BackendError> {
        // Single round-trip on the NOTIFY hot path: eligibility check,
        // history-blob fetch, and per-task outputs all land in one
        // statement. Pre-collapse this was three sequential RTTs
        // (eligibility probe + fetch_blob + fetch_task_outputs); at
        // 1000-fanout signal-driven workloads that's thousands of
        // sequential round-trips on the headline path this branch is
        // built to optimise.
        //
        // No FOR UPDATE: the snapshot row needs no row-lock — concurrent
        // mutators (save_task_result, check_and_*) serialise on the
        // claim slot and the `lock_snapshot_for_mutation` FOR UPDATE in
        // their own paths.
        let query = format!(
            "SELECT
                 s.trace_parent,
                 h.data,
                 (SELECT array_agg(t.task_id ORDER BY t.task_id)
                  FROM sayiir_workflow_tasks t
                  WHERE t.instance_id = s.instance_id
                    AND t.status = 'completed'
                    AND t.output IS NOT NULL) AS task_ids,
                 (SELECT array_agg(t.output ORDER BY t.task_id)
                  FROM sayiir_workflow_tasks t
                  WHERE t.instance_id = s.instance_id
                    AND t.status = 'completed'
                    AND t.output IS NOT NULL) AS task_outputs
             FROM sayiir_workflow_snapshots s
             JOIN sayiir_workflow_snapshot_history h
               ON h.instance_id = s.instance_id AND h.version = s.history_version
             WHERE s.instance_id = $1
               AND s.current_task_id = $2
               AND s.status = 'InProgress'
               AND ($3::bytea[] IS NULL OR s.definition_hash = ANY($3))
               AND {ELIGIBILITY_PREDICATE}"
        );
        let eligible = self
            .eligible_definitions
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        let row = sqlx::query(sqlx::AssertSqlSafe(query))
            .bind(&hint.instance_id)
            .bind(hint.task_id.as_slice())
            .bind(eligible)
            .fetch_optional(&self.pool)
            .await
            .map_err(PgError)?;

        let Some(row) = row else { return Ok(None) };

        let data: Vec<u8> = row.try_get("data").map_err(PgError)?;
        let mut snapshot = self.decode(&data)?;
        snapshot.trace_parent = row.try_get("trace_parent").map_err(PgError)?;

        // Hydrate outputs from the paired arrays. Both arrays come from
        // the same subquery with the same ORDER BY, so positional
        // pairing is safe.
        let task_ids: Option<Vec<Vec<u8>>> = row.try_get("task_ids").map_err(PgError)?;
        let task_outputs: Option<Vec<Vec<u8>>> = row.try_get("task_outputs").map_err(PgError)?;
        if let (Some(ids), Some(outs)) = (task_ids, task_outputs) {
            // `Vec`, not `HashMap`: `hydrate_task_outputs` only iterates these.
            let mut outputs = Vec::with_capacity(ids.len());
            for (id_bytes, out_bytes) in ids.into_iter().zip(outs.into_iter()) {
                let tid = glirulus_core::TaskId::from_slice(&id_bytes).map_err(|_| {
                    BackendError::Backend(format!(
                        "sayiir_workflow_tasks.task_id for instance {} is {} bytes (expected 32)",
                        hint.instance_id,
                        id_bytes.len()
                    ))
                })?;
                outputs.push((tid, bytes::Bytes::from(out_bytes)));
            }
            snapshot.hydrate_task_outputs(outputs);
        }

        let hint_task_id = glirulus_core::TaskId::from_bytes(hint.task_id);
        let matches = match &snapshot.state {
            WorkflowSnapshotState::InProgress {
                position: ExecutionPosition::AtTask { task_id },
                ..
            } => *task_id == hint_task_id,
            _ => false,
        };
        if !matches {
            return Ok(None);
        }
        // NOTIFY announces a checkpoint, not permission to bypass its backoff.
        // Completed tasks remain eligible for checkpoint-only continuation.
        if snapshot.get_task_result(&hint_task_id).is_none()
            && let Some(retry) = snapshot.task_retries.get(&hint_task_id)
            && Utc::now() < retry.next_retry_at
        {
            return Ok(None);
        }

        Ok(build_available_task(snapshot, hint_task_id))
    }
}

impl<C: codec::SnapshotCodec> PostgresBackend<C> {
    /// Transactionally advance an expired `AtDelay` workflow under
    /// `FOR UPDATE SKIP LOCKED` with an exact `history_version` guard so a
    /// concurrent cancel/pause or rival poller cannot rewind state.
    async fn advance_expired_delay_tx(
        &self,
        instance_id: &str,
        expected_version: i64,
    ) -> Result<Option<(WorkflowSnapshot, glirulus_core::TaskId)>, BackendError> {
        let mut tx = self.pool.begin().await.map_err(PgError)?;
        let Some((mut snapshot, locked_version)) = self
            .lock_snapshot_for_mutation_skip_locked(&mut tx, instance_id)
            .await?
        else {
            tx.rollback().await.map_err(PgError)?;
            return Ok(None);
        };
        if locked_version != expected_version {
            tx.rollback().await.map_err(PgError)?;
            return Ok(None);
        }
        let has_pending_control: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM sayiir_workflow_signals
                 WHERE instance_id = $1 AND kind IN ('Cancel', 'Pause')
             )",
        )
        .bind(instance_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(PgError)?;
        if has_pending_control {
            tx.rollback().await.map_err(PgError)?;
            return Ok(None);
        }
        let (delay_id, next_task_id) = match &snapshot.state {
            WorkflowSnapshotState::InProgress {
                position:
                    ExecutionPosition::AtDelay {
                        wake_at,
                        delay_id,
                        next_task_id,
                        ..
                    },
                ..
            } if Utc::now() >= *wake_at => (*delay_id, *next_task_id),
            _ => {
                tx.rollback().await.map_err(PgError)?;
                return Ok(None);
            }
        };
        if let Some(next_id) = next_task_id {
            snapshot.update_position(ExecutionPosition::AtTask { task_id: next_id });
            self.save_snapshot_mode(&mut snapshot, false, false, Some(&mut tx))
                .await?;
            tx.commit().await.map_err(PgError)?;
            Ok(Some((snapshot, next_id)))
        } else {
            let output = snapshot
                .get_task_result_bytes(&delay_id)
                .unwrap_or_default();
            snapshot.mark_completed(output);
            self.save_snapshot_mode(&mut snapshot, false, false, Some(&mut tx))
                .await?;
            tx.commit().await.map_err(PgError)?;
            Ok(None)
        }
    }
}

/// Decode the `(done, owner, current_task_id)` shape returned by the
/// release/extend writable-CTE queries.
///
/// `done` is the hot-path success signal. When false, the probe returns
/// the LIVE row's `(worker_id, task_id)` — the SQL applies no column-
/// side filter, so the disambiguation is performed here in Rust where
/// the task-scoped contract is explicit and testable:
///
/// - row absent (`owner=NULL`) → `NotFound`.
/// - row's worker_id differs from ours → owner-mismatch `Backend` error.
/// - row's worker_id matches but task_id differs → `NotFound` (the API
///   is task-scoped; a worker that owns a DIFFERENT task on the same
///   instance is not the owner of OUR task). The in-memory backend
///   keys claims by (instance_id, task_id) and returns the same shape.
/// - row's worker_id AND task_id both match → `Ok`. For extend this is
///   the no-TTL no-op (UPDATE's `expires_at IS NOT NULL` gate filtered
///   out the row); for release it is unreachable because the DELETE
///   has already matched on all three columns when this state holds.
fn disambiguate_writeback(
    row: &sqlx::postgres::PgRow,
    instance_id: &str,
    task_id: &glirulus_core::TaskId,
    worker_id: &str,
) -> Result<(), BackendError> {
    if row.try_get::<bool, _>("done").map_err(PgError)? {
        return Ok(());
    }
    let owner: Option<String> = row.try_get("owner").map_err(PgError)?;
    let Some(owner) = owner else {
        return Err(BackendError::NotFound(format!("{instance_id}:{task_id}")));
    };
    if owner != worker_id {
        return Err(BackendError::Backend(format!(
            "Claim owned by different worker: {owner}"
        )));
    }
    // owner == self: verify the row's task_id matches the request.
    let current: Option<Vec<u8>> = row.try_get("current_task_id").map_err(PgError)?;
    match current {
        Some(bytes) if bytes.as_slice() == task_id.as_bytes().as_slice() => Ok(()),
        _ => Err(BackendError::NotFound(format!("{instance_id}:{task_id}"))),
    }
}

/// Build an [`AvailableTask`] from a snapshot at a task position.
///
/// Takes the snapshot by VALUE and wraps it in `Arc` for the
/// [`AvailableTask::snapshot`] field — no deep clone. Callers must
/// extract `task_id` and any decision fields (bias, retry timing) from
/// the snapshot BEFORE handing it off here, since we move on the way
/// in. Returns `None` when the snapshot isn't `InProgress` at a task
/// position with a resolvable input.
fn build_available_task(
    snapshot: WorkflowSnapshot,
    task_id: glirulus_core::TaskId,
) -> Option<AvailableTask> {
    let completed_empty = match &snapshot.state {
        glirulus_core::snapshot::WorkflowSnapshotState::InProgress {
            completed_tasks, ..
        } => completed_tasks.is_empty(),
        _ => return None,
    };
    let input = if completed_empty {
        snapshot.initial_input_bytes()
    } else {
        snapshot.get_last_task_output()
    };

    input.map(|input_bytes| AvailableTask {
        instance_id: snapshot.instance_id.clone(),
        task_id,
        input: input_bytes,
        workflow_definition_hash: snapshot.definition_hash,
        trace_parent: snapshot.trace_parent.clone(),
        snapshot: std::sync::Arc::new(snapshot),
    })
}
