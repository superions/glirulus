//! `PostgresBackend` struct and constructors.

use std::sync::Arc;
use std::time::Duration;

use glirulus_core::codec::{self, CodecIdentity, Decoder, Encoder};
use glirulus_core::snapshot::WorkflowSnapshot;
use glirulus_core::snapshot_format;
use glirulus_persistence::BackendError;
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgPool, Row};

use crate::error::PgError;
use crate::wakeup::LazyWakeupListener;

/// Minimum supported PostgreSQL major version.
const MIN_PG_MAJOR_VERSION: u32 = 13;

/// Connection-pool configuration for the Postgres backend.
///
/// All fields are optional; unset fields fall back to sqlx defaults
/// (e.g. `max_connections = 10`, no idle/lifetime caps, no session-level
/// timeouts).
///
/// `statement_timeout` and `idle_in_transaction_session_timeout` are applied
/// at the *session* level via `SET` on every newly-acquired connection, so
/// they affect every query the pool serves without requiring a server-side
/// configuration change.
///
/// Construct via `PoolOptions::default()` and field-assign, or pass directly
/// to [`PostgresBackend::connect_with_options`].
#[derive(Debug, Clone, Default)]
pub struct PoolOptions {
    /// Maximum number of connections held by the pool. sqlx default: 10.
    pub max_connections: Option<u32>,
    /// Minimum number of connections kept warm. sqlx default: 0.
    pub min_connections: Option<u32>,
    /// Time to wait for a connection from the pool before erroring out.
    pub acquire_timeout: Option<Duration>,
    /// Drop connections idle for longer than this.
    pub idle_timeout: Option<Duration>,
    /// Recycle connections older than this regardless of idle state.
    pub max_lifetime: Option<Duration>,
    /// `statement_timeout` value applied to every connection. Aborts queries
    /// that run longer than this duration.
    ///
    /// Note: sub-millisecond and zero durations are floored at 1 ms, because
    /// PG interprets a `0` value as "timeout disabled" — the opposite of
    /// what such a tight bound would suggest. Pass `None` to leave the
    /// server default in place (typically no timeout).
    pub statement_timeout: Option<Duration>,
    /// `idle_in_transaction_session_timeout` value applied to every
    /// connection. Aborts transactions that sit idle for longer than this
    /// duration, releasing the connection and unblocking VACUUM.
    ///
    /// Subject to the same sub-millisecond floor as [`statement_timeout`](
    /// Self::statement_timeout).
    pub idle_in_transaction_session_timeout: Option<Duration>,
}

/// PostgreSQL persistence backend for Sayiir workflows.
///
/// Generic over a [`SnapshotCodec`](glirulus_core::codec::SnapshotCodec) that
/// serializes durable workflow snapshots into the versioned `BYTEA` envelope
/// (`JsonCodec` is the canonical durable snapshot codec; `RkyvCodec` is scoped
/// to task-payload serialization).
///
/// # Example (with `glirulus-runtime` JSON codec)
///
/// ```rust,no_run
/// use glirulus_postgres::PostgresBackend;
/// use glirulus_runtime::serialization::JsonCodec;
///
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// let backend = PostgresBackend::<JsonCodec>::connect("postgresql://localhost/sayiir").await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct PostgresBackend<C> {
    pub(crate) pool: PgPool,
    pub(crate) codec: C,
    pub(crate) decode_limits: snapshot_format::DecodeLimits,
    pub(crate) wakeup: Arc<LazyWakeupListener>,
    pub(crate) eligible_definitions: Arc<std::sync::RwLock<Option<Vec<Vec<u8>>>>>,
    pub(crate) wait_arbitrator:
        Arc<std::sync::RwLock<Option<Arc<dyn crate::signal_store::WaitArbitrator>>>>,
}

impl<C> PostgresBackend<C>
where
    C: Default,
{
    /// Connect to Postgres with sqlx pool defaults and run migrations.
    ///
    /// Equivalent to [`Self::connect_with_options`] called with
    /// [`PoolOptions::default()`]. Use that method instead when you need to
    /// tune pool size or session-level timeouts.
    ///
    /// # Errors
    ///
    /// Returns an error if the connection or migration fails.
    pub async fn connect(url: &str) -> Result<Self, BackendError> {
        Self::connect_with_options(url, PoolOptions::default()).await
    }

    /// Connect to Postgres with explicit pool options and run migrations.
    ///
    /// Field-level details on each option are documented on [`PoolOptions`].
    /// `statement_timeout` and `idle_in_transaction_session_timeout` are
    /// installed via an `after_connect` hook that runs `SET` on every
    /// freshly-acquired connection.
    ///
    /// # Errors
    ///
    /// Returns an error if the connection, the `SET` hooks, or the migration
    /// fail.
    pub async fn connect_with_options(
        url: &str,
        options: PoolOptions,
    ) -> Result<Self, BackendError> {
        let mut builder = PgPoolOptions::new();
        if let Some(n) = options.max_connections {
            builder = builder.max_connections(n);
        }
        if let Some(n) = options.min_connections {
            builder = builder.min_connections(n);
        }
        if let Some(d) = options.acquire_timeout {
            builder = builder.acquire_timeout(d);
        }
        if let Some(d) = options.idle_timeout {
            builder = builder.idle_timeout(d);
        }
        if let Some(d) = options.max_lifetime {
            builder = builder.max_lifetime(d);
        }

        // Session-level GUCs applied on every new connection so the limits
        // hold uniformly across the pool, including across recycles.
        //
        // PG's `SET` is a utility statement and does not accept bind
        // parameters, so we go through `set_config(name, value, is_local)`
        // — a regular function call that does — to keep the safe-by-default
        // pattern of never interpolating values into SQL text. `is_local =
        // false` makes the setting session-scoped (equivalent to `SET`).
        // The value is passed as text in milliseconds; both timeouts treat a
        // bare integer string as ms.
        let stmt_to = options.statement_timeout;
        let idle_tx_to = options.idle_in_transaction_session_timeout;
        if stmt_to.is_some() || idle_tx_to.is_some() {
            builder = builder.after_connect(move |conn, _meta| {
                Box::pin(async move {
                    if let Some(d) = stmt_to {
                        sqlx::query("SELECT set_config('statement_timeout', $1, false)")
                            .bind(duration_to_ms(d).to_string())
                            .execute(&mut *conn)
                            .await?;
                    }
                    if let Some(d) = idle_tx_to {
                        sqlx::query(
                            "SELECT set_config('idle_in_transaction_session_timeout', $1, false)",
                        )
                        .bind(duration_to_ms(d).to_string())
                        .execute(&mut *conn)
                        .await?;
                    }
                    Ok(())
                })
            });
        }

        let pool = builder.connect(url).await.map_err(PgError)?;
        Self::init(pool).await
    }

    /// Use an existing connection pool and run migrations.
    ///
    /// Prefer [`Self::connect_with_options`] when you only want to tune
    /// standard pool knobs — this method is meant for callers who need full
    /// control over the sqlx `PgPool` (custom TLS, listeners, etc.).
    ///
    /// # Errors
    ///
    /// Returns an error if the migration fails.
    pub async fn connect_with(pool: PgPool) -> Result<Self, BackendError> {
        Self::init(pool).await
    }

    /// Attach a caller-managed pool/schema without running library DDL.
    ///
    /// Verifies PostgreSQL server version and validates all 6 required workflow
    /// tables plus migration `010` and `011` columns/types via [`verify_pool_schema`].
    /// Does **not** spawn a `LISTEN` connection until [`Self::enable_wakeup_listener`]
    /// or `wait_for_wakeup` is called.
    ///
    /// # Errors
    ///
    /// Returns an error if the PostgreSQL server version check or schema verification fails.
    pub async fn from_pool_without_migrations(pool: PgPool) -> Result<Self, BackendError> {
        check_pg_version(&pool).await?;
        verify_pool_schema(&pool).await?;
        Ok(Self {
            wakeup: Arc::new(LazyWakeupListener::new(pool.clone())),
            pool,
            codec: C::default(),
            decode_limits: snapshot_format::DecodeLimits::default(),
            eligible_definitions: Arc::new(std::sync::RwLock::new(None)),
            wait_arbitrator: Arc::new(std::sync::RwLock::new(None)),
        })
    }

    /// Verify that the attached database contains all 6 required workflow tables
    /// and all migration `010` / `011` columns and `BIGINT` version types.
    ///
    /// # Errors
    ///
    /// Returns [`BackendError::Backend`] naming the first missing table, column,
    /// or incompatible column type.
    pub async fn verify_schema(&self) -> Result<(), BackendError> {
        verify_pool_schema(&self.pool).await
    }

    /// Configure the bounded capacity of the lazy `LISTEN/NOTIFY` wakeup channel.
    ///
    /// Must be called before the listener starts (i.e. before the first
    /// `wait_for_wakeup` or [`Self::enable_wakeup_listener`] call). Values less
    /// than `1` are clamped to `1`.
    #[must_use]
    pub fn with_wakeup_channel_capacity(self, capacity: usize) -> Self {
        self.wakeup.set_capacity(capacity);
        self
    }

    /// Configure maximum framed snapshot and payload byte caps enforced when
    /// decoding stored snapshots (default: 64 MiB).
    #[must_use]
    pub fn with_decode_limits(mut self, limits: snapshot_format::DecodeLimits) -> Self {
        self.decode_limits = limits;
        self
    }

    /// Eagerly start the background `LISTEN sayiir_task_ready` connection.
    ///
    /// Workers start the listener automatically on their first `wait_for_wakeup`
    /// call; client-only callers should leave it disabled to avoid holding an
    /// idle `LISTEN` connection.
    pub fn enable_wakeup_listener(&self) {
        self.wakeup.enable();
    }

    /// Returns `true` if the background `LISTEN` connection has been started.
    #[must_use]
    pub fn is_wakeup_listener_active(&self) -> bool {
        self.wakeup.is_active()
    }

    /// Limit polling to locally registered definitions before applying LIMIT.
    /// None retains the upstream unrestricted behavior; Some(empty) admits none.
    pub fn set_eligible_definitions(&self, hashes: Vec<glirulus_core::DefinitionHash>) {
        *self
            .eligible_definitions
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(
            hashes
                .into_iter()
                .map(|hash| hash.as_bytes().to_vec())
                .collect(),
        );
    }

    /// Install optional caller-owned outcome/deadline/stop arbitration.
    /// It runs before engine row locks on the same transaction connection;
    /// the admitting operation or caller retains transaction ownership.
    pub fn set_wait_arbitrator(&self, arbitrator: Arc<dyn crate::signal_store::WaitArbitrator>) {
        *self
            .wait_arbitrator
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(arbitrator);
    }

    async fn init(pool: PgPool) -> Result<Self, BackendError> {
        check_pg_version(&pool).await?;

        tracing::info!("running postgres migrations");
        sqlx::migrate!("./migrations")
            .run(&pool)
            .await
            .map_err(|e| BackendError::Backend(format!("migration failed: {e}")))?;

        let wakeup = Arc::new(LazyWakeupListener::new(pool.clone()));

        tracing::info!("postgres backend ready");
        Ok(Self {
            pool,
            codec: C::default(),
            decode_limits: snapshot_format::DecodeLimits::default(),
            wakeup,
            eligible_definitions: Arc::new(std::sync::RwLock::new(None)),
            wait_arbitrator: Arc::new(std::sync::RwLock::new(None)),
        })
    }
}

impl<C> PostgresBackend<C>
where
    C: Encoder + CodecIdentity + codec::sealed::EncodeValue<WorkflowSnapshot>,
{
    /// Encode a snapshot using the configured codec, wrapped in the durable
    /// [`snapshot_format`](glirulus_core::snapshot_format) envelope.
    pub(crate) fn encode(&self, snapshot: &WorkflowSnapshot) -> Result<Vec<u8>, BackendError> {
        snapshot_format::encode_framed(&self.codec, snapshot)
            .map_err(|e| BackendError::Serialization(e.to_string()))
    }

    /// Encode the outputs-stripped blob + its SHA-256, without cloning.
    ///
    /// Destructive: strips task outputs in place, no restore. For callers that
    /// own the snapshot, read only metadata after, and drop it on commit
    /// (`save_task_result`, the signal-store `check_and_*` paths). Callers that
    /// read outputs back after encoding use
    /// [`encode_blob_preserving`](Self::encode_blob_preserving).
    pub(crate) fn encode_blob(
        &self,
        snapshot: &mut WorkflowSnapshot,
    ) -> Result<(Vec<u8>, [u8; 32]), BackendError> {
        snapshot.strip_task_outputs();
        let data = self.encode(snapshot)?;
        let hash = crate::history::snapshot_hash(&data);
        Ok((data, hash))
    }

    /// Like [`encode_blob`] but restores the task outputs after encoding,
    /// so the snapshot is logically unchanged on return (including on the
    /// encode-error path). Costs an extra O(n) hydrate; only use it when
    /// the caller reads outputs back after encoding.
    pub(crate) fn encode_blob_preserving(
        &self,
        snapshot: &mut WorkflowSnapshot,
    ) -> Result<(Vec<u8>, [u8; 32]), BackendError> {
        let outputs = snapshot.take_task_outputs();
        let encoded = self.encode(snapshot);
        snapshot.hydrate_task_outputs(outputs);
        let data = encoded?;
        let hash = crate::history::snapshot_hash(&data);
        Ok((data, hash))
    }
}

impl<C> PostgresBackend<C>
where
    C: Decoder + CodecIdentity + codec::sealed::DecodeValue<WorkflowSnapshot>,
{
    /// Decode a snapshot from a durable blob: parse the
    /// [`snapshot_format`](glirulus_core::snapshot_format) envelope, validate the
    /// codec id matches the configured codec, then decode the payload.
    pub(crate) fn decode(&self, data: &[u8]) -> Result<WorkflowSnapshot, BackendError> {
        snapshot_format::decode_framed_with_limits(&self.codec, data, self.decode_limits)
            .map_err(|e| BackendError::Serialization(e.to_string()))
    }
}

/// Query `SHOW server_version_num` and reject versions below [`MIN_PG_MAJOR_VERSION`].
///
/// PostgreSQL encodes its version as a single integer: major * 10000 + minor.
/// For example 130005 = 13.5, 170001 = 17.1.
async fn check_pg_version(pool: &PgPool) -> Result<(), BackendError> {
    let row = sqlx::query("SHOW server_version_num")
        .fetch_one(pool)
        .await
        .map_err(PgError)?;

    let version_str: &str = row.try_get("server_version_num").map_err(PgError)?;
    let version_num: u32 = version_str.parse().map_err(|e| {
        BackendError::Backend(format!(
            "failed to parse server_version_num '{version_str}': {e}"
        ))
    })?;

    let major = version_num / 10000;
    tracing::info!(pg_version = major, "connected to PostgreSQL {major}");

    if major < MIN_PG_MAJOR_VERSION {
        return Err(BackendError::Backend(format!(
            "PostgreSQL {major} is not supported (minimum: {MIN_PG_MAJOR_VERSION})"
        )));
    }

    Ok(())
}

/// Convert a [`Duration`] to a millisecond count usable as a PG GUC value.
///
/// PG accepts these timeouts as signed 4-byte integers (ms). Two edge cases:
///
/// * Any `Duration` smaller than 1 ms (including [`Duration::ZERO`]) would
///   quantize to `0`, which Postgres interprets as **disabling** the timeout
///   — the opposite of a caller asking for "as tight as possible." We floor
///   at 1 ms so sub-millisecond inputs still produce an active timeout.
/// * Durations longer than `i32::MAX` ms (~24.8 days) saturate at the
///   max representable value. No realistic configuration hits this in
///   practice, but it's an explicit choice over a panic or wraparound.
fn duration_to_ms(d: Duration) -> i32 {
    let ms = d.as_millis();
    if ms == 0 {
        1
    } else {
        i32::try_from(ms).unwrap_or(i32::MAX)
    }
}

/// Required `(table_name, column_name, expected_type_prefix)` entries checked by
/// [`verify_pool_schema`]. Covers all 6 Glirulus tables plus migration `010`
/// (correlated events / `signal_name`) and migration `011` (`generation`,
/// `BIGINT` `history_version` / `version`).
const REQUIRED_SCHEMA_COLUMNS: &[(&str, &str, Option<&str>)] = &[
    // sayiir_workflow_snapshots (migrations 001..011)
    ("sayiir_workflow_snapshots", "instance_id", None),
    ("sayiir_workflow_snapshots", "definition_hash", None),
    ("sayiir_workflow_snapshots", "status", None),
    ("sayiir_workflow_snapshots", "current_task_id", None),
    ("sayiir_workflow_snapshots", "completed_task_count", None),
    ("sayiir_workflow_snapshots", "error", None),
    ("sayiir_workflow_snapshots", "position_kind", None),
    ("sayiir_workflow_snapshots", "delay_wake_at", None),
    ("sayiir_workflow_snapshots", "task_priority", None),
    ("sayiir_workflow_snapshots", "task_tags", None),
    ("sayiir_workflow_snapshots", "trace_parent", None),
    ("sayiir_workflow_snapshots", "data_hash", None),
    ("sayiir_workflow_snapshots", "started_at", None),
    ("sayiir_workflow_snapshots", "updated_at", None),
    ("sayiir_workflow_snapshots", "completed_at", None),
    // Migration 010
    ("sayiir_workflow_snapshots", "signal_name", None),
    // Migration 011 (widened to BIGINT)
    (
        "sayiir_workflow_snapshots",
        "history_version",
        Some("bigint"),
    ),
    // sayiir_workflow_snapshot_history (migrations 001..011)
    ("sayiir_workflow_snapshot_history", "instance_id", None),
    (
        "sayiir_workflow_snapshot_history",
        "version",
        Some("bigint"),
    ),
    ("sayiir_workflow_snapshot_history", "status", None),
    ("sayiir_workflow_snapshot_history", "current_task_id", None),
    ("sayiir_workflow_snapshot_history", "data", None),
    ("sayiir_workflow_snapshot_history", "data_hash", None),
    // sayiir_workflow_tasks
    ("sayiir_workflow_tasks", "instance_id", None),
    ("sayiir_workflow_tasks", "task_id", None),
    ("sayiir_workflow_tasks", "status", None),
    ("sayiir_workflow_tasks", "completed_at", None),
    ("sayiir_workflow_tasks", "error", None),
    ("sayiir_workflow_tasks", "output", None),
    // sayiir_workflow_events (including migration 010 columns)
    ("sayiir_workflow_events", "id", None),
    ("sayiir_workflow_events", "instance_id", None),
    ("sayiir_workflow_events", "signal_name", None),
    ("sayiir_workflow_events", "payload", None),
    ("sayiir_workflow_events", "event_id", Some("uuid")),
    ("sayiir_workflow_events", "accepted_at", None),
    ("sayiir_workflow_events", "consumed_at", None),
    // sayiir_workflow_signals
    ("sayiir_workflow_signals", "instance_id", None),
    ("sayiir_workflow_signals", "kind", None),
    ("sayiir_workflow_signals", "reason", None),
    ("sayiir_workflow_signals", "requested_by", None),
    ("sayiir_workflow_signals", "created_at", None),
    // sayiir_workflow_claims (including migration 011 fencing generation)
    ("sayiir_workflow_claims", "instance_id", None),
    ("sayiir_workflow_claims", "task_id", None),
    ("sayiir_workflow_claims", "worker_id", None),
    ("sayiir_workflow_claims", "expires_at", None),
    ("sayiir_workflow_claims", "generation", Some("bigint")),
];

/// Required workflow tables checked by [`verify_pool_schema`].
const REQUIRED_SCHEMA_TABLES: &[&str] = &[
    "sayiir_workflow_snapshots",
    "sayiir_workflow_snapshot_history",
    "sayiir_workflow_tasks",
    "sayiir_workflow_events",
    "sayiir_workflow_signals",
    "sayiir_workflow_claims",
];

/// Verify that `pool` exposes all 6 Glirulus workflow tables and all columns
/// and types required through migration `011` (`010` correlated event columns,
/// `011` `generation BIGINT` and `BIGINT` history versions).
///
/// Uses `to_regclass(...)` and `pg_catalog.pg_attribute`, so it respects the
/// connection's `search_path` without scanning any workflow data.
///
/// # Errors
///
/// Returns [`BackendError::Backend`] if any required table or column is missing
/// or has an incompatible PostgreSQL type.
pub async fn verify_pool_schema(pool: &PgPool) -> Result<(), BackendError> {
    let tables: Vec<&str> = REQUIRED_SCHEMA_TABLES.to_vec();
    let rows = sqlx::query(
        "SELECT req.table_name,
                to_regclass(req.table_name) IS NOT NULL AS table_exists,
                a.attname AS column_name,
                format_type(a.atttypid, a.atttypmod) AS column_type
         FROM unnest($1::text[]) AS req(table_name)
         LEFT JOIN pg_catalog.pg_attribute a
           ON a.attrelid = to_regclass(req.table_name)
          AND a.attnum > 0
          AND NOT a.attisdropped",
    )
    .bind(&tables)
    .fetch_all(pool)
    .await
    .map_err(PgError)?;

    let mut present_tables = std::collections::HashSet::new();
    let mut columns: std::collections::HashMap<(String, String), String> =
        std::collections::HashMap::new();

    for row in rows {
        let table_name: String = row.try_get("table_name").map_err(PgError)?;
        let table_exists: bool = row.try_get("table_exists").map_err(PgError)?;
        if table_exists {
            present_tables.insert(table_name.clone());
        }
        let col_name: Option<String> = row.try_get("column_name").map_err(PgError)?;
        let col_type: Option<String> = row.try_get("column_type").map_err(PgError)?;
        if let (Some(col), Some(ty)) = (col_name, col_type) {
            columns.insert((table_name, col), ty);
        }
    }

    for &table in REQUIRED_SCHEMA_TABLES {
        if !present_tables.contains(table) {
            return Err(BackendError::Backend(format!(
                "schema verification failed: required table '{table}' is missing"
            )));
        }
    }

    for &(table, col, expected_type) in REQUIRED_SCHEMA_COLUMNS {
        let Some(actual_type) = columns.get(&(table.to_string(), col.to_string())) else {
            return Err(BackendError::Backend(format!(
                "schema verification failed: required column '{table}.{col}' is missing"
            )));
        };
        if let Some(expected) = expected_type
            && actual_type != expected
        {
            return Err(BackendError::Backend(format!(
                "schema verification failed: column '{table}.{col}' has type '{actual_type}', expected '{expected}'"
            )));
        }
    }

    Ok(())
}
