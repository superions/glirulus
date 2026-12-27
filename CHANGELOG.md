# Changelog

All notable changes to the Glirulus crate cohort (`glirulus-core`,
`glirulus-persistence`, `glirulus-macros`, `glirulus-runtime`,
`glirulus-postgres`) are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and Glirulus follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [2.1.0] - 2026-12-27

### Security & CI
- Removed the placeholder SLSA release workflow and added SHA-pinned CI and
  security audit workflows (`.github/workflows/ci.yml`, `.github/workflows/audit.yml`),
  `deny.toml`, `SECURITY.md`, and `CHANGELOG.md`.
- Enforced `#![forbid(unsafe_code)]` across all five crates and strict
  panic/unwrap/expect/indexing clippy denials across all five crates.
- Standardized MSRV at `rust-version = "1.95"` across all five crates and
  replaced `Duration::from_mins`/`Duration::from_hours` with `Duration::from_secs`.
- Removed `nanoserde` from `glirulus-persistence` and replaced `TaskWakeupHint`
  serialization with a bounded manual binary codec rejecting malformed or
  oversized payloads before allocation.
- Guarded PostgreSQL `pg_notify` wakeup hints against the 8000-byte payload cap
  (incrementing `WAKEUP_DROPS` and falling back to polling) and stopped logging
  raw untrusted `NOTIFY` payloads at `WARN`.
- Replaced all 34 unchecked `sqlx::Row::get(...)` calls in `glirulus-postgres`
  with `row.try_get(...)` (including nullable `accepted_at`), added input
  validation bounds, domain-separated advisory locks (`0x474c4952`), 16 KiB
  persisted error truncation, redacted `WorkflowSnapshot` `Debug` payloads, and
  non-panicking `.try_init()` in `trace_context.rs`.
- Refreshed dependencies (`serde_json >= 1.0.157`, `tokio >= 1.55`, `sha2 0.11`,
  `opentelemetry 0.33`, `tracing-opentelemetry 0.34`, `darling 0.24`,
  `testcontainers 0.29`, `testcontainers-modules 0.16`, minimal `backon`
  features), clearing `serde_json` CVEs and `astral-tokio-tar` advisories.

### Resilience, Claim Fencing & Schema (`011`)
- Added unified additive migration `011_fencing_history_bigint_and_indexes.sql`
  (`sayiir_workflow_claims.generation BIGINT`, `BIGINT` `history_version` /
  `version` counters, partial indexes for `AtSignal` waits and unconsumed
  events, and oldest-first dispatch index).
- Added additive SemVer-safe claim fencing (`FencedTaskClaim`,
  `BackendError::ClaimLost`, `claim_task_fenced`, `save_snapshot_fenced`,
  `save_task_result_fenced`), rejecting terminal overwrites explicitly and
  holding claims across loop/control completion and post-task status settlement.
- Fixed `extend_task_claim` (`expires_at = now() + ttl WHERE expires_at > now()`),
  moved heartbeats to `(ttl / 4).min(15s)` aborting on `ClaimLost` or 3
  consecutive errors, added independent `sleep_until(deadline)` timeout arms
  (even when `claim_ttl = None`), added heartbeat cancel-signal probing with
  task-local `current_cancellation_token()`, `current_attempt()`,
  `current_max_attempts()`, and `current_fencing_token()`.
- Fixed typed `PooledWorker::spawn` infinite retry loop, prevented worker
  termination on task timeouts, added bounded exponential backoff on transient
  poll/wakeup errors and transient Postgres `save_task_result` errors, and
  adopted two-arm index-ordered `find_available_tasks` dispatch with Rust-side aging.

### Lifecycle, Signals & Bug Fixes
- Fixed `advance_ready_signal_waits` per-row error isolation, `SKIP LOCKED`,
  pending control-signal exclusion, and updated `delay_wake_at` persistence.
- Fixed `unpause()` snapshot output corruption and stale column clearing on
  `check_and_cancel` / `check_and_pause`.
- Fixed cancel/pause deadlocks on idle, backoff, `AtDelay`, `AtSignal`, and
  `Paused` workflows by settling unclaimed pending control signals during
  worker polling and allowing `check_and_cancel` on `Paused` workflows.
- Fixed correlated `event_id` precedence in `advance_signal_in`, avoided orphan
  event inserts on `Expired`/`Stopped`, made `AtDelay` advancement
  transactional with `FOR UPDATE SKIP LOCKED`, propagated `save_snapshot`
  errors in retry/timeout handling, and added atomic `CreateOutcome` /
  `create_snapshot_if_absent_outcome`.
- Fixed `glirulus-macros` `#[inject]`-before-input parameter swapping, checked
  duration multiplication, `max_delay`/`version` attributes, hygienic paths,
  `WorkflowBuilder::with_metadata()` priority/tags propagation,
  `JsonCodec::encode_branch_envelope` error handling, `InMemoryBackend` parity
  bugs, and `PostgresBackend::find_hinted_task` `eligible_definitions` filter.

### Operations & Engine Parity
- Added bounded retention/pruning APIs (`prune_terminal_workflows`,
  `compact_snapshot_history` preserving active `TaskResultStore` baselines,
  `prune_consumed_events`), cursor-paginated `list_workflows(WorkflowFilter)`,
  retained retry-exhaustion metadata on terminal `Failed` snapshots,
  transactional `load_snapshot_in`, and full `verify_schema()` /
  `verify_pool_schema()` covering all 6 tables plus migrations `010`/`011`.
- Added `PooledWorker::with_max_concurrent_tasks(usize)`, lazy/opt-in
  `WakeupListener` (zero idle `LISTEN` connections for client-only callers,
  default `1024` channel capacity, `(instance_id, task_id)` coalescing),
  `WorkerHandle::shutdown_graceful(drain_timeout)`, and the `WorkerObserver`
  lifecycle trait.
- Fixed `PooledWorker` control-flow parity for multi-iteration `Loop`, typed
  `Branch` (plus pluggable `BranchSelector`), `ChildWorkflow`, and `Fork`
  pre-fork input preservation; fixed `CheckpointingRunner` parallel-fork
  checkpointing to eliminate sibling branch clobbering.
- Made `WorkflowContinuation` / `SerializableContinuation` `Drop`,
  `append_to_chain`, and `compute_definition_hash` iterative, added
  configurable `DecodeLimits` (`max_snapshot_bytes` / `max_payload_bytes`),
  and updated `RkyvCodec` with `Default`, `AlignedVec` alignment fallback for
  unaligned `Bytes`, and accurate task-payload documentation.
- Updated `scripts/release.sh` and `scripts/release-cohort.py` to read version
  and migration count dynamically.

## [2.0.0] - 2026-12-26

### Changed
- Upgraded `glirulus-postgres` to `sqlx 0.9`.

## [1.0.0] - 2026-12-20

### Added
- Initial standalone Glirulus release derived from Sayiir 1.0.0 with
  `from_pool_without_migrations`, transactional caller-boundary APIs,
  correlated event replay identity, `WaitArbitrator`, `LiveWorkflowIndex`,
  and bounded worker shutdown.
