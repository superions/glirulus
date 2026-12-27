-- SPDX-License-Identifier: MIT
-- Copyright (c) 2026 Daniel Scharf
-- Glirulus 2.1.0 unified additive schema migration:
-- 1. Monotonic fencing generation on sayiir_workflow_claims.
-- 2. Widen history_version / version counters from INT to BIGINT.
-- 3. Partial indexes for migration-010 AtSignal waits, unconsumed events,
--    and Sayiir #152 oldest-first dispatch.

ALTER TABLE sayiir_workflow_claims
    ADD COLUMN IF NOT EXISTS generation BIGINT NOT NULL DEFAULT 1;

ALTER TABLE sayiir_workflow_snapshots
    ALTER COLUMN history_version TYPE BIGINT;

ALTER TABLE sayiir_workflow_snapshot_history
    ALTER COLUMN version TYPE BIGINT;

CREATE INDEX IF NOT EXISTS idx_snapshots_atsignal_ready
    ON sayiir_workflow_snapshots (updated_at ASC, instance_id ASC)
    WHERE status = 'InProgress' AND position_kind = 'AtSignal';

CREATE INDEX IF NOT EXISTS idx_events_unconsumed
    ON sayiir_workflow_events (instance_id, signal_name, id)
    WHERE consumed_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_snapshots_dispatch_oldest
    ON sayiir_workflow_snapshots (updated_at ASC, instance_id ASC)
    WHERE status = 'InProgress';
