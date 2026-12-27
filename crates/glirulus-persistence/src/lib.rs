#![deny(missing_docs)]
#![forbid(unsafe_code)]
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
//! Persistence layer for workflow execution state.
//!
//! This crate provides traits and implementations for persisting workflow
//! execution state, enabling distributed execution with checkpoint/restore
//! capabilities.
//!
//! # Trait Hierarchy
//!
//! The persistence layer is built around focused sub-traits:
//!
//! - **[`SnapshotStore`]**: Core CRUD for workflow snapshots (5 methods).
//! - **[`SignalStore`]**: Cancel + pause signal primitives with default composite
//!   implementations (3 required + 3 default methods).
//! - **[`TaskClaimStore`]**: Distributed task claiming (4 methods, opt-in).
//! - **[`PersistentBackend`]**: Supertrait = `SnapshotStore + SignalStore`,
//!   blanket-implemented so backends never need to impl it directly.
//!
//! A minimal backend only needs **8 methods** (`SnapshotStore` + 3 `SignalStore`
//! primitives) to satisfy `PersistentBackend`.
//!
//! # Example
//!
//! ```rust,no_run
//! use glirulus_persistence::{InMemoryBackend, SnapshotStore};
//! use glirulus_core::snapshot::WorkflowSnapshot;
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! // Create a backend (could be Redis, PostgreSQL, etc.)
//! let backend = InMemoryBackend::new();
//!
//! // Save a snapshot
//! let mut snapshot = WorkflowSnapshot::new("instance-123", glirulus_core::DefinitionHash::from("hash-abc"));
//! backend.save_snapshot(&mut snapshot).await?;
//!
//! // Load it back
//! let loaded = backend.load_snapshot("instance-123").await?;
//! # Ok(())
//! # }
//! ```

mod backend;
mod in_memory;
mod lifecycle;
pub mod validation;

pub use backend::{
    BackendError, CreateOutcome, DEFAULT_WORKFLOW_LIST_LIMIT, MAX_WORKFLOW_LIST_LIMIT,
    PersistentBackend, SignalStore, SnapshotStore, TaskClaimStore, TaskResultStore, TaskWakeupHint,
    WorkflowFilter, WorkflowPage, WorkflowSummary, decode_workflow_cursor, encode_workflow_cursor,
    paginate_workflow_summaries, summary_from_snapshot,
};
pub use glirulus_core::task_claim::FencedTaskClaim;
pub use in_memory::InMemoryBackend;
pub use lifecycle::{PrepareRunOutcome, RunConflict, prepare_run};
