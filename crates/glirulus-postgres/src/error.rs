//! Error mapping from sqlx to `BackendError`.

use glirulus_persistence::BackendError;

/// Map a [`sqlx::Error`] into a [`BackendError`].
impl From<sqlx::Error> for PgError {
    fn from(e: sqlx::Error) -> Self {
        Self(e)
    }
}

/// Newtype wrapper so we can implement `Into<BackendError>` without orphan rules.
pub(crate) struct PgError(pub sqlx::Error);

impl From<PgError> for BackendError {
    fn from(e: PgError) -> Self {
        match e.0 {
            sqlx::Error::RowNotFound => BackendError::NotFound(e.0.to_string()),
            other => BackendError::Backend(other.to_string()),
        }
    }
}

/// Returns `true` when `err` is a transient PostgreSQL failure safe to retry
/// (serialization failure, deadlock, connection drop, or pool timeout).
pub(crate) fn is_transient_pg_error(err: &sqlx::Error) -> bool {
    match err {
        sqlx::Error::Io(_) | sqlx::Error::PoolTimedOut => true,
        sqlx::Error::Database(db_err) => matches!(
            db_err.code().as_deref(),
            Some("40001" | "40P01" | "57P01" | "57P02" | "57P03" | "08000" | "08003" | "08006")
        ),
        _ => false,
    }
}
