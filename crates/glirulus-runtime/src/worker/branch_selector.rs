//! Pluggable branch-selection strategy for [`PooledWorker`](super::PooledWorker).

use bytes::Bytes;
use glirulus_core::error::WorkflowError;

/// Internal codec-independent binary prefix stored by typed [`PooledWorker`](super::PooledWorker)
/// branch key dispatch:
/// `[b"\x00GBR" (4B)][key_len: u32 LE (4B)][key UTF-8][pre_branch_input bytes]`.
pub(crate) const TYPED_BRANCH_KEY_MAGIC: &[u8; 4] = b"\x00GBR";

/// Encode a typed branch routing key together with the pre-branch input bytes
/// into a single durable task-result payload.
#[must_use]
pub(crate) fn encode_typed_branch_checkpoint(key: &str, pre_branch_input: &[u8]) -> Bytes {
    let key_bytes = key.as_bytes();
    let key_len = u32::try_from(key_bytes.len()).unwrap_or(u32::MAX);
    let mut buf = Vec::with_capacity(
        TYPED_BRANCH_KEY_MAGIC.len() + 4 + key_bytes.len() + pre_branch_input.len(),
    );
    buf.extend_from_slice(TYPED_BRANCH_KEY_MAGIC);
    buf.extend_from_slice(&key_len.to_le_bytes());
    buf.extend_from_slice(key_bytes);
    buf.extend_from_slice(pre_branch_input);
    Bytes::from(buf)
}

/// Decode `(key, pre_branch_input)` from a typed branch checkpoint payload
/// produced by [`encode_typed_branch_checkpoint`]. Returns `None` if `payload`
/// does not carry the internal `\0GBR` magic prefix.
#[must_use]
pub(crate) fn decode_typed_branch_checkpoint(payload: &[u8]) -> Option<(&str, &[u8])> {
    let rest = payload.strip_prefix(TYPED_BRANCH_KEY_MAGIC)?;
    let (len_bytes, tail) = rest.split_at_checked(4)?;
    let key_len = u32::from_le_bytes([
        *len_bytes.first()?,
        *len_bytes.get(1)?,
        *len_bytes.get(2)?,
        *len_bytes.get(3)?,
    ]) as usize;
    let (key_bytes, orig_input) = tail.split_at_checked(key_len)?;
    let key = core::str::from_utf8(key_bytes).ok()?;
    Some((key, orig_input))
}

/// Outcome of decoding a branch checkpoint payload into a routing decision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BranchSelection {
    /// Route into the named arm (falling back to the branch's `default` arm if configured).
    Key(String),
    /// Explicitly select a source-authored empty arm (no child task executes;
    /// advance directly to the branch's `next` continuation).
    Empty(String),
}

/// Decodes a branch checkpoint payload into a [`BranchSelection`].
///
/// Decouples [`PooledWorker`](super::PooledWorker) branch routing from any
/// single external JSON schema while allowing applications to plug in their own
/// selector via [`PooledWorker::with_branch_selector`](super::PooledWorker::with_branch_selector).
pub trait BranchSelector: Send + Sync + 'static {
    /// Decode `payload` for `branch_id` into a [`BranchSelection`].
    ///
    /// # Errors
    ///
    /// Returns [`WorkflowError::ResumeError`] if `payload` cannot be interpreted
    /// as a valid branch selection.
    fn select(&self, branch_id: &str, payload: &[u8]) -> Result<BranchSelection, WorkflowError>;
}

/// Default [`BranchSelector`] installed on every [`PooledWorker`](super::PooledWorker).
///
/// Understands:
/// 1. Glirulus's internal codec-independent typed branch checkpoint (`\0GBR`),
/// 2. Plain JSON string keys (e.g. `"fast"`), and
/// 3. External JSON routing projections (`{"routingKey": "<key>", "routingEmpty": <bool>}`)
///    for backwards compatibility with external executors.
#[derive(Debug, Clone, Copy, Default)]
pub struct DefaultBranchSelector;

impl BranchSelector for DefaultBranchSelector {
    fn select(&self, _branch_id: &str, payload: &[u8]) -> Result<BranchSelection, WorkflowError> {
        if let Some((key, _)) = decode_typed_branch_checkpoint(payload) {
            return Ok(BranchSelection::Key(key.to_string()));
        }

        #[cfg(feature = "json")]
        {
            let value: serde_json::Value = serde_json::from_slice(payload).map_err(|_| {
                WorkflowError::ResumeError("branch selector input unavailable".into())
            })?;
            if let Some(key) = value.as_str() {
                return Ok(BranchSelection::Key(key.to_string()));
            }
            if let Some(key) = value.get("routingKey").and_then(serde_json::Value::as_str) {
                let empty = value
                    .get("routingEmpty")
                    .and_then(serde_json::Value::as_bool)
                    .unwrap_or(false);
                return if empty {
                    Ok(BranchSelection::Empty(key.to_string()))
                } else {
                    Ok(BranchSelection::Key(key.to_string()))
                };
            }
            Err(WorkflowError::ResumeError(
                "branch routing key unavailable".into(),
            ))
        }
        #[cfg(not(feature = "json"))]
        {
            Err(WorkflowError::ResumeError(
                "external branch requires a JSON routing projection or custom BranchSelector"
                    .into(),
            ))
        }
    }
}
