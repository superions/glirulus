//! Input validation primitives applied at workflow-API entry points.
//!
//! These bounds keep user-supplied identifiers within sensible limits before
//! they touch persistence: DB indexes, NOTIFY payloads, and log fields all
//! degrade if an identifier or error message can be arbitrarily large or
//! contain control characters.

/// Maximum byte length of a workflow `instance_id`.
///
/// Measured in bytes so the bound matches database storage exactly (Postgres
/// `TEXT` is unbounded but practical index/B-tree behaviour expects short
/// keys). 256 bytes comfortably covers UUIDs, ULIDs, ULID+prefix, and the
/// usual `"<service>-<correlation>"` style without invoking arbitrary user
/// data as a primary-key column.
pub const MAX_INSTANCE_ID_LEN: usize = 256;

/// Maximum byte length of a signal name.
pub const MAX_SIGNAL_NAME_LEN: usize = 256;

/// Maximum byte length of a worker identifier.
pub const MAX_WORKER_ID_LEN: usize = 256;

/// Maximum number of tags on a single task.
pub const MAX_TASK_TAGS: usize = 64;

/// Maximum byte length of a single task tag.
pub const MAX_TASK_TAG_LEN: usize = 128;

/// Maximum byte length of a persisted error or panic message (16 KiB).
pub const MAX_ERROR_MESSAGE_BYTES: usize = 16 * 1024;

/// Reasons [`validate_instance_id`] may reject an input.
#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
pub enum InvalidInstanceId {
    /// The supplied id was empty.
    #[error("instance_id must not be empty")]
    Empty,
    /// The supplied id exceeded [`MAX_INSTANCE_ID_LEN`] bytes.
    #[error("instance_id length {len} exceeds maximum {max} bytes")]
    TooLong {
        /// Length of the rejected id in bytes.
        len: usize,
        /// The enforced maximum (= [`MAX_INSTANCE_ID_LEN`]).
        max: usize,
    },
    /// The supplied id contained NUL or control characters.
    #[error("instance_id must not contain NUL or control characters")]
    ControlCharacters,
}

/// Returns `true` if `value` contains any NUL or Unicode control character.
#[must_use]
pub fn contains_control_chars(value: &str) -> bool {
    value.chars().any(|c| c == '\0' || c.is_control())
}

/// Validate a user-supplied workflow `instance_id` at the API boundary.
///
/// Run/resume entry points call this once before any DB I/O so a malformed id
/// fails fast and consistently — same error shape across single-process,
/// distributed, and FFI runners.
///
/// # Errors
///
/// - [`InvalidInstanceId::Empty`] if `instance_id` is the empty string.
/// - [`InvalidInstanceId::TooLong`] if `instance_id.len() > MAX_INSTANCE_ID_LEN`.
/// - [`InvalidInstanceId::ControlCharacters`] if `instance_id` contains NUL or control characters.
pub fn validate_instance_id(instance_id: &str) -> Result<(), InvalidInstanceId> {
    if instance_id.is_empty() {
        return Err(InvalidInstanceId::Empty);
    }
    if instance_id.len() > MAX_INSTANCE_ID_LEN {
        return Err(InvalidInstanceId::TooLong {
            len: instance_id.len(),
            max: MAX_INSTANCE_ID_LEN,
        });
    }
    if contains_control_chars(instance_id) {
        return Err(InvalidInstanceId::ControlCharacters);
    }
    Ok(())
}

/// Validate a signal name before persisting or querying it.
///
/// # Errors
///
/// Returns an error string if `signal_name` is empty, exceeds
/// [`MAX_SIGNAL_NAME_LEN`], or contains NUL/control characters.
pub fn validate_signal_name(signal_name: &str) -> Result<(), String> {
    if signal_name.is_empty() {
        return Err("signal_name must not be empty".into());
    }
    if signal_name.len() > MAX_SIGNAL_NAME_LEN {
        return Err(format!(
            "signal_name length {} exceeds maximum {MAX_SIGNAL_NAME_LEN} bytes",
            signal_name.len()
        ));
    }
    if contains_control_chars(signal_name) {
        return Err("signal_name must not contain NUL or control characters".into());
    }
    Ok(())
}

/// Validate a worker identifier before claiming or extending tasks.
///
/// # Errors
///
/// Returns an error string if `worker_id` is empty, exceeds
/// [`MAX_WORKER_ID_LEN`], or contains NUL/control characters.
pub fn validate_worker_id(worker_id: &str) -> Result<(), String> {
    if worker_id.is_empty() {
        return Err("worker_id must not be empty".into());
    }
    if worker_id.len() > MAX_WORKER_ID_LEN {
        return Err(format!(
            "worker_id length {} exceeds maximum {MAX_WORKER_ID_LEN} bytes",
            worker_id.len()
        ));
    }
    if contains_control_chars(worker_id) {
        return Err("worker_id must not contain NUL or control characters".into());
    }
    Ok(())
}

/// Validate a slice of task affinity tags.
///
/// # Errors
///
/// Returns an error string if the tag count exceeds [`MAX_TASK_TAGS`] or any
/// tag is empty, exceeds [`MAX_TASK_TAG_LEN`], or contains NUL/control characters.
pub fn validate_task_tags(tags: &[String]) -> Result<(), String> {
    if tags.len() > MAX_TASK_TAGS {
        return Err(format!(
            "task_tags count {} exceeds maximum {MAX_TASK_TAGS}",
            tags.len()
        ));
    }
    for tag in tags {
        if tag.is_empty() {
            return Err("task tag must not be empty".into());
        }
        if tag.len() > MAX_TASK_TAG_LEN {
            return Err(format!(
                "task tag length {} exceeds maximum {MAX_TASK_TAG_LEN} bytes",
                tag.len()
            ));
        }
        if contains_control_chars(tag) {
            return Err("task tag must not contain NUL or control characters".into());
        }
    }
    Ok(())
}

/// Truncate a persisted error or panic message to at most
/// [`MAX_ERROR_MESSAGE_BYTES`] bytes on a valid UTF-8 character boundary.
#[must_use]
pub fn truncate_error_message(msg: &str) -> String {
    const SUFFIX: &str = "... [truncated]";
    if msg.len() <= MAX_ERROR_MESSAGE_BYTES {
        return msg.to_owned();
    }
    let budget = MAX_ERROR_MESSAGE_BYTES.saturating_sub(SUFFIX.len());
    let mut end = budget;
    while end > 0 && !msg.is_char_boundary(end) {
        end -= 1;
    }
    let prefix = msg.get(..end).unwrap_or("");
    let mut out = String::with_capacity(prefix.len() + SUFFIX.len());
    out.push_str(prefix);
    out.push_str(SUFFIX);
    out
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;

    #[test]
    fn accepts_typical_ids() {
        validate_instance_id("a").unwrap();
        validate_instance_id("order-12345").unwrap();
        validate_instance_id("01HQK4P9P0V7S6XQGZ9N3M2RF7").unwrap(); // ULID
    }

    #[test]
    fn rejects_empty() {
        assert_eq!(validate_instance_id(""), Err(InvalidInstanceId::Empty));
    }

    #[test]
    fn accepts_exactly_max() {
        let s = "x".repeat(MAX_INSTANCE_ID_LEN);
        validate_instance_id(&s).unwrap();
    }

    #[test]
    fn rejects_one_byte_too_long() {
        let s = "x".repeat(MAX_INSTANCE_ID_LEN + 1);
        let err = validate_instance_id(&s).unwrap_err();
        assert_eq!(
            err,
            InvalidInstanceId::TooLong {
                len: MAX_INSTANCE_ID_LEN + 1,
                max: MAX_INSTANCE_ID_LEN,
            }
        );
    }

    #[test]
    fn rejects_nul_and_control_characters() {
        assert_eq!(
            validate_instance_id("wf\0bad"),
            Err(InvalidInstanceId::ControlCharacters)
        );
        assert_eq!(
            validate_instance_id("wf\nbad"),
            Err(InvalidInstanceId::ControlCharacters)
        );
        assert_eq!(
            validate_instance_id("wf\x1fbad"),
            Err(InvalidInstanceId::ControlCharacters)
        );
        assert!(validate_signal_name("sig\0name").is_err());
        assert!(validate_worker_id("worker\r1").is_err());
        assert!(validate_task_tags(&["ok".into(), "bad\ntag".into()]).is_err());
    }

    #[test]
    fn enforces_signal_worker_and_tag_bounds() {
        assert!(validate_signal_name("").is_err());
        assert!(validate_signal_name(&"s".repeat(MAX_SIGNAL_NAME_LEN + 1)).is_err());
        assert!(validate_signal_name(&"s".repeat(MAX_SIGNAL_NAME_LEN)).is_ok());

        assert!(validate_worker_id("").is_err());
        assert!(validate_worker_id(&"w".repeat(MAX_WORKER_ID_LEN + 1)).is_err());
        assert!(validate_worker_id(&"w".repeat(MAX_WORKER_ID_LEN)).is_ok());

        let too_many: Vec<String> = (0..=MAX_TASK_TAGS).map(|i| format!("t{i}")).collect();
        assert!(validate_task_tags(&too_many).is_err());
        assert!(validate_task_tags(&["x".repeat(MAX_TASK_TAG_LEN + 1)]).is_err());
        assert!(validate_task_tags(&[String::new()]).is_err());
        assert!(validate_task_tags(&["gpu".into(), "eu-west".into()]).is_ok());
    }

    #[test]
    fn truncates_error_message_on_utf8_boundary() {
        let short = "normal error";
        assert_eq!(truncate_error_message(short), short);

        // 4-byte emoji repeated past 16 KiB
        let long = "🔥".repeat(MAX_ERROR_MESSAGE_BYTES);
        let truncated = truncate_error_message(&long);
        assert!(truncated.len() <= MAX_ERROR_MESSAGE_BYTES);
        assert!(truncated.ends_with("... [truncated]"));
    }
}
