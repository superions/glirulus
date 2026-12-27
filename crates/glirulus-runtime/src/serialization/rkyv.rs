use bytecheck::CheckBytes;
use bytes::Bytes;
use glirulus_core::codec::{CodecIdentity, Decoder, Encoder, sealed};
use glirulus_core::error::BoxError;
use glirulus_core::snapshot_format::CodecId;
use rkyv::rancor::{Error, Strategy};
use rkyv::{Archive, Deserialize, Serialize, from_bytes, to_bytes};

/// A codec that serializes and deserializes **task payloads** (inputs, outputs,
/// branch envelopes, and named fork results) using `rkyv`.
///
/// Durable `PostgreSQL` workflow snapshots always use the versioned JSON envelope
/// (`PostgresBackend::<JsonCodec>`). `RkyvCodec` is scoped to task-payload
/// serialization and transparently copies unaligned input slices into an
/// `rkyv::util::AlignedVec` before validation so zero-copy sliced [`Bytes`]
/// buffers never fail with alignment errors.
///
/// # Example
///
/// ```rust,no_run
/// use rkyv::{Archive, Deserialize, Serialize};
/// use glirulus_runtime::serialization::RkyvCodec;
/// use glirulus_core::codec::*;
///
/// #[derive(Archive, Serialize, Deserialize, Debug, PartialEq)]
/// struct Example {
///     value: i32,
/// }
///
/// let codec = RkyvCodec;
/// let value = Example { value: 42 };
/// let encoded = codec.encode(&value).unwrap();
/// let decoded: Example = codec.decode(encoded).unwrap();
/// assert_eq!(decoded, value);
/// ```
#[derive(Debug, Clone, Copy, Default)]
pub struct RkyvCodec;

/// Deserialize an `rkyv` archive from `bytes`, copying into an aligned buffer
/// only when the slice pointer does not satisfy `align_of::<T::Archived>()`.
fn decode_aligned<T>(bytes: &[u8]) -> Result<T, Error>
where
    T: Archive,
    for<'a> T::Archived: CheckBytes<rkyv::api::high::HighValidator<'a, Error>>,
    T::Archived: Deserialize<T, Strategy<rkyv::de::Pool, Error>>,
{
    let align = core::mem::align_of::<T::Archived>().max(1);
    if (bytes.as_ptr() as usize).is_multiple_of(align) {
        from_bytes::<T, Error>(bytes)
    } else {
        let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(bytes.len());
        aligned.extend_from_slice(bytes);
        from_bytes::<T, Error>(&aligned)
    }
}

impl Encoder for RkyvCodec {}

impl CodecIdentity for RkyvCodec {
    fn codec_id(&self) -> CodecId {
        CodecId::Rkyv
    }
}

impl<T> sealed::EncodeValue<T> for RkyvCodec
where
    T: for<'a> Serialize<
        rkyv::api::high::HighSerializer<
            rkyv::util::AlignedVec,
            rkyv::ser::allocator::ArenaHandle<'a>,
            Error,
        >,
    >,
{
    fn encode_value(&self, value: &T) -> Result<Bytes, BoxError> {
        let aligned_vec = to_bytes::<Error>(value).map_err(|e| -> BoxError {
            format!("Failed to serialize value with rkyv: {e}").into()
        })?;
        let vec: Vec<u8> = aligned_vec.into();
        Ok(Bytes::from(vec))
    }
}

impl Decoder for RkyvCodec {}

impl<T> sealed::DecodeValue<T> for RkyvCodec
where
    T: Archive,
    for<'a> T::Archived: CheckBytes<rkyv::api::high::HighValidator<'a, Error>>,
    T::Archived: Deserialize<T, Strategy<rkyv::de::Pool, Error>>,
{
    fn decode_value(&self, bytes: Bytes) -> Result<T, BoxError> {
        decode_aligned::<T>(&bytes).map_err(|e| -> BoxError {
            format!("Failed to deserialize value with rkyv: {e}").into()
        })
    }
}

impl glirulus_core::codec::EnvelopeCodec for RkyvCodec {
    fn decode_string(&self, bytes: &[u8]) -> Result<String, BoxError> {
        decode_aligned::<String>(bytes)
            .map_err(|e| format!("Failed to decode string with rkyv: {e}").into())
    }

    fn encode_branch_envelope(&self, key: &str, result_bytes: &[u8]) -> Result<Bytes, BoxError> {
        use glirulus_core::task::BranchEnvelope;

        let envelope = BranchEnvelope {
            branch: key.to_string(),
            result: Bytes::copy_from_slice(result_bytes),
        };
        let aligned_vec = to_bytes::<Error>(&envelope).map_err(|e| -> BoxError {
            format!("Failed to encode branch envelope with rkyv: {e}").into()
        })?;
        Ok(Bytes::from(Vec::from(aligned_vec)))
    }

    fn encode_named_results(&self, results: &[(String, Bytes)]) -> Result<Bytes, BoxError> {
        use glirulus_core::branch_results::NamedBranchResults;

        let nbr = NamedBranchResults::new(results.to_vec());
        let aligned_vec = to_bytes::<Error>(&nbr).map_err(|e| -> BoxError {
            format!("Failed to encode named results with rkyv: {e}").into()
        })?;
        Ok(Bytes::from(Vec::from(aligned_vec)))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use glirulus_core::codec::{
        Decoder, Encoder, EnvelopeCodec, LoopDecision, decode_loop_envelope, encode_loop_envelope,
    };

    #[derive(Archive, Serialize, Deserialize, Debug, PartialEq)]
    struct AlignedPayload {
        count: u64,
        label: String,
    }

    #[test]
    fn rkyv_codec_default_and_unaligned_slice_round_trip() {
        fn assert_default<T: Default>() {}
        assert_default::<RkyvCodec>();
        let codec = RkyvCodec;
        let original = AlignedPayload {
            count: 99,
            label: "unaligned-ok".to_string(),
        };
        let encoded = codec.encode(&original).unwrap();

        // Force a 1-byte misalignment by prepending a single padding byte and slicing 1..
        let mut padded = Vec::with_capacity(encoded.len() + 1);
        padded.push(0xAA);
        padded.extend_from_slice(&encoded);
        let unaligned = Bytes::from(padded).slice(1..);
        assert_ne!(
            (unaligned.as_ptr() as usize) % core::mem::align_of::<ArchivedAlignedPayload>(),
            0
        );

        let decoded: AlignedPayload = codec.decode(unaligned).unwrap();
        assert_eq!(decoded, original);

        // Also test unaligned EnvelopeCodec::decode_string
        let enc_str = codec.encode(&"branch-a".to_string()).unwrap();
        let mut padded_str = Vec::with_capacity(enc_str.len() + 1);
        padded_str.push(0x55);
        padded_str.extend_from_slice(&enc_str);
        let decoded_str = codec.decode_string(padded_str.get(1..).unwrap()).unwrap();
        assert_eq!(decoded_str, "branch-a");
    }

    #[test]
    fn rkyv_loop_result_round_trip_done() {
        let inner: u32 = 42;
        let inner_bytes = to_bytes::<Error>(&inner).unwrap();
        let inner_bytes = Bytes::from(Vec::from(inner_bytes));

        let encoded = encode_loop_envelope(LoopDecision::Done, &inner_bytes);
        let (decision, decoded_inner) = decode_loop_envelope(&encoded).unwrap();
        assert!(matches!(decision, LoopDecision::Done));
        assert_eq!(decoded_inner, inner_bytes);

        let value: u32 = decode_aligned::<u32>(&decoded_inner).unwrap();
        assert_eq!(value, 42);
    }

    #[test]
    fn rkyv_loop_result_round_trip_again() {
        let inner: String = "hello".to_string();
        let inner_bytes = to_bytes::<Error>(&inner).unwrap();
        let inner_bytes = Bytes::from(Vec::from(inner_bytes));

        let encoded = encode_loop_envelope(LoopDecision::Again, &inner_bytes);
        let (decision, decoded_inner) = decode_loop_envelope(&encoded).unwrap();
        assert!(matches!(decision, LoopDecision::Again));
        assert_eq!(decoded_inner, inner_bytes);

        let value: String = decode_aligned::<String>(&decoded_inner).unwrap();
        assert_eq!(value, "hello");
    }
}
