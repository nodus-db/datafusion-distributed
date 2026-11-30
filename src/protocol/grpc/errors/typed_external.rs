//! Typed payloads for `DataFusionError::External` across the wire.
//!
//! `External` carries an arbitrary boxed error. The protobuf encoding of that variant keeps only
//! its `Display` text (`datafusion_error.rs`, tag 14), so a typed failure raised on a worker
//! reaches the coordinator - and every client behind it - as prose. This module lets the crate
//! that owns the error type carry the error's kind and its own fields as well:
//!
//! - the producer installs one [`ExternalCodec`] at startup, and the encoder is asked for a
//!   `(kind, payload)` pair for each `External` error that leaves the process;
//! - the consumer (same or another process, same registration) installs a decoder that rebuilds
//!   the typed error from `(kind, message, payload)`.
//!
//! An error the encoder does not claim is sent exactly as before (tag 14, message only); a tag
//! the decoder does not claim is decoded exactly as before. There is no guessing: an unclassified
//! failure stays unclassified, and no kind is invented from a message.
//!
//! The payload is opaque here, but it is versioned by its owner: the first byte of every payload
//! is the payload version, so a later field change can never be misparsed as the first one.

use std::error::Error;
use std::sync::OnceLock;

use datafusion::error::DataFusionError;

/// Returns `(kind, payload)` for an error this process can describe typed, or `None` (the error
/// then travels as before: message only). Implementations MUST be side-effect free and MUST NOT
/// carry row data, credentials or absolute paths in the payload.
pub type ExternalEncoder = fn(&(dyn Error + 'static)) -> Option<(String, Vec<u8>)>;

/// Rebuilds the typed error from what the encoder produced. `None` means "this kind is not mine":
/// the error is then decoded as a message-only generic failure (never a guessed type).
pub type ExternalDecoder = fn(&str, &str, &[u8]) -> Option<DataFusionError>;

/// One process-wide codec. Both halves are installed together, because a process that sends typed
/// failures is usually also the one that receives them (worker and coordinator are the same
/// binary in a nodus cluster; a test installs both).
#[derive(Clone, Copy)]
pub struct ExternalCodec {
    pub encode: ExternalEncoder,
    pub decode: ExternalDecoder,
}

static CODEC: OnceLock<ExternalCodec> = OnceLock::new();

/// Installs the process-wide codec. Idempotent: the first installation wins, so a service and a
/// test that both install the same codec do not race. Returns whether this call installed it.
pub fn register_external_codec(codec: ExternalCodec) -> bool {
    CODEC.set(codec).is_ok()
}

pub(crate) fn encode(err: &(dyn Error + 'static)) -> Option<(String, Vec<u8>)> {
    let codec = CODEC.get()?;
    let (kind, payload) = (codec.encode)(err)?;
    if kind.is_empty() || payload.is_empty() {
        return None;
    }
    Some((kind, payload))
}

pub(crate) fn decode(kind: &str, message: &str, payload: &[u8]) -> Option<DataFusionError> {
    if kind.is_empty() {
        return None;
    }
    let codec = CODEC.get()?;
    (codec.decode)(kind, message, payload)
}

#[cfg(test)]
mod tests {
    use std::fmt;

    use super::*;

    #[derive(Debug)]
    struct Typed {
        field: u32,
    }

    impl fmt::Display for Typed {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "typed failure field={}", self.field)
        }
    }

    impl Error for Typed {}

    fn encode_test(err: &(dyn Error + 'static)) -> Option<(String, Vec<u8>)> {
        let typed = err.downcast_ref::<Typed>()?;
        Some(("test.typed.v1".to_string(), vec![1u8, typed.field as u8]))
    }

    fn decode_test(kind: &str, _message: &str, payload: &[u8]) -> Option<DataFusionError> {
        if kind != "test.typed.v1" || payload.first() != Some(&1u8) {
            return None;
        }
        let field = u32::from(*payload.get(1)?);
        Some(DataFusionError::External(Box::new(Typed { field })))
    }

    #[test]
    fn a_typed_error_round_trips_and_an_unclaimed_one_stays_unclaimed() {
        // One process-wide slot: this test must be the only installer in this binary.
        assert!(register_external_codec(ExternalCodec {
            encode: encode_test,
            decode: decode_test,
        }));
        let typed = Typed { field: 7 };
        let (kind, payload) = encode(&typed).expect("the encoder claims Typed");
        assert_eq!(kind, "test.typed.v1");
        let decoded = decode(&kind, "typed failure field=7", &payload).expect("the decoder owns it");
        let decoded = decoded.downcast_ref::<Typed>().expect("typed after the wire");
        assert_eq!(decoded.field, 7);
        // An error the encoder does not claim is not encoded at all (tag 14 keeps the message).
        assert!(encode(&std::io::Error::other("plain")).is_none());
        // A kind the decoder does not own is not invented into a type.
        assert!(decode("someone.else.v1", "x", &[1, 2]).is_none());
        // A payload version the decoder does not know is refused, not misparsed.
        assert!(decode("test.typed.v1", "x", &[9, 2]).is_none());
    }
}
